import json

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from langgraph_sta_recovery.adapters.mysql import (
    DatabaseWritesDisabled,
    SqlAlchemyStaRepository,
    StaleSnapshotError,
)
from langgraph_sta_recovery.schemas import (
    NewStaContext,
    ProgressStatus,
    RemovalRepairPlan,
    RepairStatus,
)
from langgraph_sta_recovery.snapshot import calculate_snapshot_hash
from langgraph_sta_recovery.sql_preview import build_sql_preview


@pytest.fixture
def engine():
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    statements = (
        """
        CREATE TABLE sta_wave (
            id INTEGER PRIMARY KEY,
            wave_picking_no TEXT NOT NULL,
            inbound_plan_id TEXT NOT NULL,
            sta_rule_compliant INTEGER NOT NULL,
            task_id TEXT,
            upload INTEGER,
            error_msg TEXT,
            is_delete INTEGER NOT NULL DEFAULT 0
        )
        """,
        """
        CREATE TABLE sta_shipments_plan_product (
            id INTEGER PRIMARY KEY,
            sku TEXT NOT NULL,
            inbound_plan_id TEXT NOT NULL,
            inbound_plan_name TEXT NOT NULL,
            packing_group_id TEXT,
            shipment_plan_quantity INTEGER NOT NULL,
            sid INTEGER NOT NULL,
            is_delete INTEGER NOT NULL DEFAULT 0
        )
        """,
        """
        CREATE TABLE sta_picking_detail (
            id INTEGER PRIMARY KEY,
            shipments_plan_product_id INTEGER NOT NULL,
            wave_picking_no TEXT NOT NULL,
            picking_list_no TEXT NOT NULL,
            picking_box_no TEXT NOT NULL,
            serial_number INTEGER NOT NULL,
            total_number INTEGER NOT NULL
        )
        """,
        """
        CREATE TABLE sta_picking_box (
            id INTEGER PRIMARY KEY,
            wave_picking_no TEXT NOT NULL,
            picking_list_no TEXT NOT NULL,
            picking_box_no TEXT NOT NULL,
            serial_number INTEGER NOT NULL,
            fba_shipment_id TEXT,
            fba_box_id TEXT,
            fba_box_packing_id TEXT,
            fba_shipment_box_no TEXT,
            local_box_id TEXT,
            update_weight_flag INTEGER NOT NULL DEFAULT 0
        )
        """,
        """
        CREATE TABLE langgraph_sta_recovery_execution (
            idempotency_key TEXT PRIMARY KEY,
            exception_id TEXT NOT NULL,
            proposal_version INTEGER NOT NULL,
            snapshot_hash TEXT NOT NULL,
            status TEXT NOT NULL,
            result_json TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """,
    )
    inserts = (
        "INSERT INTO sta_wave VALUES (10, 'WP-1', 'old-id', 1, 'old-task', 1, NULL, 0)",
        "INSERT INTO sta_shipments_plan_product VALUES "
        "(101, 'SKU-A', 'old-id', 'OLD-STA', 'old-group', 3, 1001, 0)",
        "INSERT INTO sta_shipments_plan_product VALUES "
        "(102, 'SKU-B', 'old-id', 'OLD-STA', 'old-group', 2, 1001, 0)",
        "INSERT INTO sta_shipments_plan_product VALUES "
        "(103, 'SKU-C', 'old-id', 'OLD-STA', 'old-group', 4, 1001, 0)",
        "INSERT INTO sta_picking_detail VALUES (201, 101, 'WP-1', 'PL-1', 'BOX-1', 1, 3)",
        "INSERT INTO sta_picking_detail VALUES (202, 102, 'WP-1', 'PL-1', 'BOX-2', 1, 2)",
        "INSERT INTO sta_picking_detail VALUES (203, 103, 'WP-1', 'PL-1', 'BOX-1', 1, 4)",
        "INSERT INTO sta_picking_box VALUES "
        "(301, 'WP-1', 'PL-1', 'BOX-1', 1, 'OLD-SHIP', 'OB1', 'OP1', 'ON1', 'L1', 1)",
        "INSERT INTO sta_picking_box VALUES "
        "(302, 'WP-1', 'PL-1', 'BOX-2', 1, 'OLD-SHIP', 'OB2', 'OP2', 'ON2', 'L2', 1)",
    )
    with engine.begin() as connection:
        for statement in statements:
            connection.exec_driver_sql(statement)
        for statement in inserts:
            connection.exec_driver_sql(statement)
    try:
        yield engine
    finally:
        engine.dispose()


@pytest.fixture
def repository(engine) -> SqlAlchemyStaRepository:
    return SqlAlchemyStaRepository(engine=engine, allow_database_writes=True)


@pytest.fixture
def approved_plan(repository: SqlAlchemyStaRepository) -> RemovalRepairPlan:
    snapshot = repository.load_repair_snapshot(
        tenant_id="test",
        inbound_plan_id="old-id",
        target_skus=("SKU-A", "SKU-B"),
    )
    new_sta = NewStaContext(
        inbound_plan_id="new-id",
        inbound_plan_name="NEW-STA",
        sid=1001,
        packing_group_id="new-group",
        status="WORKING",
    )
    return RemovalRepairPlan(
        exception_id="EX-1",
        proposal_version=1,
        snapshot_hash=calculate_snapshot_hash(snapshot, new_sta),
        old_sta=snapshot.old_sta,
        new_sta=new_sta,
        target_skus=("SKU-A", "SKU-B"),
        delete_product_ids=(101, 102),
        delete_detail_ids=(201, 202),
        delete_empty_box_ids=(302,),
        retained_product_ids=(103,),
        reset_box_ids=(301,),
    )


def scalar(engine, sql: str) -> object:
    with engine.connect() as connection:
        return connection.execute(text(sql)).scalar_one()


def test_load_old_sta_context_requires_one_exact_record(repository) -> None:
    context = repository.load_old_sta_context(tenant_id="test", old_sta_name="OLD-STA")

    assert context.wave_picking_no == "WP-1"
    assert context.inbound_plan_id == "old-id"
    assert context.sid == 1001
    assert context.sta_rule_compliant == 1


def test_load_snapshot_collects_targets_and_detects_only_true_empty_box(repository) -> None:
    snapshot = repository.load_repair_snapshot(
        tenant_id="test",
        inbound_plan_id="old-id",
        target_skus=("SKU-A", "SKU-B"),
    )

    assert {product.sku for product in snapshot.target_products} == {"SKU-A", "SKU-B"}
    assert sum(detail.total_number for detail in snapshot.target_details) == 5
    assert snapshot.empty_box_ids == (302,)


@pytest.mark.parametrize("stored_status", ["success", " SUCCESS ", "succeeded", "completed"])
def test_load_upload_progress_recognizes_success_status(
    engine,
    repository,
    stored_status,
) -> None:
    with engine.begin() as connection:
        connection.execute(
            text("UPDATE sta_wave SET error_msg = :status WHERE wave_picking_no = 'WP-1'"),
            {"status": stored_status},
        )

    progress = repository.load_upload_progress(
        tenant_id="test",
        wave_picking_no="WP-1",
        new_inbound_plan_id="new-id",
        baseline_task_id="old-task",
    )

    assert progress.status is ProgressStatus.SUCCEEDED
    assert progress.task_id == "old-task"
    assert progress.error is None


def test_load_upload_progress_without_error_stays_pending(repository) -> None:
    progress = repository.load_upload_progress(
        tenant_id="test",
        wave_picking_no="WP-1",
        new_inbound_plan_id="new-id",
        baseline_task_id="old-task",
    )

    assert progress.status is ProgressStatus.PENDING


def test_load_upload_progress_preserves_real_failure(engine, repository) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE sta_wave SET error_msg = 'packing rejected' WHERE wave_picking_no = 'WP-1'"
            )
        )

    progress = repository.load_upload_progress(
        tenant_id="test",
        wave_picking_no="WP-1",
        new_inbound_plan_id="new-id",
        baseline_task_id="old-task",
    )

    assert progress.status is ProgressStatus.FAILED
    assert progress.error == "packing rejected"


def test_execute_remove_skus_is_atomic_and_idempotent(
    engine,
    repository,
    approved_plan,
) -> None:
    first = repository.execute_remove_skus(
        tenant_id="test",
        plan=approved_plan,
        approved_snapshot_hash=approved_plan.snapshot_hash,
        idempotency_key="EX-1:1:repair",
    )
    second = repository.execute_remove_skus(
        tenant_id="test",
        plan=approved_plan,
        approved_snapshot_hash=approved_plan.snapshot_hash,
        idempotency_key="EX-1:1:repair",
    )

    assert first == second
    assert first.status is RepairStatus.APPLIED
    assert scalar(engine, "SELECT inbound_plan_id FROM sta_wave WHERE id = 10") == "new-id"
    assert scalar(engine, "SELECT COUNT(*) FROM sta_shipments_plan_product") == 1
    assert scalar(engine, "SELECT COUNT(*) FROM sta_picking_detail") == 1
    assert scalar(engine, "SELECT COUNT(*) FROM sta_picking_box") == 1
    assert scalar(engine, "SELECT update_weight_flag FROM sta_picking_box WHERE id = 301") == 0
    assert scalar(engine, "SELECT COUNT(*) FROM langgraph_sta_recovery_execution") == 1


def test_sql_preview_contract_matches_repository_result(
    repository,
    approved_plan,
) -> None:
    preview = build_sql_preview(approved_plan)
    predicted_result = json.loads(preview.parameters["execution_result_json"])

    actual = repository.execute_remove_skus(
        tenant_id="test",
        plan=approved_plan,
        approved_snapshot_hash=approved_plan.snapshot_hash,
        idempotency_key=preview.parameters["execution_idempotency_key"],
    )

    assert actual.model_dump(mode="json") == predicted_result
    assert repository.verify_repair(tenant_id="test", plan=approved_plan) == ()
    assert "POST-COMMIT VERIFICATION" in preview.parameterized_sql


def test_database_write_guard_prevents_any_mutation(engine, approved_plan) -> None:
    guarded = SqlAlchemyStaRepository(engine=engine, allow_database_writes=False)

    with pytest.raises(DatabaseWritesDisabled):
        guarded.execute_remove_skus(
            tenant_id="test",
            plan=approved_plan,
            approved_snapshot_hash=approved_plan.snapshot_hash,
            idempotency_key="EX-1:1:repair",
        )

    assert scalar(engine, "SELECT COUNT(*) FROM sta_shipments_plan_product") == 3


def test_stale_snapshot_rolls_back_before_mutation(engine, repository, approved_plan) -> None:
    with engine.begin() as connection:
        connection.execute(
            text("UPDATE sta_shipments_plan_product SET shipment_plan_quantity = 99 WHERE id = 101")
        )

    with pytest.raises(StaleSnapshotError):
        repository.execute_remove_skus(
            tenant_id="test",
            plan=approved_plan,
            approved_snapshot_hash=approved_plan.snapshot_hash,
            idempotency_key="EX-1:1:repair",
        )

    assert scalar(engine, "SELECT inbound_plan_id FROM sta_wave WHERE id = 10") == "old-id"
