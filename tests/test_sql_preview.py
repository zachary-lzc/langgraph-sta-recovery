from conftest import sample_new_sta, sample_snapshot

from langgraph_sta_recovery.nodes.planning import build_removal_plan
from langgraph_sta_recovery.schemas import RepairMode
from langgraph_sta_recovery.sql_preview import build_sql_preview


def removal_plan():
    return build_removal_plan(
        exception_id="EX-SQL-1",
        proposal_version=3,
        snapshot=sample_snapshot(),
        new_sta=sample_new_sta(),
        target_skus=("SKU-A",),
    )


def test_remove_skus_preview_matches_plan() -> None:
    plan = removal_plan()

    preview = build_sql_preview(plan)

    assert preview.proposal_version == plan.proposal_version
    assert preview.snapshot_hash == plan.snapshot_hash
    assert preview.affected_ids.delete_product_ids == (101,)
    assert preview.affected_ids.delete_detail_ids == (201,)
    assert preview.affected_ids.delete_empty_box_ids == (301,)
    assert preview.affected_ids.retained_product_ids == (102,)
    assert preview.affected_ids.reset_box_ids == (302,)
    assert "START TRANSACTION;" in preview.parameterized_sql
    assert "SELECT result_json" in preview.parameterized_sql
    assert "DELETE FROM sta_picking_detail" in preview.parameterized_sql
    assert "DELETE FROM sta_shipments_plan_product" in preview.parameterized_sql
    assert "DELETE FROM sta_picking_box" in preview.parameterized_sql
    assert "UPDATE sta_shipments_plan_product" in preview.parameterized_sql
    assert "UPDATE sta_picking_box" in preview.parameterized_sql
    assert "INSERT INTO langgraph_sta_recovery_execution" in preview.parameterized_sql
    assert preview.parameterized_sql.index("SELECT result_json") < preview.parameterized_sql.index(
        "FROM sta_wave"
    )
    assert "COMMIT;" in preview.expanded_sql
    assert preview.parameters["new_inbound_plan_id"] == "new-id"
    assert preview.parameters["delete_product_ids"] == (101,)
    assert preview.parameters["execution_idempotency_key"] == "EX-SQL-1:3:repair"
    assert '"migrated_product_count": 1' in preview.parameters["execution_result_json"]
    assert preview.warnings == (
        "[SIMULATION ONLY] SQL preview was generated for approval and was not executed.",
    )


def full_migration_plan():
    return build_removal_plan(
        exception_id="EX-SQL-FULL",
        proposal_version=1,
        snapshot=sample_snapshot(),
        new_sta=sample_new_sta(),
        target_skus=(),
        repair_mode=RepairMode.FULL_STA_MIGRATION,
    )


def test_full_migration_preview_never_contains_delete() -> None:
    preview = build_sql_preview(full_migration_plan())

    assert "DELETE FROM" not in preview.parameterized_sql
    assert "DELETE FROM" not in preview.expanded_sql
    assert preview.affected_ids.retained_product_ids == (101, 102)
    assert preview.affected_ids.reset_box_ids == (301, 302)
    assert preview.logic_summary[0] == "不删除商品、拣货明细或箱子。"


def test_preview_never_generates_empty_in_clause() -> None:
    preview = build_sql_preview(full_migration_plan())

    assert "IN ()" not in preview.parameterized_sql
    assert "IN ()" not in preview.expanded_sql


def test_preview_escapes_mysql_string_literals() -> None:
    plan = removal_plan()
    escaped_plan = plan.model_copy(
        update={
            "new_sta": plan.new_sta.model_copy(
                update={"inbound_plan_name": "O'Reilly\\STA"}
            )
        }
    )

    preview = build_sql_preview(escaped_plan)

    assert "O''Reilly\\\\STA" in preview.expanded_sql
    assert preview.parameters["new_inbound_plan_name"] == "O'Reilly\\STA"
