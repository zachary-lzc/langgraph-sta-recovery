import pytest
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


def test_full_migration_preview_rejects_any_delete_ids() -> None:
    polluted_plan = full_migration_plan().model_copy(
        update={
            "delete_product_ids": (101,),
            "delete_detail_ids": (201,),
            "delete_empty_box_ids": (301,),
        }
    )

    with pytest.raises(ValueError, match="must not contain delete IDs"):
        build_sql_preview(polluted_plan)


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


def test_preview_describes_repository_transaction_guards_and_post_commit_verification() -> None:
    preview = build_sql_preview(removal_plan())
    sql = preview.parameterized_sql

    assert any("幂等" in item and "直接返回" in item for item in preview.logic_summary)
    assert any("快照哈希" in item and "回滚" in item for item in preview.logic_summary)
    assert any("影响行数" in item for item in preview.logic_summary)
    assert any("提交后" in item and "验证" in item for item in preview.logic_summary)
    assert "APPLICATION BRANCH" in sql
    assert "return the stored result and skip all remaining statements" in sql
    assert "APPLICATION SNAPSHOT GUARD" in sql
    assert "ROLLBACK on hash mismatch" in sql
    assert "APPLICATION ASSERT: ROW_COUNT() = 1" in sql
    assert "APPLICATION ASSERT: ROW_COUNT() = 0" not in sql
    assert sql.index("COMMIT;") < sql.index("POST-COMMIT VERIFICATION")
    assert "SELECT COUNT(*) AS remaining_target_products" in sql
    assert "SELECT COUNT(*) AS migrated_retained_products" in sql
    assert "AND inbound_plan_id = :new_inbound_plan_id" in sql
    assert "SELECT COUNT(*) AS reset_retained_boxes" in sql
