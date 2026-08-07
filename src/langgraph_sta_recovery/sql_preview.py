"""Deterministic, non-executable SQL approval previews."""

import json
from dataclasses import dataclass
from typing import Any

from langgraph_sta_recovery.schemas import (
    RemovalRepairPlan,
    RepairMode,
    SqlAffectedIds,
    SqlPreview,
)

_SIMULATION_WARNING = (
    "[SIMULATION ONLY] SQL preview was generated for approval and was not executed."
)


@dataclass(frozen=True)
class _SqlStatement:
    template: str
    parameter_names: tuple[str, ...] = ()


def build_sql_preview(plan: RemovalRepairPlan) -> SqlPreview:
    """Render the exact plan as review-only parameterized and expanded SQL."""

    if plan.repair_mode is RepairMode.FULL_STA_MIGRATION and (
        plan.delete_product_ids
        or plan.delete_detail_ids
        or plan.delete_empty_box_ids
    ):
        raise ValueError("Full STA migration preview must not contain delete IDs")
    parameters = _build_parameters(plan)
    statements = _build_statements(plan)
    parameterized = [_render_parameterized(item) for item in statements]
    expanded = [_render_expanded(item, parameters) for item in statements]
    header = (
        "-- [SIMULATION ONLY]\n"
        "-- Deterministic approval preview. This SQL text was not executed."
    )
    return SqlPreview(
        proposal_version=plan.proposal_version,
        snapshot_hash=plan.snapshot_hash,
        affected_ids=SqlAffectedIds(
            delete_product_ids=plan.delete_product_ids,
            delete_detail_ids=plan.delete_detail_ids,
            delete_empty_box_ids=plan.delete_empty_box_ids,
            retained_product_ids=plan.retained_product_ids,
            reset_box_ids=plan.reset_box_ids,
        ),
        logic_summary=_logic_summary(plan),
        parameterized_sql=f"{header}\n\n" + "\n\n".join(parameterized),
        parameters=parameters,
        expanded_sql=f"{header}\n\n" + "\n\n".join(expanded),
        statement_count=len(statements),
        warnings=(_SIMULATION_WARNING,),
    )


def _build_parameters(plan: RemovalRepairPlan) -> dict[str, Any]:
    execution_idempotency_key = f"{plan.exception_id}:{plan.proposal_version}:repair"
    execution_result = {
        "idempotency_key": execution_idempotency_key,
        "status": "applied",
        "deleted_product_count": len(plan.delete_product_ids),
        "deleted_detail_count": len(plan.delete_detail_ids),
        "deleted_box_count": len(plan.delete_empty_box_ids),
        "migrated_product_count": len(plan.retained_product_ids),
        "reset_box_count": len(plan.reset_box_ids),
        "message": "STA removal repair transaction committed",
    }
    return {
        "exception_id": plan.exception_id,
        "proposal_version": plan.proposal_version,
        "snapshot_hash": plan.snapshot_hash,
        "execution_idempotency_key": execution_idempotency_key,
        "execution_status": "applied",
        "execution_result_json": json.dumps(execution_result, ensure_ascii=False),
        "wave_id": plan.old_sta.wave_id,
        "wave_picking_no": plan.old_sta.wave_picking_no,
        "old_inbound_plan_id": plan.old_sta.inbound_plan_id,
        "new_inbound_plan_id": plan.new_sta.inbound_plan_id,
        "new_inbound_plan_name": plan.new_sta.inbound_plan_name,
        "new_packing_group_id": plan.new_sta.packing_group_id,
        "delete_product_ids": plan.delete_product_ids,
        "delete_detail_ids": plan.delete_detail_ids,
        "delete_empty_box_ids": plan.delete_empty_box_ids,
        "retained_product_ids": plan.retained_product_ids,
        "reset_box_ids": plan.reset_box_ids,
        "all_product_ids": tuple(
            sorted({*plan.delete_product_ids, *plan.retained_product_ids})
        ),
        "all_box_ids": tuple(sorted({*plan.delete_empty_box_ids, *plan.reset_box_ids})),
    }


def _build_statements(plan: RemovalRepairPlan) -> tuple[_SqlStatement, ...]:
    statements = [
        _SqlStatement("START TRANSACTION;"),
        _SqlStatement(
            "SELECT result_json\n"
            "FROM langgraph_sta_recovery_execution\n"
            "WHERE idempotency_key = {execution_idempotency_key};\n"
            "-- APPLICATION BRANCH: if a row exists, return the stored result and skip "
            "all remaining statements.",
            ("execution_idempotency_key",),
        ),
        _SqlStatement(
            "SELECT id, inbound_plan_id, wave_picking_no\n"
            "FROM sta_wave\n"
            "WHERE id = {wave_id}\n"
            "  AND inbound_plan_id = {old_inbound_plan_id}\n"
            "FOR UPDATE;",
            ("wave_id", "old_inbound_plan_id"),
        ),
    ]
    all_product_ids = tuple(sorted({*plan.delete_product_ids, *plan.retained_product_ids}))
    if all_product_ids:
        statements.append(
            _SqlStatement(
                "SELECT id, sku, inbound_plan_id, inbound_plan_name, packing_group_id\n"
                "FROM sta_shipments_plan_product\n"
                "WHERE id IN ({all_product_ids})\n"
                "FOR UPDATE;",
                ("all_product_ids",),
            )
        )
    if plan.delete_detail_ids:
        statements.append(
            _SqlStatement(
                "SELECT id, shipments_plan_product_id, wave_picking_no\n"
                "FROM sta_picking_detail\n"
                "WHERE id IN ({delete_detail_ids})\n"
                "FOR UPDATE;",
                ("delete_detail_ids",),
            )
        )
    all_box_ids = tuple(sorted({*plan.delete_empty_box_ids, *plan.reset_box_ids}))
    if all_box_ids:
        statements.append(
            _SqlStatement(
                "SELECT id, wave_picking_no, update_weight_flag\n"
                "FROM sta_picking_box\n"
                "WHERE id IN ({all_box_ids})\n"
                "FOR UPDATE;",
                ("all_box_ids",),
            )
        )
    statements.append(
        _SqlStatement(
            "-- APPLICATION SNAPSHOT GUARD: reload the exact RepairSnapshot and compare it\n"
            "-- with approved hash {snapshot_hash}; ROLLBACK on hash mismatch.",
            ("snapshot_hash",),
        )
    )
    statements.extend(
        [
            _SqlStatement(
                "UPDATE sta_wave\n"
                "SET inbound_plan_id = {new_inbound_plan_id}\n"
                "WHERE id = {wave_id}\n"
                "  AND inbound_plan_id = {old_inbound_plan_id};\n"
                "-- APPLICATION ASSERT: ROW_COUNT() = 1; otherwise ROLLBACK.",
                ("new_inbound_plan_id", "wave_id", "old_inbound_plan_id"),
            ),
            _SqlStatement(
                "UPDATE sta_shipments_plan_product\n"
                "SET inbound_plan_name = {new_inbound_plan_name},\n"
                "    inbound_plan_id = {new_inbound_plan_id},\n"
                "    packing_group_id = {new_packing_group_id}\n"
                "WHERE id IN ({retained_product_ids});\n"
                f"-- APPLICATION ASSERT: ROW_COUNT() = {len(plan.retained_product_ids)}; "
                "otherwise ROLLBACK.",
                (
                    "new_inbound_plan_name",
                    "new_inbound_plan_id",
                    "new_packing_group_id",
                    "retained_product_ids",
                ),
            ),
        ]
    )
    if plan.delete_detail_ids:
        statements.append(
            _SqlStatement(
                "DELETE FROM sta_picking_detail\n"
                "WHERE id IN ({delete_detail_ids});\n"
                f"-- APPLICATION ASSERT: ROW_COUNT() = {len(plan.delete_detail_ids)}; "
                "otherwise ROLLBACK.",
                ("delete_detail_ids",),
            )
        )
    if plan.delete_product_ids:
        statements.append(
            _SqlStatement(
                "DELETE FROM sta_shipments_plan_product\n"
                "WHERE id IN ({delete_product_ids});\n"
                f"-- APPLICATION ASSERT: ROW_COUNT() = {len(plan.delete_product_ids)}; "
                "otherwise ROLLBACK.",
                ("delete_product_ids",),
            )
        )
    if plan.delete_empty_box_ids:
        statements.append(
            _SqlStatement(
                "DELETE FROM sta_picking_box\n"
                "WHERE id IN ({delete_empty_box_ids});\n"
                f"-- APPLICATION ASSERT: ROW_COUNT() = {len(plan.delete_empty_box_ids)}; "
                "otherwise ROLLBACK.",
                ("delete_empty_box_ids",),
            )
        )
    if plan.reset_box_ids:
        statements.append(
            _SqlStatement(
                "UPDATE sta_picking_box\n"
                "SET update_weight_flag = 0\n"
                "WHERE id IN ({reset_box_ids});\n"
                f"-- APPLICATION ASSERT: ROW_COUNT() = {len(plan.reset_box_ids)}; "
                "otherwise ROLLBACK.",
                ("reset_box_ids",),
            )
        )
    statements.append(
        _SqlStatement(
            "INSERT INTO langgraph_sta_recovery_execution (\n"
            "    idempotency_key, exception_id, proposal_version,\n"
            "    snapshot_hash, status, result_json\n"
            ") VALUES (\n"
            "    {execution_idempotency_key}, {exception_id}, {proposal_version},\n"
            "    {snapshot_hash}, {execution_status}, {execution_result_json}\n"
            ");",
            (
                "execution_idempotency_key",
                "exception_id",
                "proposal_version",
                "snapshot_hash",
                "execution_status",
                "execution_result_json",
            ),
        )
    )
    statements.append(_SqlStatement("COMMIT;"))
    statements.append(
        _SqlStatement(
            "-- POST-COMMIT VERIFICATION: executed by verify_repair() on a new connection."
        )
    )
    statements.extend(
        [
            _SqlStatement(
                "SELECT inbound_plan_id\n"
                "FROM sta_wave\n"
                "WHERE id = {wave_id};",
                ("wave_id",),
            ),
        ]
    )
    if plan.delete_product_ids:
        statements.append(
            _SqlStatement(
                "SELECT COUNT(*) AS remaining_target_products\n"
                "FROM sta_shipments_plan_product\n"
                "WHERE id IN ({delete_product_ids});",
                ("delete_product_ids",),
            )
        )
    if plan.delete_detail_ids:
        statements.append(
            _SqlStatement(
                "SELECT COUNT(*) AS remaining_target_details\n"
                "FROM sta_picking_detail\n"
                "WHERE id IN ({delete_detail_ids});",
                ("delete_detail_ids",),
            )
        )
    if plan.delete_empty_box_ids:
        statements.append(
            _SqlStatement(
                "SELECT COUNT(*) AS remaining_empty_boxes\n"
                "FROM sta_picking_box\n"
                "WHERE id IN ({delete_empty_box_ids});",
                ("delete_empty_box_ids",),
            )
        )
    if plan.retained_product_ids:
        statements.append(
            _SqlStatement(
                "SELECT COUNT(*) AS migrated_retained_products\n"
                "FROM sta_shipments_plan_product\n"
                "WHERE id IN ({retained_product_ids})\n"
                "  AND inbound_plan_id = {new_inbound_plan_id}\n"
                "  AND inbound_plan_name = {new_inbound_plan_name}\n"
                "  AND packing_group_id = {new_packing_group_id};",
                (
                    "retained_product_ids",
                    "new_inbound_plan_id",
                    "new_inbound_plan_name",
                    "new_packing_group_id",
                ),
            )
        )
    if plan.reset_box_ids:
        statements.append(
            _SqlStatement(
                "SELECT COUNT(*) AS reset_retained_boxes\n"
                "FROM sta_picking_box\n"
                "WHERE id IN ({reset_box_ids})\n"
                "  AND update_weight_flag = 0;",
                ("reset_box_ids",),
            )
        )
    return tuple(statements)


def _render_parameterized(statement: _SqlStatement) -> str:
    rendered = statement.template
    for name in sorted(statement.parameter_names, key=len, reverse=True):
        rendered = rendered.replace(f"{{{name}}}", f":{name}")
    return rendered


def _render_expanded(statement: _SqlStatement, parameters: dict[str, Any]) -> str:
    rendered = statement.template
    for name in sorted(statement.parameter_names, key=len, reverse=True):
        rendered = rendered.replace(f"{{{name}}}", mysql_literal(parameters[name]))
    return rendered


def mysql_literal(value: Any) -> str:
    """Render validated plan values as MySQL review literals."""

    if isinstance(value, str):
        escaped = value.replace("\\", "\\\\").replace("'", "''")
        return f"'{escaped}'"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, tuple) and all(isinstance(item, int) for item in value):
        if not value:
            raise ValueError("Cannot render an empty ID tuple")
        return ", ".join(str(item) for item in value)
    raise TypeError(f"Unsupported SQL preview value: {type(value).__name__}")


def _logic_summary(plan: RemovalRepairPlan) -> tuple[str, ...]:
    guards = (
        "先查询幂等执行记录；命中时直接返回已存结果，不再执行写入。",
        "事务内锁定计划记录并重新计算快照哈希；不一致时立即回滚。",
        "每类写操作都校验实际影响行数；与计划不符时立即回滚。",
        "事务提交后使用新的只读连接验证迁移、删除和箱子基线。",
    )
    if plan.repair_mode is RepairMode.FULL_STA_MIGRATION:
        return (
            "不删除商品、拣货明细或箱子。",
            f"将全部 {len(plan.retained_product_ids)} 条商品迁移到新 STA。",
            f"重置全部 {len(plan.reset_box_ids)} 个箱子的上传状态。",
            *guards,
        )
    return (
        f"删除 {len(plan.delete_detail_ids)} 条目标拣货明细。",
        f"删除 {len(plan.delete_product_ids)} 条目标商品。",
        f"删除 {len(plan.delete_empty_box_ids)} 个空箱。",
        f"迁移 {len(plan.retained_product_ids)} 条保留商品到新 STA。",
        f"重置 {len(plan.reset_box_ids)} 个保留箱子的上传状态。",
        *guards,
    )
