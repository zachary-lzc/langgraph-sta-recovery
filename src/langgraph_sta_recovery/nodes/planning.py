"""Deterministic repair planning and AI-only explanation."""

from typing import Any, Literal

from langgraph.types import Command

from langgraph_sta_recovery.schemas import (
    NewStaContext,
    RemovalRepairPlan,
    RepairMode,
    RepairSnapshot,
    SqlPreview,
    ValidationResult,
    WorkflowStage,
)
from langgraph_sta_recovery.services import RecoveryServices
from langgraph_sta_recovery.snapshot import calculate_snapshot_hash
from langgraph_sta_recovery.sql_preview import build_sql_preview
from langgraph_sta_recovery.state import StaRecoveryState


def _audit(event: str, **details: Any) -> list[dict[str, Any]]:
    return [{"event": event, "details": details}]


def build_removal_plan(
    *,
    exception_id: str,
    proposal_version: int,
    snapshot: RepairSnapshot,
    new_sta: NewStaContext,
    target_skus: tuple[str, ...],
    repair_mode: RepairMode = RepairMode.REMOVE_SKUS,
) -> RemovalRepairPlan:
    if repair_mode is RepairMode.FULL_STA_MIGRATION:
        delete_product_ids: tuple[int, ...] = ()
        delete_detail_ids: tuple[int, ...] = ()
        delete_empty_box_ids: tuple[int, ...] = ()
        retained_product_ids = tuple(sorted(product.id for product in snapshot.products))
        reset_box_ids = tuple(sorted(box.id for box in snapshot.boxes))
    else:
        delete_product_ids = tuple(sorted(product.id for product in snapshot.target_products))
        delete_detail_ids = tuple(sorted(detail.id for detail in snapshot.target_details))
        delete_empty_box_ids = tuple(sorted(snapshot.empty_box_ids))
        target_ids = set(delete_product_ids)
        retained_product_ids = tuple(
            sorted(product.id for product in snapshot.products if product.id not in target_ids)
        )
        deleted_box_ids = set(delete_empty_box_ids)
        reset_box_ids = tuple(
            sorted(box.id for box in snapshot.boxes if box.id not in deleted_box_ids)
        )
    return RemovalRepairPlan(
        exception_id=exception_id,
        proposal_version=proposal_version,
        snapshot_hash=calculate_snapshot_hash(snapshot, new_sta),
        old_sta=snapshot.old_sta,
        new_sta=new_sta,
        target_skus=target_skus,
        delete_product_ids=delete_product_ids,
        delete_detail_ids=delete_detail_ids,
        delete_empty_box_ids=delete_empty_box_ids,
        retained_product_ids=retained_product_ids,
        reset_box_ids=reset_box_ids,
        repair_mode=repair_mode,
    )


def build_removal_plan_node(state: StaRecoveryState) -> dict[str, Any]:
    snapshot = RepairSnapshot.model_validate(state["snapshot"])
    new_sta = NewStaContext.model_validate(state["new_sta"])
    version = state.get("proposal_version", 0) + 1
    plan = build_removal_plan(
        exception_id=state["exception_id"],
        proposal_version=version,
        snapshot=snapshot,
        new_sta=new_sta,
        target_skus=tuple(state["target_skus"]),
        repair_mode=RepairMode(state["repair_mode"]),
    )
    audit_event = (
        "removal_plan_built"
        if plan.repair_mode is RepairMode.REMOVE_SKUS
        else "full_sta_migration_plan_built"
    )
    return {
        "repair_plan": plan.model_dump(mode="json"),
        "proposal_version": version,
        "approval_status": "pending",
        "workflow_stage": WorkflowStage.APPROVAL.value,
        "audit_events": _audit(
            audit_event,
            proposal_version=version,
            repair_mode=plan.repair_mode.value,
        ),
    }


def build_sql_preview_node(
    state: StaRecoveryState,
) -> Command[Literal["explain_repair_plan", "request_manual_intervention"]]:
    try:
        plan = RemovalRepairPlan.model_validate(state["repair_plan"])
        preview = build_sql_preview(plan)
    except (KeyError, TypeError, ValueError) as exc:
        error = f"SQL preview generation failed: {exc}"
        return Command(
            update={
                "workflow_stage": WorkflowStage.MANUAL.value,
                "pending_question": error,
                "error": error,
                "audit_events": _audit("sql_preview_generation_failed", error=error),
            },
            goto="request_manual_intervention",
        )
    return Command(
        update={
            "sql_preview": preview.model_dump(mode="json"),
            "audit_events": _audit(
                "sql_preview_built",
                proposal_version=preview.proposal_version,
                statement_count=preview.statement_count,
            ),
        },
        goto="explain_repair_plan",
    )


def explain_repair_plan(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> dict[str, Any]:
    plan = RemovalRepairPlan.model_validate(state["repair_plan"])
    explanation = services.explainer.explain(plan)
    return {
        "plan_explanation": explanation,
        "audit_events": _audit("repair_plan_explained", proposal_version=plan.proposal_version),
    }


def validate_repair_plan(state: StaRecoveryState) -> dict[str, Any]:
    plan = RemovalRepairPlan.model_validate(state["repair_plan"])
    errors: list[str] = []
    try:
        preview = SqlPreview.model_validate(state["sql_preview"])
    except (KeyError, TypeError, ValueError) as exc:
        preview = None
        errors.append(f"SQL preview is invalid: {exc}")
    if plan.repair_mode.value != state.get("repair_mode"):
        errors.append("Plan repair mode differs from the request")
    if set(plan.target_skus) != set(state["target_skus"]):
        errors.append("Plan target SKUs differ from the request")
    if plan.repair_mode is RepairMode.REMOVE_SKUS and not plan.delete_product_ids:
        errors.append("SKU removal plan must delete at least one target product")
    if plan.repair_mode is RepairMode.FULL_STA_MIGRATION:
        if plan.target_skus:
            errors.append("Full STA migration must not include target SKUs")
        if plan.delete_product_ids or plan.delete_detail_ids or plan.delete_empty_box_ids:
            errors.append("Full STA migration must not delete warehouse data")
    if not plan.retained_product_ids:
        errors.append("Plan must retain at least one product")
    if set(plan.delete_product_ids) & set(plan.retained_product_ids):
        errors.append("Deleted and retained product IDs overlap")
    if set(plan.delete_empty_box_ids) & set(plan.reset_box_ids):
        errors.append("Deleted and retained box IDs overlap")
    if plan.old_sta.sid != plan.new_sta.sid:
        errors.append("Old and new STA store sid differ")
    if plan.snapshot_hash != state.get("snapshot_hash"):
        errors.append("Plan hash differs from the collected snapshot")
    if preview is not None:
        expected_preview = build_sql_preview(plan)
        if preview.proposal_version != plan.proposal_version:
            errors.append("SQL preview proposal version differs from the plan")
        if preview.snapshot_hash != plan.snapshot_hash:
            errors.append("SQL preview snapshot hash differs from the plan")
        expected_ids = {
            "delete_product_ids": plan.delete_product_ids,
            "delete_detail_ids": plan.delete_detail_ids,
            "delete_empty_box_ids": plan.delete_empty_box_ids,
            "retained_product_ids": plan.retained_product_ids,
            "reset_box_ids": plan.reset_box_ids,
        }
        if preview.affected_ids.model_dump(mode="python") != expected_ids:
            errors.append("SQL preview affected IDs differ from the plan")
        if preview.model_dump(mode="json") != expected_preview.model_dump(mode="json"):
            errors.append("SQL preview content differs from the deterministic plan preview")
    result = ValidationResult(valid=not errors, errors=tuple(errors))
    return {
        "validation_result": result.model_dump(mode="json"),
        "error": "; ".join(errors) if errors else None,
        "audit_events": _audit("repair_plan_validated", errors=errors),
    }


def route_plan_validation(state: StaRecoveryState) -> str:
    result = ValidationResult.model_validate(state["validation_result"])
    return "request_approval" if result.valid else "request_manual_intervention"
