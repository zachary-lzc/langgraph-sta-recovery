"""Deterministic repair planning and AI-only explanation."""

from typing import Any

from langgraph_sta_recovery.schemas import (
    NewStaContext,
    RemovalRepairPlan,
    RepairSnapshot,
    ValidationResult,
    WorkflowStage,
)
from langgraph_sta_recovery.services import RecoveryServices
from langgraph_sta_recovery.snapshot import calculate_snapshot_hash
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
) -> RemovalRepairPlan:
    delete_product_ids = tuple(sorted(product.id for product in snapshot.target_products))
    delete_detail_ids = tuple(sorted(detail.id for detail in snapshot.target_details))
    delete_empty_box_ids = tuple(sorted(snapshot.empty_box_ids))
    target_ids = set(delete_product_ids)
    retained_product_ids = tuple(
        sorted(product.id for product in snapshot.products if product.id not in target_ids)
    )
    deleted_box_ids = set(delete_empty_box_ids)
    reset_box_ids = tuple(sorted(box.id for box in snapshot.boxes if box.id not in deleted_box_ids))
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
    )
    return {
        "repair_plan": plan.model_dump(mode="json"),
        "proposal_version": version,
        "approval_status": "pending",
        "workflow_stage": WorkflowStage.APPROVAL.value,
        "audit_events": _audit("removal_plan_built", proposal_version=version),
    }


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
    if set(plan.target_skus) != set(state["target_skus"]):
        errors.append("Plan target SKUs differ from the request")
    if not plan.delete_product_ids:
        errors.append("Plan must delete at least one target product")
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
    result = ValidationResult(valid=not errors, errors=tuple(errors))
    return {
        "validation_result": result.model_dump(mode="json"),
        "error": "; ".join(errors) if errors else None,
        "audit_events": _audit("repair_plan_validated", errors=errors),
    }


def route_plan_validation(state: StaRecoveryState) -> str:
    result = ValidationResult.model_validate(state["validation_result"])
    return "request_approval" if result.valid else "request_manual_intervention"
