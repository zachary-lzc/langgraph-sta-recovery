"""Request normalization, context resolution, and evidence collection nodes."""

from typing import Any, Literal

from langgraph.types import Command

from langgraph_sta_recovery.adapters.lingxing import LingxingGatewayError
from langgraph_sta_recovery.adapters.mysql import RepositoryError
from langgraph_sta_recovery.schemas import NewStaContext, RepairSnapshot, WorkflowStage
from langgraph_sta_recovery.services import RecoveryServices
from langgraph_sta_recovery.snapshot import calculate_snapshot_hash
from langgraph_sta_recovery.state import StaRecoveryState


def _audit(event: str, **details: Any) -> list[dict[str, Any]]:
    return [{"event": event, "details": details}]


def normalize_request(state: StaRecoveryState) -> dict[str, Any]:
    skus = [str(sku).strip() for sku in state.get("target_skus", []) if str(sku).strip()]
    unique_skus = list(dict.fromkeys(skus))
    return {
        "exception_id": str(state.get("exception_id", "")).strip(),
        "tenant_id": str(state.get("tenant_id", "")).strip(),
        "submitted_by": str(state.get("submitted_by", "")).strip(),
        "old_sta_name": str(state.get("old_sta_name", "")).strip(),
        "new_sta_name": str(state.get("new_sta_name", "")).strip(),
        "target_skus": unique_skus,
        "reason": str(state.get("reason", "")).strip(),
        "proposal_version": state.get("proposal_version", 0),
        "workflow_stage": WorkflowStage.INTAKE.value,
        "audit_events": _audit("request_normalized", target_skus=unique_skus),
    }


def validate_request(state: StaRecoveryState) -> dict[str, Any]:
    required = (
        "exception_id",
        "tenant_id",
        "submitted_by",
        "old_sta_name",
        "new_sta_name",
        "reason",
    )
    missing = [field for field in required if not state.get(field)]
    if not state.get("target_skus"):
        missing.append("target_skus")
    valid = not missing and state.get("old_sta_name") != state.get("new_sta_name")
    error = None
    if missing:
        error = f"Missing required fields: {', '.join(missing)}"
    elif state.get("old_sta_name") == state.get("new_sta_name"):
        error = "Old and new STA names must differ"
    return {
        "request_valid": valid,
        "error": error,
        "audit_events": _audit("request_validated", valid=valid, error=error),
    }


def route_request(state: StaRecoveryState) -> str:
    return "resolve_sta_context" if state.get("request_valid") else "request_manual_intervention"


def resolve_sta_context(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> Command[Literal["collect_repair_evidence", "request_manual_intervention"]]:
    try:
        old_sta = services.queries.load_old_sta_context(
            tenant_id=state["tenant_id"],
            old_sta_name=state["old_sta_name"],
        )
        new_sta = services.lingxing.find_new_sta_by_exact_name(
            sid=old_sta.sid,
            inbound_plan_name=state["new_sta_name"],
        )
    except (RepositoryError, LingxingGatewayError) as exc:
        return Command(
            update={
                "workflow_stage": WorkflowStage.MANUAL.value,
                "pending_question": str(exc),
                "error": str(exc),
                "audit_events": _audit("sta_context_resolution_failed", error=str(exc)),
            },
            goto="request_manual_intervention",
        )
    return Command(
        update={
            "old_sta": old_sta.model_dump(mode="json"),
            "new_sta": new_sta.model_dump(mode="json"),
            "upload_baseline_task_id": old_sta.task_id,
            "workflow_stage": WorkflowStage.INVESTIGATION.value,
            "error": None,
            "audit_events": _audit(
                "sta_context_resolved",
                old_inbound_plan_id=old_sta.inbound_plan_id,
                new_inbound_plan_id=new_sta.inbound_plan_id,
            ),
        },
        goto="collect_repair_evidence",
    )


def collect_repair_evidence(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> Command[Literal["check_business_eligibility", "request_manual_intervention"]]:
    old_sta = state.get("old_sta") or {}
    new_sta = NewStaContext.model_validate(state["new_sta"])
    try:
        snapshot = services.queries.load_repair_snapshot(
            tenant_id=state["tenant_id"],
            inbound_plan_id=str(old_sta["inbound_plan_id"]),
            target_skus=tuple(state["target_skus"]),
        )
    except RepositoryError as exc:
        return Command(
            update={
                "workflow_stage": WorkflowStage.MANUAL.value,
                "pending_question": str(exc),
                "error": str(exc),
                "audit_events": _audit("evidence_collection_failed", error=str(exc)),
            },
            goto="request_manual_intervention",
        )
    snapshot_hash = calculate_snapshot_hash(snapshot, new_sta)
    return Command(
        update={
            "snapshot": snapshot.model_dump(mode="json"),
            "snapshot_hash": snapshot_hash,
            "workflow_stage": WorkflowStage.INVESTIGATION.value,
            "error": None,
            "audit_events": _audit(
                "repair_evidence_collected",
                product_count=len(snapshot.products),
                target_count=len(snapshot.target_products),
                box_count=len(snapshot.boxes),
                snapshot_hash=snapshot_hash,
            ),
        },
        goto="check_business_eligibility",
    )


def check_business_eligibility(state: StaRecoveryState) -> dict[str, Any]:
    snapshot = RepairSnapshot.model_validate(state["snapshot"])
    new_sta = NewStaContext.model_validate(state["new_sta"])
    requested = set(state["target_skus"])
    found = {product.sku for product in snapshot.target_products}
    errors: list[str] = []
    if snapshot.old_sta.sta_rule_compliant != 1:
        errors.append("Only preferential STA waves are supported")
    if found != requested:
        errors.append("Every requested SKU must resolve to a target product row")
    if snapshot.old_sta.sid != new_sta.sid:
        errors.append("Old and new STA must belong to the same store sid")
    if not snapshot.products or len(snapshot.target_products) == len(snapshot.products):
        errors.append("At least one product must remain in the new STA")
    return {
        "eligibility_valid": not errors,
        "validation_result": {"valid": not errors, "errors": errors},
        "error": "; ".join(errors) if errors else None,
        "audit_events": _audit("business_eligibility_checked", errors=errors),
    }


def route_eligibility(state: StaRecoveryState) -> str:
    return "build_removal_plan" if state.get("eligibility_valid") else "request_manual_intervention"
