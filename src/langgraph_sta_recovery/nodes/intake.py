"""Request normalization, context resolution, and evidence collection nodes."""

from typing import Any, Literal

from langgraph.types import Command

from langgraph_sta_recovery.adapters.lingxing import LingxingGatewayError
from langgraph_sta_recovery.adapters.mysql import RepositoryError
from langgraph_sta_recovery.schemas import (
    ManualReasonCode,
    NewStaContext,
    RepairMode,
    RepairSnapshot,
    WarehouseOperationStatus,
    WorkflowStage,
)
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
        "repair_mode": str(state.get("repair_mode", "")).strip(),
        "warehouse_operation_status": str(
            state.get("warehouse_operation_status", "")
        ).strip(),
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
        "repair_mode",
        "warehouse_operation_status",
        "reason",
    )
    missing = [field for field in required if not state.get(field)]
    mode: RepairMode | None = None
    operation_status: WarehouseOperationStatus | None = None
    try:
        if state.get("repair_mode"):
            mode = RepairMode(state["repair_mode"])
    except ValueError:
        pass
    try:
        if state.get("warehouse_operation_status"):
            operation_status = WarehouseOperationStatus(state["warehouse_operation_status"])
    except ValueError:
        pass
    if state.get("repair_mode") and mode is None:
        missing.append("valid_repair_mode")
    if state.get("warehouse_operation_status") and operation_status is None:
        missing.append("valid_warehouse_operation_status")
    if mode is RepairMode.REMOVE_SKUS and not state.get("target_skus"):
        missing.append("target_skus")
    valid = not missing and state.get("old_sta_name") != state.get("new_sta_name")
    error = None
    manual_reason_code = None
    pending_question = None
    if missing:
        error = f"Missing required fields: {', '.join(missing)}"
    elif state.get("old_sta_name") == state.get("new_sta_name"):
        error = "Old and new STA names must differ"
    elif operation_status is WarehouseOperationStatus.UNKNOWN:
        valid = False
        error = "Warehouse operation status must be confirmed before recovery"
        manual_reason_code = (
            ManualReasonCode.WAREHOUSE_STATUS_CONFIRMATION_REQUIRED.value
        )
        pending_question = (
            "仓库作业状态尚未确认。请确认仓库是否已经完成作业，"
            "以便复用现有拣货和装箱数据。"
        )
    elif mode is RepairMode.FULL_STA_MIGRATION and state.get("target_skus"):
        valid = False
        error = "Full STA migration must not include target SKUs"
    return {
        "request_valid": valid,
        "error": error,
        "manual_reason_code": manual_reason_code,
        "pending_question": pending_question,
        "audit_events": _audit("request_validated", valid=valid, error=error),
    }


def route_request(state: StaRecoveryState) -> str:
    if not state.get("request_valid"):
        return "request_manual_intervention"
    if state.get("warehouse_operation_status") == WarehouseOperationStatus.NOT_STARTED.value:
        return "cancel_recovery"
    return "resolve_sta_context"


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
    repair_mode = RepairMode(state["repair_mode"])
    operation_status = WarehouseOperationStatus(state["warehouse_operation_status"])
    errors: list[str] = []
    disposition = "manual"
    if operation_status is WarehouseOperationStatus.NOT_STARTED:
        errors.append("Warehouse work has not started; use the standard delete-and-rebuild flow")
        disposition = "cancel"
    elif operation_status is not WarehouseOperationStatus.COMPLETED:
        errors.append("Warehouse operation status must be confirmed before recovery")
    if snapshot.old_sta.sta_rule_compliant != 1:
        errors.append("Only preferential STA waves are supported")
    if repair_mode is RepairMode.REMOVE_SKUS:
        if found != requested:
            errors.append("Every requested SKU must resolve to a target product row")
        if not snapshot.products or len(snapshot.target_products) == len(snapshot.products):
            errors.append("At least one product must remain in the new STA")
    else:
        if requested or snapshot.target_products or snapshot.target_details:
            errors.append("Full STA migration must not contain target SKU rows")
        if not snapshot.products:
            errors.append("Full STA migration requires at least one product")
    if snapshot.old_sta.sid != new_sta.sid:
        errors.append("Old and new STA must belong to the same store sid")
    if not errors:
        disposition = "eligible"
    return {
        "eligibility_valid": not errors,
        "eligibility_disposition": disposition,
        "validation_result": {"valid": not errors, "errors": errors},
        "error": "; ".join(errors) if errors else None,
        "audit_events": _audit("business_eligibility_checked", errors=errors),
    }


def route_eligibility(state: StaRecoveryState) -> str:
    disposition = state.get("eligibility_disposition")
    if disposition == "eligible":
        return "build_removal_plan"
    if disposition == "cancel":
        return "cancel_recovery"
    return "request_manual_intervention"
