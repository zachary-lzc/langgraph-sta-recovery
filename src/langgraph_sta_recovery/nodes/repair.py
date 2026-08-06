"""Approval refresh, guarded transaction execution, and post-write verification."""

from typing import Literal

from langgraph.types import Command

from langgraph_sta_recovery.schemas import (
    ApprovalStatus,
    RemovalRepairPlan,
    WorkflowStage,
)
from langgraph_sta_recovery.services import RecoveryServices
from langgraph_sta_recovery.snapshot import calculate_snapshot_hash
from langgraph_sta_recovery.state import StaRecoveryState


def refresh_and_compare_snapshot(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> Command[Literal["execute_repair_transaction", "check_business_eligibility"]]:
    plan = RemovalRepairPlan.model_validate(state["repair_plan"])
    current = services.queries.load_repair_snapshot(
        tenant_id=state["tenant_id"],
        inbound_plan_id=plan.old_sta.inbound_plan_id,
        target_skus=plan.target_skus,
    )
    current_hash = calculate_snapshot_hash(current, plan.new_sta)
    if current_hash != plan.snapshot_hash:
        return Command(
            update={
                "snapshot": current.model_dump(mode="json"),
                "snapshot_hash": current_hash,
                "approval_status": ApprovalStatus.REVISION_REQUIRED.value,
                "approved_proposal_version": None,
                "error": "Business data changed after approval",
                "audit_events": [
                    {
                        "event": "approved_snapshot_became_stale",
                        "details": {"old_hash": plan.snapshot_hash, "new_hash": current_hash},
                    }
                ],
            },
            goto="check_business_eligibility",
        )
    return Command(
        update={
            "audit_events": [
                {"event": "approved_snapshot_refreshed", "details": {"hash": current_hash}}
            ]
        },
        goto="execute_repair_transaction",
    )


def execute_repair_transaction(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> dict:
    plan = RemovalRepairPlan.model_validate(state["repair_plan"])
    if state.get("approval_status") != ApprovalStatus.APPROVED.value:
        raise PermissionError("Repair execution requires approved status")
    if state.get("approved_proposal_version") != plan.proposal_version:
        raise PermissionError("Approved proposal version differs from current plan")
    idempotency_key = f"{state['exception_id']}:{plan.proposal_version}:repair"
    result = services.repair.execute_remove_skus(
        tenant_id=state["tenant_id"],
        plan=plan,
        approved_snapshot_hash=plan.snapshot_hash,
        idempotency_key=idempotency_key,
    )
    return {
        "execution_idempotency_key": idempotency_key,
        "repair_status": result.status.value,
        "repair_result": result.model_dump(mode="json"),
        "workflow_stage": WorkflowStage.REPAIR.value,
        "audit_events": [
            {"event": "repair_transaction_applied", "details": result.model_dump(mode="json")}
        ],
    }


def verify_repair_result(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> Command[Literal["trigger_upload_recovery", "request_manual_intervention"]]:
    plan = RemovalRepairPlan.model_validate(state["repair_plan"])
    errors = services.repair.verify_repair(tenant_id=state["tenant_id"], plan=plan)
    if errors:
        return Command(
            update={
                "post_repair_validation": {"valid": False, "errors": list(errors)},
                "workflow_stage": WorkflowStage.MANUAL.value,
                "pending_question": "Database repair verification failed",
                "error": "; ".join(errors),
                "audit_events": [
                    {"event": "repair_verification_failed", "details": {"errors": list(errors)}}
                ],
            },
            goto="request_manual_intervention",
        )
    return Command(
        update={
            "post_repair_validation": {"valid": True, "errors": []},
            "error": None,
            "audit_events": [{"event": "repair_verified", "details": {}}],
        },
        goto="trigger_upload_recovery",
    )
