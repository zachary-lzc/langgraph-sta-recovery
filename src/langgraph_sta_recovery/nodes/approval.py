"""Human approval and manual-intervention interrupt nodes."""

from typing import Literal

from langgraph.types import Command, interrupt

from langgraph_sta_recovery.schemas import (
    ApprovalStatus,
    ManualReasonCode,
    WarehouseOperationStatus,
    WorkflowStage,
)
from langgraph_sta_recovery.state import StaRecoveryState


def request_approval(
    state: StaRecoveryState,
) -> Command[Literal["refresh_and_compare_snapshot", "collect_repair_evidence", "cancel_recovery"]]:
    decision = interrupt(
        {
            "kind": "approval",
            "exception_id": state["exception_id"],
            "proposal_version": state["proposal_version"],
            "snapshot_hash": state["snapshot_hash"],
            "old_sta": state["old_sta"],
            "new_sta": state["new_sta"],
            "repair_mode": state["repair_mode"],
            "warehouse_operation_status": state["warehouse_operation_status"],
            "target_skus": state["target_skus"],
            "repair_plan": state["repair_plan"],
            "sql_preview": state["sql_preview"],
            "plan_explanation": state["plan_explanation"],
            "instructions": "Approve, revise, or reject this exact proposal version.",
        }
    )
    action = decision.get("action")
    comment = str(decision.get("comment") or "")
    if action == "approve":
        approved_by = str(decision.get("approved_by") or "").strip()
        if not approved_by:
            raise ValueError("approved_by is required for approval")
        return Command(
            update={
                "approval_status": ApprovalStatus.APPROVED.value,
                "approval_comment": comment,
                "approved_by": approved_by,
                "approved_proposal_version": state["proposal_version"],
                "workflow_stage": WorkflowStage.REPAIR.value,
                "audit_events": [
                    {
                        "event": "repair_plan_approved",
                        "details": {
                            "approved_by": approved_by,
                            "proposal_version": state["proposal_version"],
                        },
                    }
                ],
            },
            goto="refresh_and_compare_snapshot",
        )
    if action == "revise":
        return Command(
            update={
                "approval_status": ApprovalStatus.REVISION_REQUIRED.value,
                "approval_comment": comment,
                "audit_events": [
                    {"event": "repair_plan_revision_requested", "details": {"comment": comment}}
                ],
            },
            goto="collect_repair_evidence",
        )
    if action == "reject":
        operator = str(decision.get("operator") or state.get("submitted_by") or "system").strip()
        return Command(
            update={
                "approval_status": ApprovalStatus.REJECTED.value,
                "approval_comment": comment,
                "terminal_by": operator,
                "audit_events": [
                    {"event": "repair_plan_rejected", "details": {"comment": comment}}
                ],
            },
            goto="cancel_recovery",
        )
    raise ValueError("approval action must be approve, revise, or reject")


def request_manual_intervention(
    state: StaRecoveryState,
) -> Command[Literal["validate_request", "collect_repair_evidence", "cancel_recovery"]]:
    decision = interrupt(
        {
            "kind": "manual_intervention",
            "exception_id": state.get("exception_id"),
            "stage": state.get("workflow_stage"),
            "reason_code": state.get("manual_reason_code"),
            "question": state.get("pending_question") or state.get("error"),
            "error": state.get("error"),
            "instructions": (
                "Choose retry_after_correction or terminate. When confirming warehouse "
                "status, include warehouse_operation_status."
            ),
        }
    )
    action = decision.get("action")
    if action == "retry_after_correction":
        operator = str(decision.get("operator") or "").strip()
        if not operator:
            raise ValueError("operator is required for manual retry")
        previous_status = state.get("warehouse_operation_status")
        confirmed_status = decision.get("warehouse_operation_status")
        warehouse_confirmation = state.get("manual_reason_code") == (
            ManualReasonCode.WAREHOUSE_STATUS_CONFIRMATION_REQUIRED.value
        )
        if warehouse_confirmation and confirmed_status is None:
            raise ValueError(
                "warehouse_operation_status is required for warehouse confirmation"
            )
        if not warehouse_confirmation and confirmed_status is not None:
            raise ValueError(
                "warehouse_operation_status is only accepted for warehouse confirmation"
            )
        update = {
            "workflow_stage": WorkflowStage.INVESTIGATION.value,
            "pending_question": None,
            "manual_reason_code": None,
            "error": None,
            "audit_events": [
                {
                    "event": "manual_retry_requested",
                    "details": {
                        "action": "retry_after_correction",
                        "operator": operator,
                        "previous_warehouse_operation_status": previous_status,
                        "confirmed_warehouse_operation_status": confirmed_status,
                    },
                }
            ],
        }
        if confirmed_status is not None:
            status = WarehouseOperationStatus(str(confirmed_status))
            if status is WarehouseOperationStatus.UNKNOWN:
                raise ValueError(
                    "warehouse confirmation must be completed or not_started"
                )
            update["warehouse_operation_status"] = status.value
            if status is WarehouseOperationStatus.NOT_STARTED:
                update["terminal_by"] = operator
        return Command(
            update=update,
            goto="collect_repair_evidence" if state.get("new_sta") else "validate_request",
        )
    if action == "terminate":
        operator = str(decision.get("operator") or "").strip()
        if not operator:
            raise ValueError("operator is required for manual termination")
        return Command(
            update={
                "pending_question": None,
                "manual_reason_code": None,
                "error": None,
                "terminal_by": operator,
                "audit_events": [
                    {
                        "event": "manual_termination_requested",
                        "details": {
                            "action": "terminate",
                            "operator": operator,
                            "warehouse_operation_status": state.get(
                                "warehouse_operation_status"
                            ),
                        },
                    }
                ]
            },
            goto="cancel_recovery",
        )
    raise ValueError("manual action must be retry_after_correction or terminate")
