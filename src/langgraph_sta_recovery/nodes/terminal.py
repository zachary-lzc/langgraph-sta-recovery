"""Terminal workflow nodes."""

from langgraph_sta_recovery.schemas import WorkflowStage
from langgraph_sta_recovery.state import StaRecoveryState


def complete_recovery(state: StaRecoveryState) -> dict:
    return {
        "workflow_stage": WorkflowStage.COMPLETED.value,
        "terminal_reason": "sta_recovery_completed",
        "next_check_at": None,
        "waiting_reason": None,
        "error": None,
        "audit_events": [{"event": "sta_recovery_completed", "details": {}}],
    }


def cancel_recovery(state: StaRecoveryState) -> dict:
    return {
        "workflow_stage": WorkflowStage.CANCELLED.value,
        "terminal_reason": "sta_recovery_cancelled",
        "next_check_at": None,
        "waiting_reason": None,
        "audit_events": [{"event": "sta_recovery_cancelled", "details": {}}],
    }
