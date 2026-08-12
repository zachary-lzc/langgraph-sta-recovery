"""Terminal workflow nodes."""

from datetime import UTC, datetime

from langgraph_sta_recovery.schemas import WorkflowStage
from langgraph_sta_recovery.state import StaRecoveryState


def complete_recovery(state: StaRecoveryState) -> dict:
    return {
        "workflow_stage": WorkflowStage.COMPLETED.value,
        "terminal_reason": "sta_recovery_completed",
        "terminal_at": datetime.now(UTC).isoformat(),
        "terminal_by": "system",
        "next_check_at": None,
        "waiting_reason": None,
        "error": None,
        "audit_events": [{"event": "sta_recovery_completed", "details": {}}],
    }


def cancel_recovery(state: StaRecoveryState) -> dict:
    return {
        "workflow_stage": WorkflowStage.CANCELLED.value,
        "terminal_reason": "sta_recovery_cancelled",
        "terminal_at": datetime.now(UTC).isoformat(),
        "terminal_by": state.get("terminal_by") or "system",
        "next_check_at": None,
        "waiting_reason": None,
        "audit_events": [{"event": "sta_recovery_cancelled", "details": {}}],
    }
