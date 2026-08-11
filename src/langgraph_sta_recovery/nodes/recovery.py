"""Upload and delivery compensation loops with durable interrupts."""

from datetime import UTC, datetime, timedelta
from typing import Literal

from langgraph.types import Command, interrupt

from langgraph_sta_recovery.schemas import (
    MatchingStatus,
    NewStaContext,
    OldStaContext,
    ProgressStatus,
    UploadProgress,
    WorkflowStage,
)
from langgraph_sta_recovery.services import RecoveryServices
from langgraph_sta_recovery.state import StaRecoveryState


def _next_check_iso(seconds: int = 30) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat()


def trigger_upload_recovery(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> Command[Literal["wait_for_upload", "request_manual_intervention"]]:
    old_sta = OldStaContext.model_validate(state["old_sta"])
    attempts = state.get("upload_trigger_attempts", 0) + 1
    key = f"{state['exception_id']}:{state['proposal_version']}:upload:{attempts}"
    try:
        published = services.publisher.publish_upload_packing(
            wave_picking_no=old_sta.wave_picking_no,
            idempotency_key=key,
        )
    except Exception as exc:
        return _publish_failure(
            reason_code="upload_publish_failed",
            question="数据库修复已提交，但装箱上传消息发布失败，需要人工补偿。",
            error_type=type(exc).__name__,
            idempotency_key=key,
        )
    return Command(
        update={
            "upload_status": ProgressStatus.PENDING.value,
            "upload_trigger_attempts": attempts,
            "upload_message_id": published.message_id,
            "workflow_stage": WorkflowStage.UPLOAD_WAIT.value,
            "next_check_at": _next_check_iso(),
            "waiting_reason": "Waiting for packing upload, shipment creation, and FBA matching",
            "audit_events": [
                {
                    "event": "upload_recovery_triggered",
                    "details": {"attempt": attempts, "message_id": published.message_id},
                }
            ],
        },
        goto="wait_for_upload",
    )


def wait_for_upload(state: StaRecoveryState) -> Command[Literal["check_upload_progress"]]:
    interrupt(
        {
            "kind": "upload_wait",
            "exception_id": state["exception_id"],
            "next_check_at": state["next_check_at"],
            "attempts": state["upload_trigger_attempts"],
            "message": state["waiting_reason"],
        }
    )
    return Command(goto="check_upload_progress")


def check_upload_progress(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> Command[Literal["check_new_fba_matching", "evaluate_upload_recovery"]]:
    old_sta = OldStaContext.model_validate(state["old_sta"])
    new_sta = NewStaContext.model_validate(state["new_sta"])
    progress = services.queries.load_upload_progress(
        tenant_id=state["tenant_id"],
        wave_picking_no=old_sta.wave_picking_no,
        new_inbound_plan_id=new_sta.inbound_plan_id,
        baseline_task_id=state.get("upload_baseline_task_id"),
    )
    if progress.status is ProgressStatus.PENDING and progress.task_id:
        external = services.lingxing.get_task_status(sid=new_sta.sid, task_id=progress.task_id)
        progress = UploadProgress(
            status=external.status,
            task_id=external.task_id,
            error=external.error,
        )
    update = {
        "upload_status": progress.status.value,
        "upload_last_error": progress.error,
        "audit_events": [
            {"event": "upload_progress_checked", "details": progress.model_dump(mode="json")}
        ],
    }
    goto = (
        "evaluate_upload_recovery"
        if progress.status is ProgressStatus.FAILED
        else "check_new_fba_matching"
    )
    return Command(update=update, goto=goto)


def check_new_fba_matching(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> dict:
    old_sta = OldStaContext.model_validate(state["old_sta"])
    new_sta = NewStaContext.model_validate(state["new_sta"])
    shipment_ids = services.lingxing.list_shipment_ids(
        sid=new_sta.sid,
        inbound_plan_id=new_sta.inbound_plan_id,
    )
    progress = services.queries.load_box_matching_progress(
        tenant_id=state["tenant_id"],
        wave_picking_no=old_sta.wave_picking_no,
        new_shipment_ids=shipment_ids,
    )
    return {
        "new_sta_shipment_ids": sorted(shipment_ids),
        "matching_status": progress.status.value,
        "matched_box_count": progress.matched_count,
        "expected_box_count": progress.expected_count,
        "matching_check_attempts": state.get("matching_check_attempts", 0) + 1,
        "audit_events": [
            {"event": "fba_matching_checked", "details": progress.model_dump(mode="json")}
        ],
    }


def evaluate_upload_recovery(
    state: StaRecoveryState,
    *,
    max_recovery_attempts: int,
) -> Command[
    Literal[
        "wait_for_upload",
        "trigger_upload_recovery",
        "trigger_delivery_recovery",
        "request_manual_intervention",
    ]
]:
    attempts = state.get("upload_trigger_attempts", 0)
    if state.get("matching_status") == MatchingStatus.MATCHED.value:
        return Command(goto="trigger_delivery_recovery")
    if state.get("upload_status") == ProgressStatus.FAILED.value:
        if attempts < max_recovery_attempts:
            return Command(goto="trigger_upload_recovery")
        return Command(
            update={
                "workflow_stage": WorkflowStage.MANUAL.value,
                "pending_question": "Upload recovery exceeded its retry limit",
                "error": state.get("upload_last_error") or "upload recovery failed",
            },
            goto="request_manual_intervention",
        )
    return Command(
        update={"next_check_at": _next_check_iso()},
        goto="wait_for_upload",
    )


def trigger_delivery_recovery(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> Command[Literal["wait_for_delivery", "request_manual_intervention"]]:
    old_sta = OldStaContext.model_validate(state["old_sta"])
    new_sta = NewStaContext.model_validate(state["new_sta"])
    attempts = state.get("delivery_trigger_attempts", 0) + 1
    key = f"{state['exception_id']}:{state['proposal_version']}:delivery:{attempts}"
    try:
        published = services.publisher.publish_upload_delivery(
            wave_picking_no=old_sta.wave_picking_no,
            inbound_plan_id=new_sta.inbound_plan_id,
            idempotency_key=key,
        )
    except Exception as exc:
        return _publish_failure(
            reason_code="delivery_publish_failed",
            question="装箱上传已完成，但配送消息发布失败，需要人工补偿。",
            error_type=type(exc).__name__,
            idempotency_key=key,
        )
    now = datetime.now(UTC)
    return Command(
        update={
            "delivery_status": ProgressStatus.PENDING.value,
            "delivery_trigger_attempts": attempts,
            "delivery_message_id": published.message_id,
            "delivery_triggered_at": now.isoformat(),
            "workflow_stage": WorkflowStage.DELIVERY_WAIT.value,
            "next_check_at": (now + timedelta(seconds=30)).isoformat(),
            "waiting_reason": "Waiting for delivery confirmation and shipment packing update",
            "audit_events": [
                {
                    "event": "delivery_recovery_triggered",
                    "details": {"attempt": attempts, "message_id": published.message_id},
                }
            ],
        },
        goto="wait_for_delivery",
    )


def _publish_failure(
    *,
    reason_code: str,
    question: str,
    error_type: str,
    idempotency_key: str,
) -> Command[Literal["request_manual_intervention"]]:
    return Command(
        update={
            "workflow_stage": WorkflowStage.MANUAL.value,
            "manual_reason_code": reason_code,
            "pending_question": question,
            "error": error_type,
            "audit_events": [
                {
                    "event": reason_code,
                    "details": {
                        "error_type": error_type,
                        "idempotency_key": idempotency_key,
                    },
                }
            ],
        },
        goto="request_manual_intervention",
    )


def wait_for_delivery(state: StaRecoveryState) -> Command[Literal["check_delivery_progress"]]:
    interrupt(
        {
            "kind": "delivery_wait",
            "exception_id": state["exception_id"],
            "next_check_at": state["next_check_at"],
            "attempts": state["delivery_trigger_attempts"],
            "message": state["waiting_reason"],
        }
    )
    return Command(goto="check_delivery_progress")


def check_delivery_progress(
    state: StaRecoveryState,
    *,
    services: RecoveryServices,
) -> dict:
    old_sta = OldStaContext.model_validate(state["old_sta"])
    progress = services.queries.load_delivery_progress(
        tenant_id=state["tenant_id"],
        wave_picking_no=old_sta.wave_picking_no,
        new_shipment_ids=frozenset(state["new_sta_shipment_ids"]),
        delivery_triggered_at=datetime.fromisoformat(state["delivery_triggered_at"]),
    )
    return {
        "delivery_status": progress.status.value,
        "delivery_last_error": (
            f"Incomplete boxes: {list(progress.failed_box_ids)}"
            if progress.status is ProgressStatus.FAILED
            else None
        ),
        "audit_events": [
            {"event": "delivery_progress_checked", "details": progress.model_dump(mode="json")}
        ],
    }


def evaluate_delivery_recovery(
    state: StaRecoveryState,
    *,
    max_recovery_attempts: int,
) -> Command[
    Literal[
        "wait_for_delivery",
        "trigger_delivery_recovery",
        "complete_recovery",
        "request_manual_intervention",
    ]
]:
    status = state.get("delivery_status")
    attempts = state.get("delivery_trigger_attempts", 0)
    if status == ProgressStatus.SUCCEEDED.value:
        return Command(goto="complete_recovery")
    if status == ProgressStatus.FAILED.value:
        if attempts < max_recovery_attempts:
            return Command(goto="trigger_delivery_recovery")
        return Command(
            update={
                "workflow_stage": WorkflowStage.MANUAL.value,
                "pending_question": "Delivery recovery exceeded its retry limit",
                "error": state.get("delivery_last_error") or "delivery recovery failed",
            },
            goto="request_manual_intervention",
        )
    return Command(
        update={"next_check_at": _next_check_iso()},
        goto="wait_for_delivery",
    )
