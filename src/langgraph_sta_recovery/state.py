"""Shared LangGraph state and reducer definitions."""

from typing import Annotated, Any, TypedDict

from langgraph.graph.message import add_messages


def append_items(left: list[dict[str, Any]], right: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Append reducer values without mutating either input list."""

    return [*left, *right]


class StaRecoveryState(TypedDict, total=False):
    """Durable case file shared by all STA recovery nodes."""

    messages: Annotated[list[Any], add_messages]
    exception_id: str
    tenant_id: str
    submitted_by: str
    channel: str
    app_code: str
    chat_id: str
    created_at: str
    old_sta_name: str
    new_sta_name: str
    target_skus: list[str]
    repair_mode: str
    warehouse_operation_status: str
    reason: str
    request_valid: bool
    old_sta: dict[str, Any]
    new_sta: dict[str, Any]
    snapshot: dict[str, Any]
    snapshot_hash: str
    eligibility_valid: bool
    eligibility_disposition: str
    repair_plan: dict[str, Any]
    sql_preview: dict[str, Any]
    plan_explanation: str
    proposal_version: int
    validation_result: dict[str, Any]
    approval_status: str
    approval_comment: str
    approved_proposal_version: int | None
    approved_by: str | None
    repair_status: str
    repair_result: dict[str, Any]
    post_repair_validation: dict[str, Any]
    execution_idempotency_key: str
    upload_status: str
    upload_trigger_attempts: int
    upload_message_id: str | None
    upload_baseline_task_id: str | None
    upload_last_error: str | None
    new_sta_shipment_ids: list[str]
    matching_status: str
    matched_box_count: int
    expected_box_count: int
    matching_check_attempts: int
    delivery_status: str
    delivery_trigger_attempts: int
    delivery_message_id: str | None
    delivery_last_error: str | None
    delivery_triggered_at: str | None
    workflow_stage: str
    next_check_at: str | None
    waiting_reason: str | None
    pending_question: str | None
    manual_reason_code: str | None
    terminal_reason: str | None
    terminal_at: str | None
    terminal_by: str | None
    error: str | None
    audit_events: Annotated[list[dict[str, Any]], append_items]
