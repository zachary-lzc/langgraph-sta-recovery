"""Render Graph results into a channel-safe conversation response."""

from collections.abc import Mapping
from typing import Any

from langgraph_sta_recovery.conversation.models import ConversationResponse, ResponseAction

_WAREHOUSE_REASON = "warehouse_operation_status_confirmation_required"


def interrupt_details(result: Mapping[str, Any]) -> tuple[str | None, dict[str, Any]]:
    """Return the first interrupt payload from invoke or checkpoint-shaped results."""

    interrupts = result.get("__interrupt__") or ()
    if not interrupts:
        return None, {}
    first = interrupts[0]
    if hasattr(first, "value"):
        first = first.value
    if isinstance(first, Mapping) and isinstance(first.get("value"), Mapping):
        first = first["value"]
    if not isinstance(first, Mapping):
        return None, {}
    payload = dict(first)
    kind = str(payload.get("kind") or "").strip() or None
    return kind, payload


def render_graph_result(
    result: Mapping[str, Any],
    *,
    event_id: str,
    text_override: str | None = None,
    blocked: bool = False,
) -> ConversationResponse:
    """Expose only fields required by the conversation and approval UI."""

    kind, payload = interrupt_details(result)
    stage = str(result.get("workflow_stage") or payload.get("stage") or "intake")
    summary = _safe_summary(result)
    text, actions = _content_for(stage=stage, kind=kind, payload=payload, summary=summary)
    return ConversationResponse(
        event_id=event_id,
        thread_id=_optional_text(result.get("exception_id") or payload.get("exception_id")),
        stage=stage,
        interrupt_kind=kind,
        text=text_override or text,
        summary=summary,
        actions=actions,
        blocked=blocked,
    )


def _content_for(
    *,
    stage: str,
    kind: str | None,
    payload: Mapping[str, Any],
    summary: Mapping[str, Any],
) -> tuple[str, list[ResponseAction]]:
    if kind == "manual_intervention":
        question = str(payload.get("question") or payload.get("error") or "流程需要人工处理。")
        if payload.get("reason_code") == _WAREHOUSE_REASON:
            return question, [
                ResponseAction(id="warehouse_completed", label="已完成", style="primary"),
                ResponseAction(id="warehouse_not_started", label="尚未开始"),
                ResponseAction(id="terminate", label="取消", style="danger"),
            ]
        return question, [ResponseAction(id="terminate", label="终止案件", style="danger")]
    if kind == "approval":
        counts = summary.get("counts") or {}
        text = (
            "已查询真实数据："
            f"迁移商品 {counts.get('retained_products', 0)} 条，"
            f"删除商品 {counts.get('deleted_products', 0)} 条，"
            f"删除明细 {counts.get('deleted_details', 0)} 条，"
            f"删除空箱 {counts.get('deleted_boxes', 0)} 个，"
            f"重置箱子 {counts.get('reset_boxes', 0)} 个。"
        )
        return text, [
            ResponseAction(id="view_sql", label="查看 SQL"),
            ResponseAction(id="approve", label="批准", style="primary"),
            ResponseAction(id="revise", label="修改"),
            ResponseAction(id="reject", label="拒绝", style="danger"),
        ]
    if kind == "upload_wait":
        return "修复已进入装箱上传等待阶段。", [
            ResponseAction(id="check", label="检查进度", style="primary")
        ]
    if kind == "delivery_wait":
        return "装箱上传已完成，正在等待配送服务结果。", [
            ResponseAction(id="check", label="检查进度", style="primary")
        ]
    if stage == "completed":
        return "STA 异常恢复流程已完成，案件已关闭。", []
    if stage == "cancelled":
        return "STA 异常恢复流程已取消，案件已关闭。", []
    return str(payload.get("error") or "STA 异常恢复流程已更新。"), []


def _safe_summary(result: Mapping[str, Any]) -> dict[str, Any]:
    plan = _as_mapping(result.get("repair_plan"))
    preview = _as_mapping(result.get("sql_preview"))
    old_sta = _as_mapping(result.get("old_sta"))
    new_sta = _as_mapping(result.get("new_sta"))
    summary: dict[str, Any] = {
        "repair_mode": result.get("repair_mode"),
        "old_sta_name": result.get("old_sta_name") or old_sta.get("inbound_plan_name"),
        "new_sta_name": result.get("new_sta_name") or new_sta.get("inbound_plan_name"),
        "target_skus": list(result.get("target_skus") or ()),
        "proposal_version": result.get("proposal_version"),
        "snapshot_hash": result.get("snapshot_hash"),
        "plan_explanation": result.get("plan_explanation"),
        "counts": {
            "deleted_products": len(plan.get("delete_product_ids") or ()),
            "deleted_details": len(plan.get("delete_detail_ids") or ()),
            "deleted_boxes": len(plan.get("delete_empty_box_ids") or ()),
            "retained_products": len(plan.get("retained_product_ids") or ()),
            "reset_boxes": len(plan.get("reset_box_ids") or ()),
        },
    }
    if preview:
        summary["sql_preview"] = {
            key: preview[key]
            for key in ("expanded_sql", "logic_summary", "warnings", "statement_count")
            if key in preview
        }
    for key in (
        "upload_status",
        "upload_message_id",
        "matching_status",
        "matched_box_count",
        "expected_box_count",
        "delivery_status",
        "delivery_message_id",
    ):
        if result.get(key) is not None:
            summary[key] = result[key]
    return summary


def _as_mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    return {}


def _optional_text(value: Any) -> str | None:
    normalized = str(value or "").strip()
    return normalized or None
