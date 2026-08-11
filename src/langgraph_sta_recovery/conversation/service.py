"""Application service that maps channel messages to durable LangGraph threads."""

import threading
import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any, Protocol

from langgraph_sta_recovery.conversation.intake import (
    IssueIntakeDraft,
    classify_warehouse_answer,
)
from langgraph_sta_recovery.conversation.models import (
    ConversationAction,
    ConversationMessage,
    ConversationResponse,
)
from langgraph_sta_recovery.conversation.render import (
    interrupt_details,
    render_graph_result,
)
from langgraph_sta_recovery.conversation.store import ConversationKey, ConversationStore
from langgraph_sta_recovery.schemas import WarehouseOperationStatus

_APP_CODE = "sta-recovery"
_WAREHOUSE_REASON = "warehouse_operation_status_confirmation_required"
_TERMINAL_STAGES = {"completed", "cancelled"}


class ConversationNotFoundError(LookupError):
    """The requested durable thread does not exist."""


class ConversationConflictError(RuntimeError):
    """The requested action does not match the current checkpoint."""


class IssueParser(Protocol):
    def parse(self, issue: str) -> IssueIntakeDraft: ...


class GraphRuntime(Protocol):
    def start(self, thread_id: str, initial_state: dict[str, Any]) -> dict[str, Any]: ...

    def resume(self, thread_id: str, payload: dict[str, Any]) -> dict[str, Any]: ...

    def inspect(self, thread_id: str) -> dict[str, Any]: ...

    def exists(self, thread_id: str) -> bool: ...


class RecoveryConversationService:
    """Coordinate intake, idempotency, Graph execution, and safe rendering."""

    def __init__(
        self,
        *,
        store: ConversationStore,
        parser: IssueParser,
        runtime: GraphRuntime,
        allow_database_writes: bool,
        live_write_allowed_threads: frozenset[str] | None = None,
        thread_id_factory: Callable[[], str] | None = None,
    ) -> None:
        self._store = store
        self._parser = parser
        self._runtime = runtime
        self._allow_database_writes = allow_database_writes
        self._live_write_allowed_threads = live_write_allowed_threads or frozenset()
        self._thread_id_factory = thread_id_factory or _new_thread_id
        self._lock = threading.RLock()

    def handle_message(self, message: ConversationMessage) -> ConversationResponse:
        with self._lock:
            duplicate = self._stored_response(message.app_code, message.event_id)
            if duplicate is not None:
                return duplicate
            key = ConversationKey(
                message.channel,
                message.app_code,
                message.chat_id,
                message.sender_id,
            )
            session = self._store.get_session(key)
            if session is None or session.active_thread_id is None:
                response = self._start_or_collect(message, key, session)
            else:
                response = self._continue(message, session.active_thread_id)
            self._save_response(message.app_code, response)
            if response.stage in _TERMINAL_STAGES:
                self._store.clear_active_thread(key)
            return response

    def handle_action(
        self,
        thread_id: str,
        action: ConversationAction,
    ) -> ConversationResponse:
        with self._lock:
            duplicate = self._stored_response(_APP_CODE, action.event_id)
            if duplicate is not None:
                return duplicate
            if not self._runtime.exists(thread_id):
                raise ConversationNotFoundError(f"STA recovery case not found: {thread_id}")
            current = self._runtime.inspect(thread_id)
            kind, payload = interrupt_details(current)
            response = self._apply_action(thread_id, action, current, kind, payload)
            self._save_response(_APP_CODE, response)
            return response

    def inspect(self, thread_id: str) -> ConversationResponse:
        if not self._runtime.exists(thread_id):
            raise ConversationNotFoundError(f"STA recovery case not found: {thread_id}")
        return render_graph_result(
            self._runtime.inspect(thread_id),
            event_id=f"inspect:{thread_id}",
        )

    def _start_or_collect(self, message, key, session) -> ConversationResponse:
        parsed = self._parser.parse(message.text)
        draft = _merge_draft(session.intake_draft if session else {}, parsed)
        missing = draft.missing_fields()
        if missing:
            self._store.save_draft(key, draft.model_dump(mode="json"))
            return ConversationResponse(
                event_id=message.event_id,
                stage="intake",
                text=_missing_field_question(missing[0]),
            )

        thread_id = self._thread_id_factory()
        initial_state = {
            "exception_id": thread_id,
            "tenant_id": message.app_code,
            "submitted_by": message.sender_id,
            "old_sta_name": draft.old_sta_name,
            "new_sta_name": draft.new_sta_name,
            "target_skus": list(draft.target_skus),
            "repair_mode": draft.repair_mode.value if draft.repair_mode else "",
            "warehouse_operation_status": draft.warehouse_operation_status.value,
            "reason": draft.reason,
            "messages": [],
            "audit_events": [],
        }
        result = self._runtime.start(thread_id, initial_state)
        self._store.activate_thread(key, thread_id)
        self._store.save_draft(key, {})
        return render_graph_result(result, event_id=message.event_id)

    def _continue(self, message: ConversationMessage, thread_id: str) -> ConversationResponse:
        if not self._runtime.exists(thread_id):
            raise ConversationNotFoundError(f"STA recovery case not found: {thread_id}")
        current = self._runtime.inspect(thread_id)
        kind, payload = interrupt_details(current)
        if kind != "manual_intervention" or payload.get("reason_code") != _WAREHOUSE_REASON:
            return render_graph_result(current, event_id=message.event_id)

        answer = classify_warehouse_answer(message.text)
        if answer is None:
            return render_graph_result(
                current,
                event_id=message.event_id,
                text_override=(
                    "为避免错误修改数据，请明确确认：仓库是“已完成作业”还是“尚未开始作业”？"
                ),
            )
        if answer == "terminate":
            resume_payload = {"action": "terminate", "operator": message.sender_id}
        else:
            resume_payload = {
                "action": "retry_after_correction",
                "warehouse_operation_status": answer.value,
                "operator": message.sender_id,
            }
        return render_graph_result(
            self._runtime.resume(thread_id, resume_payload),
            event_id=message.event_id,
        )

    def _apply_action(self, thread_id, action, current, kind, payload):
        if action.action == "view_sql":
            sql_preview = current.get("sql_preview") or {}
            if hasattr(sql_preview, "model_dump"):
                sql_preview = sql_preview.model_dump(mode="json")
            sql = str(sql_preview.get("expanded_sql") or "当前方案没有 SQL Preview。")
            return render_graph_result(current, event_id=action.event_id, text_override=sql)

        if action.action in {"approve", "revise", "reject"}:
            self._require_approval_binding(action, current, kind)
            write_allowed = (
                self._allow_database_writes and thread_id in self._live_write_allowed_threads
            )
            if action.action == "approve" and not write_allowed:
                return render_graph_result(
                    current,
                    event_id=action.event_id,
                    text_override=("当前案件未获得真实数据库写入授权，本次批准未执行。"),
                    blocked=True,
                )
            resume_payload = {
                "action": action.action,
                "comment": action.comment,
            }
            if action.action == "approve":
                resume_payload["approved_by"] = action.operator
        elif action.action in {"warehouse_completed", "warehouse_not_started"}:
            if kind != "manual_intervention" or payload.get("reason_code") != _WAREHOUSE_REASON:
                raise ConversationConflictError("warehouse action does not match current interrupt")
            status = (
                WarehouseOperationStatus.COMPLETED
                if action.action == "warehouse_completed"
                else WarehouseOperationStatus.NOT_STARTED
            )
            resume_payload = {
                "action": "retry_after_correction",
                "warehouse_operation_status": status.value,
                "operator": action.operator,
            }
        elif action.action == "check":
            if current.get("workflow_stage") in _TERMINAL_STAGES:
                return render_graph_result(current, event_id=action.event_id)
            if kind not in {"upload_wait", "delivery_wait"}:
                raise ConversationConflictError("check action does not match current interrupt")
            resume_payload = {"action": "check"}
        elif action.action == "terminate":
            if kind != "manual_intervention":
                raise ConversationConflictError("terminate does not match current interrupt")
            resume_payload = {"action": "terminate", "operator": action.operator}
        else:
            raise ConversationConflictError(f"unsupported action: {action.action}")

        return render_graph_result(
            self._runtime.resume(thread_id, resume_payload),
            event_id=action.event_id,
        )

    @staticmethod
    def _require_approval_binding(action, current, kind) -> None:
        if kind != "approval":
            raise ConversationConflictError("approval action does not match current interrupt")
        if action.proposal_version != current.get("proposal_version"):
            raise ConversationConflictError("proposal version does not match current checkpoint")
        if action.snapshot_hash != current.get("snapshot_hash"):
            raise ConversationConflictError("snapshot hash does not match current checkpoint")

    def _stored_response(self, app_code: str, event_id: str) -> ConversationResponse | None:
        stored = self._store.get_event_response(app_code, event_id)
        return None if stored is None else ConversationResponse.model_validate(stored)

    def _save_response(self, app_code: str, response: ConversationResponse) -> None:
        self._store.save_event_response(
            app_code,
            response.event_id,
            response.model_dump(mode="json"),
        )


def _merge_draft(stored: Mapping[str, Any], parsed: IssueIntakeDraft) -> IssueIntakeDraft:
    values = dict(stored)
    incoming = parsed.model_dump(mode="json")

    if values.get("old_sta_name") and not values.get("new_sta_name"):
        candidate = incoming.get("new_sta_name") or incoming.get("old_sta_name")
        if candidate and candidate != values["old_sta_name"]:
            incoming["new_sta_name"] = candidate
            incoming["old_sta_name"] = None

    for key, value in incoming.items():
        if value in (None, "", [], ()):
            continue
        existing = values.get(key)
        if key == "warehouse_operation_status":
            if existing not in (None, "", "unknown") or value == "unknown":
                continue
        elif existing not in (None, "", [], ()):
            continue
        values[key] = value
    return IssueIntakeDraft.model_validate(values)


def _missing_field_question(field: str) -> str:
    return {
        "old_sta_name": "请提供旧 STA 名称。",
        "new_sta_name": "请提供重新创建的新 STA 名称。",
        "repair_mode": "请确认是整体迁移，还是删除指定 SKU。",
        "target_skus": "请提供需要整行删除的 SKU。",
        "reason": "请补充本次异常原因。",
    }[field]


def _new_thread_id() -> str:
    timestamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    return f"EX-{timestamp}-{uuid.uuid4().hex[:6].upper()}"
