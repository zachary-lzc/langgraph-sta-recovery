"""Application service that maps channel messages to durable LangGraph threads."""

import base64
import json
import threading
import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any, Protocol

from langgraph_sta_recovery.conversation.history import (
    HistoryQuery,
    HistoryQueryKind,
    build_langfuse_session_url,
    parse_history_query,
)
from langgraph_sta_recovery.conversation.intake import (
    IssueIntakeDraft,
    classify_warehouse_answer,
)
from langgraph_sta_recovery.conversation.models import (
    CaseListResponse,
    CaseStatisticsResponse,
    CaseSummary,
    ConversationAction,
    ConversationMessage,
    ConversationResponse,
    ResponseLink,
)
from langgraph_sta_recovery.conversation.render import (
    interrupt_details,
    render_graph_result,
)
from langgraph_sta_recovery.conversation.store import (
    ConversationKey,
    ConversationStore,
    RecoveryCaseRecord,
)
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
        now_factory: Callable[[], datetime] | None = None,
        langfuse_viewer_base_url: str | None = None,
        langfuse_project_id: str | None = None,
    ) -> None:
        self._store = store
        self._parser = parser
        self._runtime = runtime
        self._allow_database_writes = allow_database_writes
        self._live_write_allowed_threads = live_write_allowed_threads or frozenset()
        self._thread_id_factory = thread_id_factory or _new_thread_id
        self._now_factory = now_factory or (lambda: datetime.now(UTC))
        self._langfuse_viewer_base_url = langfuse_viewer_base_url
        self._langfuse_project_id = langfuse_project_id
        self._lock = threading.RLock()

    def handle_message(self, message: ConversationMessage) -> ConversationResponse:
        with self._lock:
            duplicate = self._stored_response(message.app_code, message.event_id)
            if duplicate is not None:
                return duplicate
            history_query = parse_history_query(message.text, now=self._now_factory())
            if history_query is not None:
                response = self._handle_history_query(message, history_query)
                self._save_response(message.app_code, response)
                return response
            key = ConversationKey(
                message.channel,
                message.app_code,
                message.chat_id,
                message.sender_id,
            )
            session = self._store.get_session(key)
            if session is not None and session.active_thread_id is not None:
                active_thread_id = session.active_thread_id
                if not self._runtime.exists(active_thread_id):
                    self._store.clear_active_thread_by_thread_id(active_thread_id)
                    session = self._store.get_session(key)
                else:
                    current = self._runtime.inspect(active_thread_id)
                    if _stage(current) in _TERMINAL_STAGES:
                        self._project_and_finalize(current)
                        session = self._store.get_session(key)
            if session is None or session.active_thread_id is None:
                response = self._start_or_collect(message, key, session)
            else:
                response = self._continue(message, session.active_thread_id)
            self._save_response(message.app_code, response)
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
            latest = self._runtime.inspect(thread_id)
            self._project_and_finalize(latest, created_by=action.operator)
            self._save_response(_APP_CODE, response)
            return response

    def inspect(self, thread_id: str) -> ConversationResponse:
        if not self._runtime.exists(thread_id):
            raise ConversationNotFoundError(f"STA recovery case not found: {thread_id}")
        return render_graph_result(
            self._runtime.inspect(thread_id),
            event_id=f"inspect:{thread_id}",
        )

    def case_statistics(
        self,
        start_utc: str | None,
        end_utc: str | None,
    ) -> CaseStatisticsResponse:
        statistics = self._store.case_statistics(start_utc, end_utc)
        return CaseStatisticsResponse(
            range_start=start_utc,
            range_end=end_utc,
            total=statistics.total,
            completed=statistics.completed,
            cancelled=statistics.cancelled,
            in_progress=statistics.in_progress,
            terminal=statistics.terminal,
        )

    def list_cases(
        self,
        *,
        start_utc: str | None,
        end_utc: str | None,
        stage: str | None,
        limit: int,
        cursor: str | None,
    ) -> CaseListResponse:
        decoded_cursor = _decode_cursor(cursor) if cursor else None
        records = self._store.list_cases(
            start_utc=start_utc,
            end_utc=end_utc,
            stage=stage,
            limit=limit,
            cursor=decoded_cursor,
        )
        next_cursor = None
        if len(records) == limit:
            last = records[-1]
            next_cursor = _encode_cursor(last.created_at, last.thread_id)
        return CaseListResponse(
            items=[CaseSummary.model_validate(_case_summary(record)) for record in records],
            next_cursor=next_cursor,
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
            "channel": message.channel,
            "app_code": message.app_code,
            "chat_id": message.chat_id,
            "created_at": self._utc_now(),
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
        self._project_and_finalize(
            result,
            app_code=message.app_code,
            chat_id=message.chat_id,
            created_by=message.sender_id,
            created_at=initial_state["created_at"],
        )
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
        result = self._runtime.resume(thread_id, resume_payload)
        self._project_and_finalize(result, created_by=message.sender_id)
        return render_graph_result(result, event_id=message.event_id)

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
            elif action.action == "reject":
                resume_payload["operator"] = action.operator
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

    def _project_and_finalize(
        self,
        result: Mapping[str, Any],
        *,
        app_code: str | None = None,
        chat_id: str | None = None,
        created_by: str | None = None,
        created_at: str | None = None,
    ) -> None:
        thread_id = str(result.get("exception_id") or "").strip()
        if not thread_id:
            return
        existing = self._store.get_case(thread_id)
        now = self._utc_now()
        stage = _stage(result)
        terminal = stage in _TERMINAL_STAGES
        record = RecoveryCaseRecord(
            thread_id=thread_id,
            app_code=str(
                app_code
                or result.get("app_code")
                or result.get("tenant_id")
                or (existing.app_code if existing else _APP_CODE)
            ),
            chat_id=str(chat_id or result.get("chat_id") or (existing.chat_id if existing else "")),
            created_by=(
                existing.created_by
                if existing
                else str(created_by or result.get("submitted_by") or "system")
            ),
            old_sta_name=str(
                result.get("old_sta_name") or (existing.old_sta_name if existing else "")
            ),
            new_sta_name=str(
                result.get("new_sta_name") or (existing.new_sta_name if existing else "")
            ),
            repair_mode=str(
                result.get("repair_mode") or (existing.repair_mode if existing else "")
            ),
            stage=stage,
            terminal_reason=_optional_text(result.get("terminal_reason")) if terminal else None,
            terminal_by=(
                (_optional_text(result.get("terminal_by")) or "system")
                if terminal
                else None
            ),
            created_at=(
                existing.created_at
                if existing
                else str(created_at or result.get("created_at") or now)
            ),
            updated_at=now,
            terminal_at=(
                (_optional_text(result.get("terminal_at")) or now) if terminal else None
            ),
        )
        self._store.upsert_case(record)
        if terminal:
            self._store.clear_active_thread_by_thread_id(thread_id)

    def _handle_history_query(
        self,
        message: ConversationMessage,
        query: HistoryQuery,
    ) -> ConversationResponse:
        if query.clarification:
            return ConversationResponse(
                event_id=message.event_id,
                stage="history",
                text=query.clarification,
            )
        start = query.start_utc.isoformat() if query.start_utc else None
        end = query.end_utc.isoformat() if query.end_utc else None
        if query.kind is HistoryQueryKind.CASE:
            record = (
                self._store.get_case(query.thread_id)
                if query.thread_id
                else self._store.find_case_by_sta_name(query.sta_name or "")
            )
            response = self._case_history_response(message.event_id, record)
            result_count = 1 if record else 0
        else:
            statistics = self._store.case_statistics(start, end)
            cases = self._store.list_cases(start_utc=start, end_utc=end, limit=10)
            if query.kind is HistoryQueryKind.STATISTICS:
                response = ConversationResponse(
                    event_id=message.event_id,
                    stage="history",
                    text=(
                        f"STA 异常处理统计\n范围：{query.range_label}\n"
                        f"受理：{statistics.total}\n已完成：{statistics.completed}\n"
                        f"已取消：{statistics.cancelled}\n处理中：{statistics.in_progress}\n"
                        f"已结束：{statistics.terminal}"
                    ),
                    summary={
                        "range": query.range_label,
                        "total": statistics.total,
                        "completed": statistics.completed,
                        "cancelled": statistics.cancelled,
                        "in_progress": statistics.in_progress,
                        "terminal": statistics.terminal,
                    },
                    links=self._case_links(cases),
                )
            else:
                suffix = "\n仅展示最近 10 条。" if statistics.total > len(cases) else ""
                lines = [
                    f"{item.thread_id}｜{item.stage}｜{item.old_sta_name} → {item.new_sta_name}"
                    for item in cases
                ]
                response = ConversationResponse(
                    event_id=message.event_id,
                    stage="history",
                    text=(
                        f"STA 异常处理记录\n范围：{query.range_label}\n"
                        + ("\n".join(lines) if lines else "没有查询到案件。")
                        + suffix
                    ),
                    summary={
                        "range": query.range_label,
                        "total": statistics.total,
                        "cases": [_case_summary(item) for item in cases],
                    },
                    links=self._case_links(cases),
                )
            result_count = statistics.total
        self._store.save_query_audit(
            event_id=message.event_id,
            app_code=message.app_code,
            queried_by=message.sender_id,
            query_kind=query.kind.value,
            range_start=start,
            range_end=end,
            result_count=result_count,
        )
        return response

    def _case_history_response(
        self,
        event_id: str,
        record: RecoveryCaseRecord | None,
    ) -> ConversationResponse:
        if record is None:
            return ConversationResponse(
                event_id=event_id,
                stage="history",
                text="没有查询到对应的 STA 异常恢复案件。",
            )
        return ConversationResponse(
            event_id=event_id,
            thread_id=record.thread_id,
            stage="history",
            text=(
                f"案件：{record.thread_id}\n状态：{record.stage}\n"
                f"旧 STA：{record.old_sta_name}\n新 STA：{record.new_sta_name}"
            ),
            summary={"case": _case_summary(record)},
            links=self._case_links([record]),
        )

    def _case_links(self, records: list[RecoveryCaseRecord]) -> list[ResponseLink]:
        links: list[ResponseLink] = []
        for record in records:
            url = build_langfuse_session_url(
                viewer_base_url=self._langfuse_viewer_base_url,
                project_id=self._langfuse_project_id,
                thread_id=record.thread_id,
            )
            if url:
                links.append(ResponseLink(label=f"查看 {record.thread_id} 执行链路", url=url))
        return links

    def _utc_now(self) -> str:
        value = self._now_factory()
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC).isoformat()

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


def _stage(result: Mapping[str, Any]) -> str:
    return str(result.get("workflow_stage") or "intake")


def _optional_text(value: Any) -> str | None:
    normalized = str(value or "").strip()
    return normalized or None


def _case_summary(record: RecoveryCaseRecord) -> dict[str, Any]:
    return {
        "thread_id": record.thread_id,
        "old_sta_name": record.old_sta_name,
        "new_sta_name": record.new_sta_name,
        "repair_mode": record.repair_mode,
        "stage": record.stage,
        "created_at": record.created_at,
        "updated_at": record.updated_at,
        "terminal_at": record.terminal_at,
    }


def _encode_cursor(created_at: str, thread_id: str) -> str:
    raw = json.dumps([created_at, thread_id], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_cursor(cursor: str) -> tuple[str, str]:
    try:
        padding = "=" * (-len(cursor) % 4)
        values = json.loads(base64.urlsafe_b64decode(cursor + padding))
        if not isinstance(values, list) or len(values) != 2:
            raise ValueError
        created_at, thread_id = (str(value).strip() for value in values)
        if not created_at or not thread_id:
            raise ValueError
        return created_at, thread_id
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        raise ValueError("invalid case pagination cursor") from exc
