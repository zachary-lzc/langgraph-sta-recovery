"""SQLite persistence for channel sessions and idempotent responses."""

import json
import sqlite3
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any, Self


@dataclass(frozen=True)
class ConversationKey:
    """Stable identity for one user's conversation inside a channel."""

    channel: str
    app_code: str
    chat_id: str
    sender_id: str


@dataclass(frozen=True)
class ConversationSession:
    """Small channel index; complete workflow state remains in LangGraph."""

    key: ConversationKey
    active_thread_id: str | None = None
    intake_draft: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class RecoveryCaseRecord:
    """Safe query projection for one durable LangGraph case."""

    thread_id: str
    app_code: str
    chat_id: str
    created_by: str
    old_sta_name: str
    new_sta_name: str
    repair_mode: str
    stage: str
    terminal_reason: str | None
    terminal_by: str | None
    created_at: str
    updated_at: str
    terminal_at: str | None


@dataclass(frozen=True)
class CaseStatistics:
    """Whole-system case counts for one creation-time range."""

    total: int
    completed: int
    cancelled: int
    in_progress: int

    @property
    def terminal(self) -> int:
        return self.completed + self.cancelled


class ConversationStore:
    """Persist conversation routing without duplicating complete Graph State."""

    def __init__(self, path: Path) -> None:
        resolved_path = path.expanduser().resolve()
        resolved_path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(resolved_path, check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        self._initialize()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def get_session(self, key: ConversationKey) -> ConversationSession | None:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT active_thread_id, intake_draft_json
                FROM conversation_session
                WHERE channel = ? AND app_code = ? AND chat_id = ? AND sender_id = ?
                """,
                self._key_values(key),
            ).fetchone()
        if row is None:
            return None
        return ConversationSession(
            key=key,
            active_thread_id=_optional_text(row["active_thread_id"]),
            intake_draft=json.loads(row["intake_draft_json"] or "{}"),
        )

    def save_draft(self, key: ConversationKey, draft: dict[str, Any]) -> None:
        payload = json.dumps(draft, ensure_ascii=False, sort_keys=True)
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO conversation_session (
                    channel, app_code, chat_id, sender_id,
                    active_thread_id, intake_draft_json, updated_at
                ) VALUES (?, ?, ?, ?, NULL, ?, ?)
                ON CONFLICT(channel, app_code, chat_id, sender_id) DO UPDATE SET
                    intake_draft_json = excluded.intake_draft_json,
                    updated_at = excluded.updated_at
                """,
                (*self._key_values(key), payload, _utc_now()),
            )

    def activate_thread(self, key: ConversationKey, thread_id: str) -> None:
        normalized = thread_id.strip()
        if not normalized:
            raise ValueError("thread_id must not be blank")
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO conversation_session (
                    channel, app_code, chat_id, sender_id,
                    active_thread_id, intake_draft_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, '{}', ?)
                ON CONFLICT(channel, app_code, chat_id, sender_id) DO UPDATE SET
                    active_thread_id = excluded.active_thread_id,
                    updated_at = excluded.updated_at
                """,
                (*self._key_values(key), normalized, _utc_now()),
            )

    def clear_active_thread(self, key: ConversationKey) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                UPDATE conversation_session
                SET active_thread_id = NULL, intake_draft_json = '{}', updated_at = ?
                WHERE channel = ? AND app_code = ? AND chat_id = ? AND sender_id = ?
                """,
                (_utc_now(), *self._key_values(key)),
            )

    def clear_active_thread_by_thread_id(self, thread_id: str) -> int:
        """Detach every channel session from one terminal or missing Graph thread."""

        normalized = thread_id.strip()
        if not normalized:
            raise ValueError("thread_id must not be blank")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE conversation_session
                SET active_thread_id = NULL, intake_draft_json = '{}', updated_at = ?
                WHERE active_thread_id = ?
                """,
                (_utc_now(), normalized),
            )
        return cursor.rowcount

    def upsert_case(self, record: RecoveryCaseRecord) -> None:
        """Insert or refresh a query projection while preserving its creation time."""

        values = (
            record.thread_id,
            record.app_code,
            record.chat_id,
            record.created_by,
            record.old_sta_name,
            record.new_sta_name,
            record.repair_mode,
            record.stage,
            record.terminal_reason,
            record.terminal_by,
            record.created_at,
            record.updated_at,
            record.terminal_at,
        )
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO recovery_case (
                    thread_id, app_code, chat_id, created_by,
                    old_sta_name, new_sta_name, repair_mode, stage,
                    terminal_reason, terminal_by, created_at, updated_at, terminal_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(thread_id) DO UPDATE SET
                    app_code = excluded.app_code,
                    chat_id = excluded.chat_id,
                    created_by = excluded.created_by,
                    old_sta_name = excluded.old_sta_name,
                    new_sta_name = excluded.new_sta_name,
                    repair_mode = excluded.repair_mode,
                    stage = excluded.stage,
                    terminal_reason = excluded.terminal_reason,
                    terminal_by = excluded.terminal_by,
                    updated_at = excluded.updated_at,
                    terminal_at = excluded.terminal_at
                """,
                values,
            )

    def get_case(self, thread_id: str) -> RecoveryCaseRecord | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM recovery_case WHERE thread_id = ?",
                (thread_id,),
            ).fetchone()
        return None if row is None else self._case_from_row(row)

    def find_case_by_sta_name(self, sta_name: str) -> RecoveryCaseRecord | None:
        """Return the newest case that references an exact old or new STA name."""

        normalized = sta_name.strip()
        if not normalized:
            return None
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM recovery_case
                WHERE old_sta_name = ? OR new_sta_name = ?
                ORDER BY created_at DESC, thread_id DESC
                LIMIT 1
                """,
                (normalized, normalized),
            ).fetchone()
        return None if row is None else self._case_from_row(row)

    def case_statistics(self, start_utc: str | None, end_utc: str | None) -> CaseStatistics:
        where, parameters = self._range_filter(start_utc, end_utc)
        with self._lock:
            row = self._connection.execute(
                f"""
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN stage = 'completed' THEN 1 ELSE 0 END) AS completed,
                    SUM(CASE WHEN stage = 'cancelled' THEN 1 ELSE 0 END) AS cancelled
                FROM recovery_case
                {where}
                """,
                parameters,
            ).fetchone()
        total = int(row["total"] or 0)
        completed = int(row["completed"] or 0)
        cancelled = int(row["cancelled"] or 0)
        return CaseStatistics(
            total=total,
            completed=completed,
            cancelled=cancelled,
            in_progress=total - completed - cancelled,
        )

    def list_cases(
        self,
        *,
        start_utc: str | None,
        end_utc: str | None,
        limit: int = 20,
        cursor: tuple[str, str] | None = None,
        stage: str | None = None,
    ) -> list[RecoveryCaseRecord]:
        if not 1 <= limit <= 100:
            raise ValueError("limit must be between 1 and 100")
        conditions: list[str] = []
        parameters: list[Any] = []
        if start_utc is not None:
            conditions.append("created_at >= ?")
            parameters.append(start_utc)
        if end_utc is not None:
            conditions.append("created_at < ?")
            parameters.append(end_utc)
        if stage is not None:
            conditions.append("stage = ?")
            parameters.append(stage)
        if cursor is not None:
            conditions.append("(created_at < ? OR (created_at = ? AND thread_id < ?))")
            parameters.extend((cursor[0], cursor[0], cursor[1]))
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        parameters.append(limit)
        with self._lock:
            rows = self._connection.execute(
                f"""
                SELECT * FROM recovery_case
                {where}
                ORDER BY created_at DESC, thread_id DESC
                LIMIT ?
                """,
                parameters,
            ).fetchall()
        return [self._case_from_row(row) for row in rows]

    def save_query_audit(
        self,
        *,
        event_id: str,
        app_code: str,
        queried_by: str,
        query_kind: str,
        range_start: str | None,
        range_end: str | None,
        result_count: int,
    ) -> bool:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT OR IGNORE INTO recovery_case_query_audit (
                    event_id, app_code, queried_by, query_kind,
                    range_start, range_end, result_count, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    app_code,
                    queried_by,
                    query_kind,
                    range_start,
                    range_end,
                    result_count,
                    _utc_now(),
                ),
            )
        return cursor.rowcount == 1

    def query_audit_count(self) -> int:
        with self._lock:
            row = self._connection.execute(
                "SELECT COUNT(*) AS count FROM recovery_case_query_audit"
            ).fetchone()
        return int(row["count"])

    def get_event_response(self, app_code: str, event_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT response_json
                FROM conversation_event_response
                WHERE app_code = ? AND event_id = ?
                """,
                (app_code, event_id),
            ).fetchone()
        return None if row is None else json.loads(row["response_json"])

    def save_event_response(
        self,
        app_code: str,
        event_id: str,
        response: dict[str, Any],
    ) -> bool:
        payload = json.dumps(response, ensure_ascii=False, sort_keys=True)
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT OR IGNORE INTO conversation_event_response (
                    app_code, event_id, response_json, created_at
                ) VALUES (?, ?, ?, ?)
                """,
                (app_code, event_id, payload, _utc_now()),
            )
        return cursor.rowcount == 1

    def _initialize(self) -> None:
        with self._lock, self._connection:
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS conversation_session (
                    channel TEXT NOT NULL,
                    app_code TEXT NOT NULL,
                    chat_id TEXT NOT NULL,
                    sender_id TEXT NOT NULL,
                    active_thread_id TEXT,
                    intake_draft_json TEXT NOT NULL DEFAULT '{}',
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY(channel, app_code, chat_id, sender_id)
                );

                CREATE TABLE IF NOT EXISTS conversation_event_response (
                    app_code TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    response_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY(app_code, event_id)
                );

                CREATE TABLE IF NOT EXISTS recovery_case (
                    thread_id TEXT PRIMARY KEY,
                    app_code TEXT NOT NULL,
                    chat_id TEXT NOT NULL,
                    created_by TEXT NOT NULL,
                    old_sta_name TEXT NOT NULL,
                    new_sta_name TEXT NOT NULL,
                    repair_mode TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    terminal_reason TEXT,
                    terminal_by TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    terminal_at TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_recovery_case_created_at
                    ON recovery_case(created_at DESC);
                CREATE INDEX IF NOT EXISTS idx_recovery_case_stage_created_at
                    ON recovery_case(stage, created_at DESC);
                CREATE INDEX IF NOT EXISTS idx_recovery_case_old_sta
                    ON recovery_case(old_sta_name);
                CREATE INDEX IF NOT EXISTS idx_recovery_case_new_sta
                    ON recovery_case(new_sta_name);

                CREATE TABLE IF NOT EXISTS recovery_case_query_audit (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL,
                    app_code TEXT NOT NULL,
                    queried_by TEXT NOT NULL,
                    query_kind TEXT NOT NULL,
                    range_start TEXT,
                    range_end TEXT,
                    result_count INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(app_code, event_id)
                );
                """
            )

    @staticmethod
    def _case_from_row(row: sqlite3.Row) -> RecoveryCaseRecord:
        return RecoveryCaseRecord(
            thread_id=row["thread_id"],
            app_code=row["app_code"],
            chat_id=row["chat_id"],
            created_by=row["created_by"],
            old_sta_name=row["old_sta_name"],
            new_sta_name=row["new_sta_name"],
            repair_mode=row["repair_mode"],
            stage=row["stage"],
            terminal_reason=_optional_text(row["terminal_reason"]),
            terminal_by=_optional_text(row["terminal_by"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            terminal_at=_optional_text(row["terminal_at"]),
        )

    @staticmethod
    def _range_filter(
        start_utc: str | None,
        end_utc: str | None,
    ) -> tuple[str, list[str]]:
        conditions: list[str] = []
        parameters: list[str] = []
        if start_utc is not None:
            conditions.append("created_at >= ?")
            parameters.append(start_utc)
        if end_utc is not None:
            conditions.append("created_at < ?")
            parameters.append(end_utc)
        return (f"WHERE {' AND '.join(conditions)}" if conditions else "", parameters)

    @staticmethod
    def _key_values(key: ConversationKey) -> tuple[str, str, str, str]:
        return key.channel, key.app_code, key.chat_id, key.sender_id


def _optional_text(value: Any) -> str | None:
    normalized = str(value or "").strip()
    return normalized or None


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()
