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
                """
            )

    @staticmethod
    def _key_values(key: ConversationKey) -> tuple[str, str, str, str]:
        return key.channel, key.app_code, key.chat_id, key.sender_id


def _optional_text(value: Any) -> str | None:
    normalized = str(value or "").strip()
    return normalized or None


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()
