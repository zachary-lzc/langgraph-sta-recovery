"""Repair the query-only case index from durable LangGraph checkpoints."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from langgraph_sta_recovery.conversation.store import ConversationStore, RecoveryCaseRecord

_TERMINAL_STAGES = {"completed", "cancelled"}


@dataclass(frozen=True)
class ReconcileReport:
    """Counts from a safe dry-run or applied index reconciliation."""

    mode: str
    scanned_threads: int = 0
    created: int = 0
    updated: int = 0
    unchanged: int = 0
    skipped: int = 0
    failed: int = 0


def reconcile_case_index(checkpointer, store: ConversationStore, *, apply: bool) -> ReconcileReport:
    """Project only the latest checkpoint for each thread into the query index."""

    latest = _latest_checkpoints(checkpointer)
    counts = {
        "created": 0,
        "updated": 0,
        "unchanged": 0,
        "skipped": 0,
        "failed": 0,
    }
    for thread_id, checkpoint in latest.items():
        try:
            record = _record_from_checkpoint(thread_id, checkpoint)
            if record is None:
                counts["skipped"] += 1
                continue
            existing = store.get_case(thread_id)
            if existing == record:
                counts["unchanged"] += 1
                continue
            counts["created" if existing is None else "updated"] += 1
            if apply:
                store.upsert_case(record)
                if record.stage in _TERMINAL_STAGES:
                    store.clear_active_thread_by_thread_id(thread_id)
        except (KeyError, TypeError, ValueError):
            counts["failed"] += 1
    return ReconcileReport(
        mode="apply" if apply else "dry-run",
        scanned_threads=len(latest),
        **counts,
    )


def _latest_checkpoints(checkpointer) -> dict[str, Mapping[str, Any]]:
    latest: dict[str, Mapping[str, Any]] = {}
    for item in checkpointer.list(None):
        configurable = item.config.get("configurable") or {}
        thread_id = str(configurable.get("thread_id") or "").strip()
        if not thread_id:
            continue
        checkpoint = item.checkpoint
        current = latest.get(thread_id)
        if current is None or str(checkpoint.get("ts") or "") > str(current.get("ts") or ""):
            latest[thread_id] = checkpoint
    return latest


def _record_from_checkpoint(
    thread_id: str,
    checkpoint: Mapping[str, Any],
) -> RecoveryCaseRecord | None:
    state = checkpoint.get("channel_values") or {}
    if not isinstance(state, Mapping):
        return None
    exception_id = str(state.get("exception_id") or thread_id).strip()
    old_sta_name = str(state.get("old_sta_name") or "").strip()
    new_sta_name = str(state.get("new_sta_name") or "").strip()
    if exception_id != thread_id or not old_sta_name or not new_sta_name:
        return None
    checkpoint_time = str(checkpoint.get("ts") or "").strip()
    if not checkpoint_time:
        return None
    stage = str(state.get("workflow_stage") or "intake")
    terminal = stage in _TERMINAL_STAGES
    return RecoveryCaseRecord(
        thread_id=exception_id,
        app_code=str(state.get("app_code") or state.get("tenant_id") or "sta-recovery"),
        chat_id=str(state.get("chat_id") or "reconciled"),
        created_by=str(state.get("submitted_by") or "system"),
        old_sta_name=old_sta_name,
        new_sta_name=new_sta_name,
        repair_mode=str(state.get("repair_mode") or ""),
        stage=stage,
        terminal_reason=_optional_text(state.get("terminal_reason")) if terminal else None,
        terminal_by=(
            (_optional_text(state.get("terminal_by")) or "system") if terminal else None
        ),
        created_at=str(state.get("created_at") or checkpoint_time),
        updated_at=checkpoint_time,
        terminal_at=(
            (_optional_text(state.get("terminal_at")) or checkpoint_time) if terminal else None
        ),
    )


def _optional_text(value: Any) -> str | None:
    normalized = str(value or "").strip()
    return normalized or None
