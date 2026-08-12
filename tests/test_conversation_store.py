from pathlib import Path

from langgraph_sta_recovery.conversation.store import (
    ConversationKey,
    ConversationStore,
    RecoveryCaseRecord,
)


def case_record(
    thread_id: str,
    *,
    stage: str,
    created_at: str = "2026-08-12T01:00:00+00:00",
    updated_at: str = "2026-08-12T02:00:00+00:00",
    terminal_at: str | None = None,
) -> RecoveryCaseRecord:
    return RecoveryCaseRecord(
        thread_id=thread_id,
        app_code="sta-recovery",
        chat_id="chat-1",
        created_by="user-1",
        old_sta_name=f"OLD-{thread_id}",
        new_sta_name=f"NEW-{thread_id}",
        repair_mode="full_sta_migration",
        stage=stage,
        terminal_reason="done" if terminal_at else None,
        terminal_by="system" if terminal_at else None,
        created_at=created_at,
        updated_at=updated_at,
        terminal_at=terminal_at,
    )


def test_session_and_response_survive_reopen(tmp_path: Path) -> None:
    path = tmp_path / "conversation.sqlite"
    key = ConversationKey("feishu", "sta-recovery", "chat-1", "user-1")

    with ConversationStore(path) as store:
        store.save_draft(key, {"old_sta_name": "OLD"})
        store.activate_thread(key, "EX-1")
        store.save_event_response("sta-recovery", "evt-1", {"stage": "manual"})

    with ConversationStore(path) as store:
        session = store.get_session(key)
        assert session is not None
        assert session.active_thread_id == "EX-1"
        assert session.intake_draft == {"old_sta_name": "OLD"}
        assert store.get_event_response("sta-recovery", "evt-1") == {"stage": "manual"}


def test_clear_thread_keeps_event_history(tmp_path: Path) -> None:
    path = tmp_path / "conversation.sqlite"
    key = ConversationKey("feishu", "sta-recovery", "chat-1", "user-1")

    with ConversationStore(path) as store:
        store.activate_thread(key, "EX-1")
        store.save_event_response("sta-recovery", "evt-1", {"stage": "manual"})
        store.clear_active_thread(key)

        session = store.get_session(key)
        assert session is not None
        assert session.active_thread_id is None
        assert store.get_event_response("sta-recovery", "evt-1") == {"stage": "manual"}


def test_event_response_is_first_write_wins(tmp_path: Path) -> None:
    with ConversationStore(tmp_path / "conversation.sqlite") as store:
        store.save_event_response("sta-recovery", "evt-1", {"stage": "first"})
        store.save_event_response("sta-recovery", "evt-1", {"stage": "second"})

        assert store.get_event_response("sta-recovery", "evt-1") == {"stage": "first"}


def test_case_projection_statistics_and_thread_unbind(tmp_path: Path) -> None:
    path = tmp_path / "conversation.sqlite"
    first = ConversationKey("feishu", "sta-recovery", "chat-1", "user-1")
    second = ConversationKey("feishu", "sta-recovery", "chat-2", "user-2")

    with ConversationStore(path) as store:
        store.upsert_case(
            case_record(
                "EX-1",
                stage="completed",
                terminal_at="2026-08-12T02:00:00+00:00",
            )
        )
        store.upsert_case(case_record("EX-2", stage="approval"))
        store.activate_thread(first, "EX-1")
        store.activate_thread(second, "EX-1")

        statistics = store.case_statistics(
            "2026-08-12T00:00:00+00:00",
            "2026-08-13T00:00:00+00:00",
        )
        cleared = store.clear_active_thread_by_thread_id("EX-1")

        assert statistics.total == 2
        assert statistics.completed == 1
        assert statistics.cancelled == 0
        assert statistics.in_progress == 1
        assert statistics.terminal == 1
        assert cleared == 2
        assert store.get_session(first).active_thread_id is None
        assert store.get_session(second).active_thread_id is None


def test_case_upsert_preserves_creation_time_and_updates_projection(tmp_path: Path) -> None:
    with ConversationStore(tmp_path / "conversation.sqlite") as store:
        store.upsert_case(case_record("EX-1", stage="approval"))
        store.upsert_case(
            case_record(
                "EX-1",
                stage="completed",
                created_at="2099-01-01T00:00:00+00:00",
                updated_at="2026-08-12T03:00:00+00:00",
                terminal_at="2026-08-12T03:00:00+00:00",
            )
        )

        stored = store.get_case("EX-1")

        assert stored is not None
        assert stored.created_at == "2026-08-12T01:00:00+00:00"
        assert stored.stage == "completed"
        assert stored.terminal_at == "2026-08-12T03:00:00+00:00"


def test_case_list_uses_stable_descending_cursor_pagination(tmp_path: Path) -> None:
    with ConversationStore(tmp_path / "conversation.sqlite") as store:
        store.upsert_case(
            case_record("EX-1", stage="completed", created_at="2026-08-12T01:00:00+00:00")
        )
        store.upsert_case(
            case_record("EX-2", stage="cancelled", created_at="2026-08-12T02:00:00+00:00")
        )
        store.upsert_case(
            case_record("EX-3", stage="manual", created_at="2026-08-12T02:00:00+00:00")
        )

        first_page = store.list_cases(
            start_utc="2026-08-12T00:00:00+00:00",
            end_utc="2026-08-13T00:00:00+00:00",
            limit=2,
        )
        second_page = store.list_cases(
            start_utc="2026-08-12T00:00:00+00:00",
            end_utc="2026-08-13T00:00:00+00:00",
            limit=2,
            cursor=(first_page[-1].created_at, first_page[-1].thread_id),
        )

        assert [item.thread_id for item in first_page] == ["EX-3", "EX-2"]
        assert [item.thread_id for item in second_page] == ["EX-1"]


def test_query_audit_is_idempotent_per_app_event(tmp_path: Path) -> None:
    with ConversationStore(tmp_path / "conversation.sqlite") as store:
        first = store.save_query_audit(
            event_id="evt-1",
            app_code="sta-recovery",
            queried_by="user-1",
            query_kind="statistics",
            range_start="2026-08-01T00:00:00+00:00",
            range_end="2026-09-01T00:00:00+00:00",
            result_count=5,
        )
        second = store.save_query_audit(
            event_id="evt-1",
            app_code="sta-recovery",
            queried_by="user-2",
            query_kind="list",
            range_start=None,
            range_end=None,
            result_count=99,
        )

        assert first is True
        assert second is False
        assert store.query_audit_count() == 1
