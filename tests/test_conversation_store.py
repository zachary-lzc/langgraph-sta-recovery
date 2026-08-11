from pathlib import Path

from langgraph_sta_recovery.conversation.store import ConversationKey, ConversationStore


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
