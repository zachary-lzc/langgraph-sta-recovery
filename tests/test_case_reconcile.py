from langgraph_sta_recovery.conversation.reconcile import reconcile_case_index
from langgraph_sta_recovery.conversation.store import ConversationStore
from langgraph_sta_recovery.graph import build_graph
from langgraph_sta_recovery.runtime import open_sqlite_checkpointer


def test_reconcile_dry_run_does_not_write_and_apply_is_idempotent(
    tmp_path,
    fakes,
    valid_input,
) -> None:
    checkpoint_path = tmp_path / "checkpoints.sqlite"
    conversation_path = tmp_path / "conversations.sqlite"
    config = {"configurable": {"thread_id": valid_input["exception_id"]}}
    with open_sqlite_checkpointer(checkpoint_path) as checkpointer:
        graph = build_graph(services=fakes.services, checkpointer=checkpointer)
        graph.invoke(valid_input, config=config)
        with ConversationStore(conversation_path) as store:
            dry_run = reconcile_case_index(checkpointer, store, apply=False)
            assert dry_run.created == 1
            assert store.get_case("EX-1") is None

            first = reconcile_case_index(checkpointer, store, apply=True)
            second = reconcile_case_index(checkpointer, store, apply=True)

            assert first.created == 1
            assert second.unchanged == 1
            assert store.get_case("EX-1") is not None


def test_reconcile_keeps_only_latest_checkpoint_per_thread(
    tmp_path,
    fakes,
    valid_input,
) -> None:
    checkpoint_path = tmp_path / "checkpoints.sqlite"
    with open_sqlite_checkpointer(checkpoint_path) as checkpointer:
        graph = build_graph(services=fakes.services, checkpointer=checkpointer)
        graph.invoke(valid_input, config={"configurable": {"thread_id": "EX-1"}})
        with ConversationStore(tmp_path / "conversations.sqlite") as store:
            report = reconcile_case_index(checkpointer, store, apply=True)

            assert report.scanned_threads == 1
            assert report.failed == 0
