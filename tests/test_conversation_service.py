from inspect import signature
from pathlib import Path

import pytest

from langgraph_sta_recovery.conversation.intake import IssueIntakeDraft
from langgraph_sta_recovery.conversation.models import (
    ConversationAction,
    ConversationMessage,
)
from langgraph_sta_recovery.conversation.service import (
    ConversationConflictError,
    ConversationNotFoundError,
    RecoveryConversationService,
)
from langgraph_sta_recovery.conversation.store import ConversationStore
from langgraph_sta_recovery.schemas import RepairMode, WarehouseOperationStatus


def manual_result(thread_id: str = "EX-1") -> dict:
    return {
        "exception_id": thread_id,
        "workflow_stage": "manual",
        "repair_mode": "full_sta_migration",
        "old_sta_name": "OLD-STA",
        "new_sta_name": "NEW-STA",
        "target_skus": [],
        "manual_reason_code": "warehouse_operation_status_confirmation_required",
        "pending_question": "仓库是否已经完成作业？",
        "__interrupt__": [
            {
                "kind": "manual_intervention",
                "reason_code": "warehouse_operation_status_confirmation_required",
                "question": "仓库是否已经完成作业？",
            }
        ],
    }


def approval_result(thread_id: str = "EX-1") -> dict:
    return {
        "exception_id": thread_id,
        "workflow_stage": "approval",
        "repair_mode": "full_sta_migration",
        "old_sta_name": "OLD-STA",
        "new_sta_name": "NEW-STA",
        "target_skus": [],
        "proposal_version": 1,
        "snapshot_hash": "hash-1",
        "plan_explanation": "整体迁移，不删除数据。",
        "repair_plan": {
            "delete_product_ids": [],
            "delete_detail_ids": [],
            "delete_empty_box_ids": [],
            "retained_product_ids": [101, 102],
            "reset_box_ids": [301],
        },
        "sql_preview": {"expanded_sql": "START TRANSACTION;\nUPDATE sta_wave ...;\nCOMMIT;"},
        "__interrupt__": [
            {
                "kind": "approval",
                "proposal_version": 1,
                "snapshot_hash": "hash-1",
            }
        ],
    }


def upload_wait_result(thread_id: str = "EX-1") -> dict:
    return {
        "exception_id": thread_id,
        "workflow_stage": "upload_wait",
        "upload_status": "pending",
        "upload_message_id": "upload-1",
        "__interrupt__": [
            {
                "kind": "upload_wait",
                "exception_id": thread_id,
                "next_check_at": "2026-08-11T10:00:00+00:00",
            }
        ],
    }


class FakeParser:
    def __init__(self, draft: IssueIntakeDraft) -> None:
        self.draft = draft
        self.calls = 0

    def parse(self, issue: str) -> IssueIntakeDraft:
        assert issue
        self.calls += 1
        return self.draft


class FakeGraphRuntime:
    def __init__(self) -> None:
        self.states: dict[str, dict] = {}
        self.starts: list[tuple[str, dict]] = []
        self.resumes: list[tuple[str, dict]] = []

    def start(self, thread_id: str, initial_state: dict) -> dict:
        self.starts.append((thread_id, initial_state))
        result = manual_result(thread_id)
        self.states[thread_id] = result
        return result

    def resume(self, thread_id: str, payload: dict) -> dict:
        self.resumes.append((thread_id, payload))
        result = approval_result(thread_id)
        self.states[thread_id] = result
        return result

    def inspect(self, thread_id: str) -> dict:
        return self.states[thread_id]

    def exists(self, thread_id: str) -> bool:
        return thread_id in self.states


@pytest.fixture
def complete_draft() -> IssueIntakeDraft:
    return IssueIntakeDraft(
        old_sta_name="OLD-STA",
        new_sta_name="NEW-STA",
        target_skus=(),
        reason="货件数量不一致，已经取消重新创建",
        repair_mode=RepairMode.FULL_STA_MIGRATION,
        warehouse_operation_status=WarehouseOperationStatus.UNKNOWN,
    )


def message(event_id: str, text: str) -> ConversationMessage:
    return ConversationMessage(
        event_id=event_id,
        app_code="sta-recovery",
        chat_id="chat-1",
        chat_type="p2p",
        message_id=f"msg-{event_id}",
        sender_id="user-1",
        text=text,
    )


def action(event_id: str, name: str = "approve") -> ConversationAction:
    return ConversationAction(
        event_id=event_id,
        action=name,
        operator="user-1",
        proposal_version=1,
        snapshot_hash="hash-1",
    )


@pytest.fixture
def components(tmp_path: Path, complete_draft: IssueIntakeDraft):
    store = ConversationStore(tmp_path / "conversation.sqlite")
    runtime = FakeGraphRuntime()
    parser = FakeParser(complete_draft)
    service = RecoveryConversationService(
        store=store,
        parser=parser,
        runtime=runtime,
        allow_database_writes=False,
        thread_id_factory=lambda: "EX-1",
    )
    try:
        yield service, runtime, parser
    finally:
        store.close()


def test_new_message_starts_graph_and_returns_warehouse_question(components) -> None:
    service, runtime, _ = components

    response = service.handle_message(message("evt-1", "异常描述"))

    assert response.thread_id == "EX-1"
    assert response.interrupt_kind == "manual_intervention"
    assert response.text == "仓库是否已经完成作业？"
    assert [item.id for item in response.actions] == [
        "warehouse_completed",
        "warehouse_not_started",
        "terminate",
    ]
    assert runtime.starts[0][1]["warehouse_operation_status"] == "unknown"


def test_follow_up_sta_fills_missing_new_sta_without_overwriting_saved_intake(
    tmp_path: Path,
) -> None:
    store = ConversationStore(tmp_path / "conversation.sqlite")
    runtime = FakeGraphRuntime()
    parser = FakeParser(
        IssueIntakeDraft(
            old_sta_name="RP260806001-IriUS-0806海运慢-645",
            reason="生成的5个货件数量不一致，需要取消重新创建",
            repair_mode=RepairMode.FULL_STA_MIGRATION,
        )
    )
    service = RecoveryConversationService(
        store=store,
        parser=parser,
        runtime=runtime,
        allow_database_writes=False,
        thread_id_factory=lambda: "EX-1",
    )
    first_message = message("evt-1", "旧 STA 货件数量不一致").model_copy(
        update={"chat_type": "group"}
    )
    second_message = message("evt-2", "RP260806001-IriUS-0811海运慢-645").model_copy(
        update={"chat_type": "group"}
    )

    try:
        first_response = service.handle_message(first_message)
        parser.draft = IssueIntakeDraft(
            old_sta_name="RP260806001-IriUS-0811海运慢-645",
            reason="RP260806001-IriUS-0811海运慢-645",
        )
        second_response = service.handle_message(second_message)
    finally:
        store.close()

    assert first_response.text == "请提供重新创建的新 STA 名称。"
    assert second_response.interrupt_kind == "manual_intervention"
    assert len(runtime.starts) == 1
    initial_state = runtime.starts[0][1]
    assert initial_state["old_sta_name"] == "RP260806001-IriUS-0806海运慢-645"
    assert initial_state["new_sta_name"] == "RP260806001-IriUS-0811海运慢-645"
    assert initial_state["reason"] == "生成的5个货件数量不一致，需要取消重新创建"


def test_completed_resumes_only_existing_warehouse_interrupt(components) -> None:
    service, runtime, _ = components
    service.handle_message(message("evt-1", "异常描述"))

    response = service.handle_message(message("evt-2", "已完成"))

    assert response.interrupt_kind == "approval"
    assert runtime.resumes == [
        (
            "EX-1",
            {
                "action": "retry_after_correction",
                "warehouse_operation_status": "completed",
                "operator": "user-1",
            },
        )
    ]


def test_ambiguous_answer_repeats_question_without_resuming(components) -> None:
    service, runtime, _ = components
    service.handle_message(message("evt-1", "异常描述"))

    response = service.handle_message(message("evt-2", "应该好了"))

    assert response.interrupt_kind == "manual_intervention"
    assert "明确确认" in response.text
    assert runtime.resumes == []


def test_duplicate_event_returns_saved_response_without_second_graph_call(components) -> None:
    service, runtime, parser = components
    inbound = message("evt-1", "异常描述")

    first = service.handle_message(inbound)
    second = service.handle_message(inbound)

    assert second == first
    assert len(runtime.starts) == 1
    assert parser.calls == 1


def test_missing_thread_action_does_not_create_checkpoint(components) -> None:
    service, runtime, _ = components

    with pytest.raises(ConversationNotFoundError):
        service.handle_action("EX-MISSING", action("evt-action"))

    assert runtime.starts == []


def test_approve_is_blocked_when_writes_disabled(components) -> None:
    service, runtime, _ = components
    runtime.states["EX-1"] = approval_result()

    response = service.handle_action("EX-1", action("evt-action"))

    assert response.blocked is True
    assert "未执行" in response.text
    assert runtime.resumes == []


def test_service_requires_an_explicit_live_write_thread_allowlist() -> None:
    parameters = signature(RecoveryConversationService).parameters

    assert "live_write_allowed_threads" in parameters


def build_writable_service(
    tmp_path: Path,
    complete_draft: IssueIntakeDraft,
    *,
    allowed_threads: frozenset[str],
):
    store = ConversationStore(tmp_path / "writable-conversation.sqlite")
    runtime = FakeGraphRuntime()
    service = RecoveryConversationService(
        store=store,
        parser=FakeParser(complete_draft),
        runtime=runtime,
        allow_database_writes=True,
        live_write_allowed_threads=allowed_threads,
        thread_id_factory=lambda: "EX-1",
    )
    return service, runtime, store


def test_approve_is_blocked_when_thread_is_not_allowlisted(
    tmp_path: Path,
    complete_draft: IssueIntakeDraft,
) -> None:
    service, runtime, store = build_writable_service(
        tmp_path,
        complete_draft,
        allowed_threads=frozenset({"EX-OTHER"}),
    )
    runtime.states["EX-1"] = approval_result()

    try:
        response = service.handle_action("EX-1", action("evt-action"))
    finally:
        store.close()

    assert response.blocked is True
    assert "未获得真实数据库写入授权" in response.text
    assert runtime.resumes == []


def test_approve_resumes_only_allowlisted_thread(
    tmp_path: Path,
    complete_draft: IssueIntakeDraft,
) -> None:
    service, runtime, store = build_writable_service(
        tmp_path,
        complete_draft,
        allowed_threads=frozenset({"EX-1"}),
    )
    runtime.states["EX-1"] = approval_result()

    try:
        service.handle_action("EX-1", action("evt-action"))
    finally:
        store.close()

    assert runtime.resumes == [
        (
            "EX-1",
            {"action": "approve", "comment": "", "approved_by": "user-1"},
        )
    ]


def test_action_rejects_mismatched_snapshot_binding(components) -> None:
    service, runtime, _ = components
    runtime.states["EX-1"] = approval_result()
    invalid = action("evt-action", "reject").model_copy(update={"snapshot_hash": "wrong"})

    with pytest.raises(ConversationConflictError, match="snapshot"):
        service.handle_action("EX-1", invalid)

    assert runtime.resumes == []


def test_check_resumes_upload_wait(components) -> None:
    service, runtime, _ = components
    runtime.states["EX-1"] = upload_wait_result()

    service.handle_action("EX-1", action("evt-check", "check"))

    assert runtime.resumes == [("EX-1", {"action": "check"})]


@pytest.mark.parametrize("terminal_stage", ["completed", "cancelled"])
def test_check_terminal_case_is_repeatable_without_resuming_graph(
    components,
    terminal_stage: str,
) -> None:
    service, runtime, _ = components
    runtime.states["EX-1"] = {
        "exception_id": "EX-1",
        "workflow_stage": terminal_stage,
    }

    first = service.handle_action("EX-1", action("evt-check-1", "check"))
    second = service.handle_action("EX-1", action("evt-check-2", "check"))

    assert first.stage == terminal_stage
    assert second.stage == terminal_stage
    assert first.interrupt_kind is None
    assert second.interrupt_kind is None
    assert first.actions == []
    assert second.actions == []
    assert runtime.resumes == []


def test_check_rejects_approval_interrupt(components) -> None:
    service, runtime, _ = components
    runtime.states["EX-1"] = approval_result()

    with pytest.raises(ConversationConflictError, match="check"):
        service.handle_action("EX-1", action("evt-check", "check"))

    assert runtime.resumes == []
