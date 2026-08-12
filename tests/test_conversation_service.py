from datetime import UTC, datetime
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
from langgraph_sta_recovery.conversation.store import (
    ConversationKey,
    ConversationStore,
    RecoveryCaseRecord,
)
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


@pytest.mark.parametrize("terminal_stage", ["completed", "cancelled"])
def test_card_action_terminal_result_unbinds_every_session(
    tmp_path: Path,
    complete_draft: IssueIntakeDraft,
    terminal_stage: str,
) -> None:
    store = ConversationStore(tmp_path / "conversation.sqlite")
    runtime = FakeGraphRuntime()
    runtime.states["EX-1"] = approval_result()
    first = ConversationKey("feishu", "sta-recovery", "chat-1", "user-1")
    second = ConversationKey("feishu", "sta-recovery", "chat-2", "user-2")
    store.activate_thread(first, "EX-1")
    store.activate_thread(second, "EX-1")

    def resume(thread_id: str, payload: dict) -> dict:
        result = {
            **approval_result(thread_id),
            "workflow_stage": terminal_stage,
            "terminal_reason": f"case_{terminal_stage}",
            "terminal_at": "2026-08-12T03:00:00+00:00",
            "terminal_by": "user-1",
            "__interrupt__": [],
        }
        runtime.states[thread_id] = result
        return result

    runtime.resume = resume  # type: ignore[method-assign]
    service = RecoveryConversationService(
        store=store,
        parser=FakeParser(complete_draft),
        runtime=runtime,
        allow_database_writes=True,
        live_write_allowed_threads=frozenset({"EX-1"}),
    )
    requested_action = "approve" if terminal_stage == "completed" else "reject"

    try:
        response = service.handle_action("EX-1", action("evt-terminal", requested_action))
        stored = store.get_case("EX-1")
        assert response.stage == terminal_stage
        assert "案件已关闭" in response.text
        assert store.get_session(first).active_thread_id is None
        assert store.get_session(second).active_thread_id is None
        assert stored is not None
        assert stored.stage == terminal_stage
    finally:
        store.close()


@pytest.mark.parametrize("stale_stage", ["completed", "cancelled", "missing"])
def test_new_message_self_heals_stale_binding_and_starts_new_case(
    tmp_path: Path,
    complete_draft: IssueIntakeDraft,
    stale_stage: str,
) -> None:
    store = ConversationStore(tmp_path / "conversation.sqlite")
    runtime = FakeGraphRuntime()
    if stale_stage != "missing":
        runtime.states["EX-OLD"] = {
            "exception_id": "EX-OLD",
            "workflow_stage": stale_stage,
            "old_sta_name": "OLD-OLD",
            "new_sta_name": "NEW-OLD",
            "repair_mode": "full_sta_migration",
            "terminal_reason": "old_case_closed",
        }
    key = ConversationKey("feishu", "sta-recovery", "chat-1", "user-1")
    store.activate_thread(key, "EX-OLD")
    service = RecoveryConversationService(
        store=store,
        parser=FakeParser(complete_draft),
        runtime=runtime,
        allow_database_writes=False,
        thread_id_factory=lambda: "EX-NEW",
    )

    try:
        response = service.handle_message(message("evt-new", "新的 STA 异常"))
        assert response.thread_id == "EX-NEW"
        assert [item[0] for item in runtime.starts] == ["EX-NEW"]
        assert store.get_session(key).active_thread_id == "EX-NEW"
    finally:
        store.close()


def test_start_projects_case_and_history_query_does_not_resume_active_graph(
    tmp_path: Path,
    complete_draft: IssueIntakeDraft,
) -> None:
    store = ConversationStore(tmp_path / "conversation.sqlite")
    runtime = FakeGraphRuntime()
    parser = FakeParser(complete_draft)
    service = RecoveryConversationService(
        store=store,
        parser=parser,
        runtime=runtime,
        allow_database_writes=False,
        thread_id_factory=lambda: "EX-1",
        now_factory=lambda: datetime(2026, 8, 12, 10, tzinfo=UTC),
        langfuse_viewer_base_url="http://127.0.0.1:3000",
        langfuse_project_id="sta-recovery-local-project",
    )

    try:
        service.handle_message(message("evt-start", "异常描述"))
        response = service.handle_message(message("evt-history", "今天处理了多少条"))
        record = store.get_case("EX-1")

        assert record is not None
        assert record.stage == "manual"
        assert response.stage == "history"
        assert response.summary == {
            "range": "今天",
            "total": 1,
            "completed": 0,
            "cancelled": 0,
            "in_progress": 1,
            "terminal": 0,
        }
        assert [link.label for link in response.links] == ["查看 EX-1 执行链路"]
        assert len(runtime.starts) == 1
        assert runtime.resumes == []
        assert parser.calls == 1
    finally:
        store.close()


def test_history_list_and_single_sta_case_cover_whole_system(
    tmp_path: Path,
    complete_draft: IssueIntakeDraft,
) -> None:
    store = ConversationStore(tmp_path / "conversation.sqlite")
    now = "2026-08-12T02:00:00+00:00"
    for index in range(12):
        store.upsert_case(
            RecoveryCaseRecord(
                thread_id=f"EX-{index:02d}",
                app_code="sta-recovery",
                chat_id=f"chat-{index}",
                created_by=f"user-{index}",
                old_sta_name=f"OLD-{index}",
                new_sta_name=f"RP260806001-IriUS-0811海运慢-{index}",
                repair_mode="full_sta_migration",
                stage="completed" if index % 2 else "approval",
                terminal_reason="done" if index % 2 else None,
                terminal_by="system" if index % 2 else None,
                created_at=now,
                updated_at=now,
                terminal_at=now if index % 2 else None,
            )
        )
    service = RecoveryConversationService(
        store=store,
        parser=FakeParser(complete_draft),
        runtime=FakeGraphRuntime(),
        allow_database_writes=False,
        now_factory=lambda: datetime(2026, 8, 12, 10, tzinfo=UTC),
        langfuse_viewer_base_url="http://127.0.0.1:3000",
        langfuse_project_id="sta-recovery-local-project",
    )

    try:
        listed = service.handle_message(message("evt-list", "STA 异常恢复系统的全部案件"))
        single = service.handle_message(
            message("evt-case", "查看 RP260806001-IriUS-0811海运慢-11 的处理记录")
        )

        assert listed.summary["total"] == 12
        assert len(listed.summary["cases"]) == 10
        assert "仅展示最近 10 条" in listed.text
        assert len(listed.links) == 10
        assert single.thread_id == "EX-11"
        assert single.summary["case"]["new_sta_name"] == (
            "RP260806001-IriUS-0811海运慢-11"
        )
        assert store.query_audit_count() == 2
    finally:
        store.close()


def test_case_list_rejects_malformed_cursor(components) -> None:
    service, _, _ = components

    with pytest.raises(ValueError, match="cursor"):
        service.list_cases(
            start_utc=None,
            end_utc=None,
            stage=None,
            limit=20,
            cursor="a",
        )
