from fastapi.testclient import TestClient

from langgraph_sta_recovery.api import create_app
from langgraph_sta_recovery.conversation.models import (
    CaseListResponse,
    CaseStatisticsResponse,
    ConversationResponse,
)
from langgraph_sta_recovery.conversation.service import (
    ConversationConflictError,
    ConversationNotFoundError,
)

MESSAGE = {
    "event_id": "evt-1",
    "channel": "feishu",
    "app_code": "sta-recovery",
    "chat_id": "chat-1",
    "chat_type": "p2p",
    "message_id": "msg-1",
    "sender_id": "user-1",
    "text": "异常描述",
}

ACTION = {
    "event_id": "evt-action-1",
    "action": "approve",
    "operator": "user-1",
    "proposal_version": 1,
    "snapshot_hash": "hash-1",
}


class FakeService:
    def __init__(self) -> None:
        self.message_error: Exception | None = None
        self.action_error: Exception | None = None
        self.messages = []
        self.actions = []
        self.case_queries = []

    def handle_message(self, message):
        if self.message_error:
            raise self.message_error
        self.messages.append(message)
        return ConversationResponse(
            event_id=message.event_id,
            thread_id="EX-1",
            stage="manual",
            interrupt_kind="manual_intervention",
            text="仓库是否已经完成作业？",
        )

    def handle_action(self, thread_id, action):
        if self.action_error:
            raise self.action_error
        self.actions.append((thread_id, action))
        return ConversationResponse(
            event_id=action.event_id,
            thread_id=thread_id,
            stage="approval",
            interrupt_kind="approval",
            text="当前环境已关闭数据库写入，本次批准未执行。",
            blocked=True,
        )

    def inspect(self, thread_id):
        if thread_id == "EX-MISSING":
            raise ConversationNotFoundError("secret checkpoint detail")
        return ConversationResponse(
            event_id=f"inspect:{thread_id}",
            thread_id=thread_id,
            stage="approval",
            interrupt_kind="approval",
            text="等待审批",
        )

    def case_statistics(self, start_utc, end_utc):
        self.case_queries.append(("statistics", start_utc, end_utc))
        return CaseStatisticsResponse(
            range_start=start_utc,
            range_end=end_utc,
            total=3,
            completed=1,
            cancelled=1,
            in_progress=1,
            terminal=2,
        )

    def list_cases(self, *, start_utc, end_utc, stage, limit, cursor):
        self.case_queries.append(("list", start_utc, end_utc, stage, limit, cursor))
        return CaseListResponse(
            items=[
                {
                    "thread_id": "EX-1",
                    "old_sta_name": "OLD-STA",
                    "new_sta_name": "NEW-STA",
                    "repair_mode": "full_sta_migration",
                    "stage": "completed",
                    "created_at": "2026-08-12T01:00:00+00:00",
                    "updated_at": "2026-08-12T02:00:00+00:00",
                    "terminal_at": "2026-08-12T02:00:00+00:00",
                }
            ],
            next_cursor="opaque-next",
        )


def test_message_endpoint_returns_conversation_response() -> None:
    service = FakeService()
    client = TestClient(create_app(service=service))

    response = client.post("/api/v1/conversations/messages", json=MESSAGE)

    assert response.status_code == 200
    assert response.json()["interrupt_kind"] == "manual_intervention"
    assert service.messages[0].sender_id == "user-1"


def test_action_endpoint_forwards_bound_action() -> None:
    service = FakeService()
    client = TestClient(create_app(service=service))

    response = client.post("/api/v1/cases/EX-1/actions", json=ACTION)

    assert response.status_code == 200
    assert response.json()["blocked"] is True
    assert service.actions[0][0] == "EX-1"
    assert service.actions[0][1].snapshot_hash == "hash-1"


def test_missing_case_returns_safe_404() -> None:
    client = TestClient(create_app(service=FakeService()))

    response = client.get("/api/v1/cases/EX-MISSING")

    assert response.status_code == 404
    assert response.json() == {"detail": "STA recovery case not found"}
    assert "checkpoint" not in response.text.lower()


def test_conflicting_action_returns_safe_409() -> None:
    service = FakeService()
    service.action_error = ConversationConflictError("snapshot secret detail")
    client = TestClient(create_app(service=service))

    response = client.post("/api/v1/cases/EX-1/actions", json=ACTION)

    assert response.status_code == 409
    assert response.json() == {"detail": "STA recovery action conflicts with current state"}
    assert "snapshot" not in response.text.lower()


def test_health_does_not_expose_configuration() -> None:
    client = TestClient(create_app(service=FakeService()))

    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "checkpoint": "available"}


def test_observability_status_is_safe() -> None:
    client = TestClient(
        create_app(
            service=FakeService(),
            observability_status={
                "provider": "langfuse",
                "enabled": True,
                "environment": "test",
                "payload_capture": "hidden",
                "viewer_url": "http://127.0.0.1:3000",
            },
        )
    )

    response = client.get("/api/v1/observability")

    assert response.status_code == 200
    assert response.json()["provider"] == "langfuse"
    assert response.json()["payload_capture"] == "hidden"
    assert "public_key" not in response.text
    assert "secret" not in response.text.lower()


def test_validation_error_does_not_reach_service() -> None:
    service = FakeService()
    client = TestClient(create_app(service=service))
    invalid = dict(MESSAGE, sender_id="")

    response = client.post("/api/v1/conversations/messages", json=invalid)

    assert response.status_code == 422
    assert service.messages == []


def test_case_statistics_endpoint_uses_utc_half_open_range() -> None:
    service = FakeService()
    client = TestClient(create_app(service=service))

    response = client.get(
        "/api/v1/cases/statistics",
        params={
            "from": "2026-08-01T00:00:00+00:00",
            "to": "2026-09-01T00:00:00+00:00",
        },
    )

    assert response.status_code == 200
    assert response.json()["total"] == 3
    assert service.case_queries[0] == (
        "statistics",
        "2026-08-01T00:00:00+00:00",
        "2026-09-01T00:00:00+00:00",
    )


def test_case_statistics_normalizes_offset_range_to_utc() -> None:
    service = FakeService()
    client = TestClient(create_app(service=service))

    response = client.get(
        "/api/v1/cases/statistics",
        params={
            "from": "2026-08-01T08:00:00+08:00",
            "to": "2026-09-01T08:00:00+08:00",
        },
    )

    assert response.status_code == 200
    assert service.case_queries[0] == (
        "statistics",
        "2026-08-01T00:00:00+00:00",
        "2026-09-01T00:00:00+00:00",
    )


def test_case_list_endpoint_is_paginated_and_safe() -> None:
    service = FakeService()
    client = TestClient(create_app(service=service))

    response = client.get(
        "/api/v1/cases",
        params={"stage": "completed", "limit": 20, "cursor": "opaque-current"},
    )

    assert response.status_code == 200
    assert response.json()["items"][0]["thread_id"] == "EX-1"
    assert response.json()["next_cursor"] == "opaque-next"
    assert "sql" not in response.text.lower()
    assert service.case_queries[0] == (
        "list",
        None,
        None,
        "completed",
        20,
        "opaque-current",
    )


def test_case_statistics_rejects_reversed_range() -> None:
    client = TestClient(create_app(service=FakeService()))

    response = client.get(
        "/api/v1/cases/statistics",
        params={
            "from": "2026-09-01T00:00:00+00:00",
            "to": "2026-08-01T00:00:00+00:00",
        },
    )

    assert response.status_code == 422
