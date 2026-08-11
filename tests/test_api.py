from fastapi.testclient import TestClient

from langgraph_sta_recovery.api import create_app
from langgraph_sta_recovery.conversation.models import ConversationResponse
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
                "provider": "langsmith",
                "enabled": True,
                "project": "sta-recovery",
                "payload_capture": "hidden",
                "viewer_url": "https://smith.langchain.com",
            },
        )
    )

    response = client.get("/api/v1/observability")

    assert response.status_code == 200
    assert response.json()["provider"] == "langsmith"
    assert response.json()["payload_capture"] == "hidden"
    assert "api_key" not in response.text
    assert "secret" not in response.text.lower()


def test_validation_error_does_not_reach_service() -> None:
    service = FakeService()
    client = TestClient(create_app(service=service))
    invalid = dict(MESSAGE, sender_id="")

    response = client.post("/api/v1/conversations/messages", json=invalid)

    assert response.status_code == 422
    assert service.messages == []
