import pytest
from pydantic import ValidationError

from langgraph_sta_recovery.conversation.models import (
    ConversationMessage,
    ConversationResponse,
)


def test_message_requires_feishu_identity() -> None:
    message = ConversationMessage(
        event_id="evt-1",
        channel="feishu",
        app_code="sta-recovery",
        chat_id="chat-1",
        chat_type="p2p",
        message_id="msg-1",
        sender_id="user-1",
        text="旧 STA 已经重新创建",
    )

    assert message.sender_id == "user-1"


def test_response_serializes_actions_without_internal_state() -> None:
    response = ConversationResponse(
        event_id="evt-1",
        thread_id="EX-1",
        stage="manual_intervention",
        interrupt_kind="manual_intervention",
        text="仓库是否完成作业？",
        actions=[{"id": "warehouse_completed", "label": "已完成"}],
    )

    assert response.actions[0].id == "warehouse_completed"
    assert "state" not in response.model_dump()


@pytest.mark.parametrize(
    "field",
    ["event_id", "app_code", "chat_id", "message_id", "sender_id", "text"],
)
def test_blank_identity_or_text_is_rejected(field: str) -> None:
    values = {
        "event_id": "evt-1",
        "channel": "feishu",
        "app_code": "sta-recovery",
        "chat_id": "chat-1",
        "chat_type": "p2p",
        "message_id": "msg-1",
        "sender_id": "user-1",
        "text": "异常描述",
    }
    values[field] = "   "

    with pytest.raises(ValidationError):
        ConversationMessage.model_validate(values)
