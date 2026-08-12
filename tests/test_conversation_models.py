from typing import get_args

import pytest
from pydantic import ValidationError

from langgraph_sta_recovery.conversation.models import (
    ConversationActionName,
    ConversationMessage,
    ConversationResponse,
)
from langgraph_sta_recovery.conversation.render import render_graph_result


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
        links=[{"label": "查看执行链路", "url": "http://127.0.0.1:3000/session/EX-1"}],
    )

    assert response.actions[0].id == "warehouse_completed"
    assert response.links[0].label == "查看执行链路"
    assert "state" not in response.model_dump()


def test_check_is_a_constrained_conversation_action() -> None:
    assert "check" in get_args(ConversationActionName)


@pytest.mark.parametrize("kind", ["upload_wait", "delivery_wait"])
def test_wait_interrupt_renders_only_check_action(kind: str) -> None:
    result = {
        "exception_id": "EX-1",
        "workflow_stage": kind,
        "upload_status": "pending",
        "upload_message_id": "upload-1",
        "matching_status": "pending",
        "matched_box_count": 2,
        "expected_box_count": 10,
        "delivery_status": "pending",
        "delivery_message_id": "delivery-1",
        "__interrupt__": [{"kind": kind, "exception_id": "EX-1"}],
    }

    response = render_graph_result(result, event_id="evt-wait")

    assert [item.id for item in response.actions] == ["check"]
    assert response.summary["upload_status"] == "pending"
    assert response.summary["upload_message_id"] == "upload-1"
    assert response.summary["matching_status"] == "pending"
    assert response.summary["matched_box_count"] == 2
    assert response.summary["expected_box_count"] == 10
    assert response.summary["delivery_status"] == "pending"
    assert response.summary["delivery_message_id"] == "delivery-1"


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
