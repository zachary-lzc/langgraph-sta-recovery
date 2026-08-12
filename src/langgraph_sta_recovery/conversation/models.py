"""Pydantic contracts shared by HTTP and conversation services."""

from typing import Any, Literal

from pydantic import AnyHttpUrl, BaseModel, Field, field_validator

ConversationActionName = Literal[
    "warehouse_completed",
    "warehouse_not_started",
    "view_sql",
    "check",
    "approve",
    "revise",
    "reject",
    "terminate",
]


class ConversationMessage(BaseModel):
    """One inbound channel message with stable Feishu identity fields."""

    event_id: str
    channel: Literal["feishu"] = "feishu"
    app_code: str
    chat_id: str
    chat_type: Literal["p2p", "group"]
    message_id: str
    sender_id: str
    text: str

    @field_validator("event_id", "app_code", "chat_id", "message_id", "sender_id", "text")
    @classmethod
    def require_text(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("value must not be blank")
        return normalized


class ConversationAction(BaseModel):
    """A constrained human action for one durable Graph thread."""

    event_id: str
    action: ConversationActionName
    operator: str
    comment: str = ""
    proposal_version: int | None = None
    snapshot_hash: str | None = None

    @field_validator("event_id", "operator")
    @classmethod
    def require_identity(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("value must not be blank")
        return normalized

    @field_validator("comment")
    @classmethod
    def normalize_comment(cls, value: str) -> str:
        return value.strip()


class ResponseAction(BaseModel):
    """Channel-neutral action rendered as a Feishu card button."""

    id: ConversationActionName
    label: str
    style: str = "default"


class ResponseLink(BaseModel):
    """A safe HTTP link rendered as a channel-specific navigation button."""

    label: str
    url: AnyHttpUrl


class ConversationResponse(BaseModel):
    """A safe response that intentionally excludes complete Graph State."""

    event_id: str
    thread_id: str | None = None
    stage: str
    interrupt_kind: str | None = None
    text: str
    summary: dict[str, Any] = Field(default_factory=dict)
    actions: list[ResponseAction] = Field(default_factory=list)
    links: list[ResponseLink] = Field(default_factory=list)
    blocked: bool = False


class CaseSummary(BaseModel):
    """A safe history row without Graph State, SQL, or business details."""

    thread_id: str
    old_sta_name: str
    new_sta_name: str
    repair_mode: str
    stage: str
    created_at: str
    updated_at: str
    terminal_at: str | None = None


class CaseStatisticsResponse(BaseModel):
    """Current status distribution for cases created in one UTC range."""

    range_start: str | None = None
    range_end: str | None = None
    total: int
    completed: int
    cancelled: int
    in_progress: int
    terminal: int


class CaseListResponse(BaseModel):
    """Cursor-paginated whole-system case history."""

    items: list[CaseSummary] = Field(default_factory=list)
    next_cursor: str | None = None
