from datetime import datetime

import pytest

from langgraph_sta_recovery.conversation.history import (
    SHANGHAI,
    HistoryQueryKind,
    build_langfuse_session_url,
    parse_history_query,
)


@pytest.mark.parametrize(
    ("text", "start", "end"),
    [
        (
            "今天处理了多少条",
            "2026-08-11T16:00:00+00:00",
            "2026-08-12T16:00:00+00:00",
        ),
        (
            "本月处理情况",
            "2026-07-31T16:00:00+00:00",
            "2026-08-31T16:00:00+00:00",
        ),
        (
            "2026-07-01 到 2026-08-12 的处理记录",
            "2026-06-30T16:00:00+00:00",
            "2026-08-12T16:00:00+00:00",
        ),
    ],
)
def test_parse_history_query_uses_shanghai_natural_days(
    text: str,
    start: str,
    end: str,
) -> None:
    query = parse_history_query(
        text,
        now=datetime(2026, 8, 12, 10, tzinfo=SHANGHAI),
    )

    assert query is not None
    assert query.start_utc is not None
    assert query.end_utc is not None
    assert query.start_utc.isoformat() == start
    assert query.end_utc.isoformat() == end


@pytest.mark.parametrize(
    ("text", "kind"),
    [
        ("今天处理了多少条", HistoryQueryKind.STATISTICS),
        ("查看最近 90 天处理记录", HistoryQueryKind.LIST),
        ("STA 异常恢复系统的全部案件", HistoryQueryKind.LIST),
        ("查看案件 EX-20260812-ABC123", HistoryQueryKind.CASE),
        ("查看 RP260806001-IriUS-0811海运慢-645 的处理记录", HistoryQueryKind.CASE),
    ],
)
def test_parse_history_query_classifies_supported_intents(
    text: str,
    kind: HistoryQueryKind,
) -> None:
    query = parse_history_query(text, now=datetime(2026, 8, 12, 10, tzinfo=SHANGHAI))

    assert query is not None
    assert query.kind is kind


def test_parse_all_history_has_no_bounds() -> None:
    query = parse_history_query(
        "STA 异常恢复系统的全部案件",
        now=datetime(2026, 8, 12, 10, tzinfo=SHANGHAI),
    )

    assert query is not None
    assert query.start_utc is None
    assert query.end_utc is None
    assert query.range_label == "全部历史"


@pytest.mark.parametrize("days", [1, 3650])
def test_parse_recent_days_accepts_supported_boundaries(days: int) -> None:
    query = parse_history_query(
        f"查看最近 {days} 天处理记录",
        now=datetime(2026, 8, 12, 10, tzinfo=SHANGHAI),
    )

    assert query is not None
    assert query.clarification is None


@pytest.mark.parametrize("days", [0, 3651])
def test_parse_recent_days_rejects_unsupported_boundaries(days: int) -> None:
    query = parse_history_query(
        f"查看最近 {days} 天处理记录",
        now=datetime(2026, 8, 12, 10, tzinfo=SHANGHAI),
    )

    assert query is not None
    assert query.clarification is not None


def test_non_history_business_message_is_not_intercepted() -> None:
    assert parse_history_query("帮我处理这个 STA 异常") is None


def test_history_query_without_range_requests_clarification() -> None:
    query = parse_history_query("查看处理记录")

    assert query is not None
    assert query.clarification == (
        "请说明查询范围，例如“本月”“最近 90 天”或“2026-07-01 到 2026-08-12”。"
    )


def test_case_query_extracts_thread_or_sta_identity() -> None:
    thread_query = parse_history_query("查看案件 EX-20260812-ABC123")
    sta_query = parse_history_query("查看 RP260806001-IriUS-0811海运慢-645 的处理记录")

    assert thread_query is not None
    assert thread_query.thread_id == "EX-20260812-ABC123"
    assert sta_query is not None
    assert sta_query.sta_name == "RP260806001-IriUS-0811海运慢-645"


def test_langfuse_session_url_is_encoded_and_requires_viewer_configuration() -> None:
    assert (
        build_langfuse_session_url(
            viewer_base_url="http://127.0.0.1:3000/",
            project_id="sta recovery/local",
            thread_id="EX/1",
        )
        == "http://127.0.0.1:3000/project/sta%20recovery%2Flocal/sessions/EX%2F1"
        "?viewId=__langfuse_with_io__"
    )
    assert (
        build_langfuse_session_url(
            viewer_base_url=None,
            project_id="sta-recovery",
            thread_id="EX-1",
        )
        is None
    )
    assert (
        build_langfuse_session_url(
            viewer_base_url="http://user:password@127.0.0.1:3000",
            project_id="sta-recovery",
            thread_id="EX-1",
        )
        is None
    )
