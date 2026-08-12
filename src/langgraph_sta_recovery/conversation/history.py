"""Deterministic Chinese history-query parsing and safe case links."""

from __future__ import annotations

import calendar
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from enum import StrEnum
from urllib.parse import quote, urlsplit
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")
_UTC = UTC
_CLARIFY_RANGE = (
    "请说明查询范围，例如“本月”“最近 90 天”或“2026-07-01 到 2026-08-12”。"
)
_THREAD_PATTERN = re.compile(r"\bEX-[A-Za-z0-9-]+\b", re.IGNORECASE)
_STA_PATTERN = re.compile(
    r"\bRP\d{9,}(?:-[A-Za-z0-9\u4e00-\u9fff]+)+-\d+\b",
    re.IGNORECASE,
)
_DATE_RANGE_PATTERN = re.compile(
    r"(\d{4}-\d{2}-\d{2})\s*(?:到|至|~|—|－)\s*(\d{4}-\d{2}-\d{2})"
)
_RECENT_DAYS_PATTERN = re.compile(r"(?:最近|近|过去)\s*(\d+)\s*天")


class HistoryQueryKind(StrEnum):
    """Read-only query operations supported by the conversation service."""

    STATISTICS = "statistics"
    LIST = "list"
    CASE = "case"


@dataclass(frozen=True)
class HistoryQuery:
    """A fully deterministic query contract using a UTC half-open range."""

    kind: HistoryQueryKind
    start_utc: datetime | None
    end_utc: datetime | None
    range_label: str
    thread_id: str | None = None
    sta_name: str | None = None
    clarification: str | None = None


def parse_history_query(
    text: str,
    *,
    now: datetime | None = None,
) -> HistoryQuery | None:
    """Parse explicit case-history language without invoking an LLM."""

    normalized = " ".join(text.strip().split())
    if not normalized or not _looks_like_history_query(normalized):
        return None

    local_now = _as_shanghai(now or datetime.now(tz=SHANGHAI))
    thread_match = _THREAD_PATTERN.search(normalized)
    sta_match = _STA_PATTERN.search(normalized)
    if thread_match or sta_match:
        return HistoryQuery(
            kind=HistoryQueryKind.CASE,
            start_utc=None,
            end_utc=None,
            range_label="单个案件",
            thread_id=thread_match.group(0).upper() if thread_match else None,
            sta_name=sta_match.group(0) if sta_match else None,
        )

    kind = (
        HistoryQueryKind.STATISTICS
        if any(marker in normalized for marker in ("多少", "统计", "处理情况", "汇总"))
        else HistoryQueryKind.LIST
    )
    parsed_range = _parse_range(normalized, local_now)
    if parsed_range is None:
        return HistoryQuery(
            kind=kind,
            start_utc=None,
            end_utc=None,
            range_label="未指定",
            clarification=_CLARIFY_RANGE,
        )
    start_local, end_local, label, error = parsed_range
    if error is not None:
        return HistoryQuery(
            kind=kind,
            start_utc=None,
            end_utc=None,
            range_label="无效范围",
            clarification=error,
        )
    return HistoryQuery(
        kind=kind,
        start_utc=None if start_local is None else start_local.astimezone(_UTC),
        end_utc=None if end_local is None else end_local.astimezone(_UTC),
        range_label=label,
    )


def build_langfuse_session_url(
    *,
    viewer_base_url: str | None,
    project_id: str | None,
    thread_id: str,
) -> str | None:
    """Build a secret-free Langfuse Session URL for one Graph thread."""

    if not viewer_base_url or not project_id or not thread_id.strip():
        return None
    parsed = urlsplit(viewer_base_url)
    if (
        parsed.scheme not in {"http", "https"}
        or parsed.hostname is None
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        return None
    base = viewer_base_url.rstrip("/")
    return (
        f"{base}/project/{quote(project_id, safe='')}/sessions/"
        f"{quote(thread_id.strip(), safe='')}?viewId=__langfuse_with_io__"
    )


def _looks_like_history_query(text: str) -> bool:
    if _THREAD_PATTERN.search(text) and any(word in text for word in ("案件", "查看", "记录")):
        return True
    if _STA_PATTERN.search(text) and any(word in text for word in ("查看", "记录", "历史")):
        return True
    if any(word in text for word in ("处理记录", "案件记录", "历史案件", "案件历史")):
        return True
    if "案件" in text and any(word in text for word in ("全部", "所有", "哪些", "统计", "多少")):
        return True
    return any(word in text for word in ("处理了多少", "处理情况", "异常统计"))


def _parse_range(
    text: str,
    now: datetime,
) -> tuple[datetime | None, datetime | None, str, str | None] | None:
    if any(marker in text for marker in ("全部", "所有历史", "所有案件")):
        return None, None, "全部历史", None

    range_match = _DATE_RANGE_PATTERN.search(text)
    if range_match:
        try:
            start_date = date.fromisoformat(range_match.group(1))
            end_date = date.fromisoformat(range_match.group(2))
        except ValueError:
            return None, None, "无效范围", _CLARIFY_RANGE
        if start_date > end_date:
            return None, None, "无效范围", "开始日期不能晚于结束日期，请重新输入查询范围。"
        return (
            _midnight(start_date),
            _midnight(end_date + timedelta(days=1)),
            f"{start_date.isoformat()} 至 {end_date.isoformat()}",
            None,
        )

    recent_match = _RECENT_DAYS_PATTERN.search(text)
    if recent_match:
        days = int(recent_match.group(1))
        if not 1 <= days <= 3650:
            return None, None, "无效范围", "最近天数必须在 1 到 3650 之间。"
        today = now.date()
        return (
            _midnight(today - timedelta(days=days - 1)),
            _midnight(today + timedelta(days=1)),
            f"最近 {days} 天",
            None,
        )

    today = now.date()
    if "昨天" in text:
        yesterday = today - timedelta(days=1)
        return _midnight(yesterday), _midnight(today), "昨天", None
    if "今天" in text or "今日" in text:
        return _midnight(today), _midnight(today + timedelta(days=1)), "今天", None

    week_start = today - timedelta(days=today.weekday())
    if "上周" in text or "上星期" in text:
        return (
            _midnight(week_start - timedelta(days=7)),
            _midnight(week_start),
            "上周",
            None,
        )
    if "本周" in text or "这周" in text or "这个星期" in text:
        return _midnight(week_start), _midnight(week_start + timedelta(days=7)), "本周", None

    month_start = today.replace(day=1)
    if "上月" in text or "上个月" in text:
        previous_end = month_start - timedelta(days=1)
        previous_start = previous_end.replace(day=1)
        return _midnight(previous_start), _midnight(month_start), "上月", None
    if "本月" in text or "这个月" in text:
        next_month = _next_month(month_start)
        return _midnight(month_start), _midnight(next_month), "本月", None
    return None


def _next_month(value: date) -> date:
    year = value.year + (1 if value.month == 12 else 0)
    month = 1 if value.month == 12 else value.month + 1
    return date(year, month, min(value.day, calendar.monthrange(year, month)[1]))


def _midnight(value: date) -> datetime:
    return datetime.combine(value, time.min, tzinfo=SHANGHAI)


def _as_shanghai(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=SHANGHAI)
    return value.astimezone(SHANGHAI)
