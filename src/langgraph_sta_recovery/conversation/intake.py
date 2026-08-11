"""Natural-language intake for real STA recovery conversations."""

import re
from typing import Any, Literal

from pydantic import BaseModel, field_validator, model_validator

from langgraph_sta_recovery.schemas import RepairMode, WarehouseOperationStatus

INPUT_EXTRACTION_PROMPT = """
你是 STA 发货异常恢复系统的输入整理器。请从用户描述中提取候选字段。

规则：
1. 不得猜测或编造旧 STA、新 STA、SKU、数量或错误原因。
2. 用户没有明确提供的字段返回 null；target_skus 缺失时返回空数组。
3. 只整理输入，不生成 SQL，不声称已经执行任何操作。
4. 只返回一个 JSON 对象，字段严格为：old_sta_name、new_sta_name、target_skus、
   reason、repair_mode、warehouse_operation_status。
5. target_skus 必须是 SKU 字符串数组，例如 ["SKU-A"]，不要返回数量对象。
6. repair_mode 只能是 remove_skus、full_sta_migration 或 null。
7. warehouse_operation_status 只能是 completed、not_started 或 unknown。

用户描述：
{issue}
""".strip()

_STA_NAME_PATTERN = re.compile(
    r"(?<![A-Za-z0-9])[A-Z]{2}\d{9}-[A-Za-z]+-\d{4}[\u4e00-\u9fff]+-\d+(?!\d)"
)
_COMPLETED_PATTERNS = (
    re.compile(r"^(?:仓库|现场)?(?:已经|已)?(?:作业|拣货|装箱)?(?:已经|已)?完成(?:了)?$"),
    re.compile(r"^(?:已经|已)(?:经)?(?:作业|拣货|装箱)完成(?:了)?$"),
)
_NOT_STARTED_PATTERNS = (
    re.compile(r"^(?:现场|仓库)?(?:还)?(?:没有|没|未|尚未)(?:开始|操作|作业|拣货|装箱)(?:过)?$"),
    re.compile(r"^(?:现场|仓库)?尚未开始(?:作业)?$"),
)
_TERMINATE_PATTERNS = (
    re.compile(r"^(?:取消|终止)(?:案件|处理)?$"),
    re.compile(r"^(?:不|无需|不用)处理(?:了)?$"),
)
_EXPLICIT_FULL_MIGRATION = re.compile(
    r"(?:整体迁移|整体替换|整个\s*STA|取消(?:后)?重新创建|取消重建)"
)


class IssueIntakeDraft(BaseModel):
    """Untrusted model extraction validated before it reaches LangGraph."""

    old_sta_name: str | None = None
    new_sta_name: str | None = None
    target_skus: tuple[str, ...] = ()
    reason: str | None = None
    repair_mode: RepairMode | None = None
    warehouse_operation_status: WarehouseOperationStatus = WarehouseOperationStatus.UNKNOWN

    @field_validator("old_sta_name", "new_sta_name", "reason")
    @classmethod
    def normalize_optional_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return value.strip() or None

    @field_validator("target_skus", mode="before")
    @classmethod
    def normalize_skus(cls, value: Any) -> tuple[str, ...]:
        if value is None:
            return ()
        if isinstance(value, (str, dict)):
            value = (value,)
        result: list[str] = []
        for item in value:
            raw_sku = item.get("sku") if isinstance(item, dict) else item
            sku = str(raw_sku or "").strip()
            if sku and sku not in result:
                result.append(sku)
        return tuple(result)

    @field_validator("warehouse_operation_status", mode="before")
    @classmethod
    def default_unknown_status(cls, value: Any) -> Any:
        return value or WarehouseOperationStatus.UNKNOWN

    @model_validator(mode="after")
    def enforce_repair_mode_shape(self):
        if self.target_skus:
            self.repair_mode = RepairMode.REMOVE_SKUS
        elif self.repair_mode is RepairMode.REMOVE_SKUS:
            self.repair_mode = None
        return self

    def missing_fields(self) -> tuple[str, ...]:
        missing: list[str] = []
        if not self.old_sta_name:
            missing.append("old_sta_name")
        if not self.new_sta_name:
            missing.append("new_sta_name")
        if self.repair_mode is None:
            missing.append("repair_mode")
        if self.repair_mode is RepairMode.REMOVE_SKUS and not self.target_skus:
            missing.append("target_skus")
        if not self.reason:
            missing.append("reason")
        return tuple(missing)


class ProductionIssueParser:
    """Use an OpenAI-compatible model to produce a constrained candidate draft."""

    def __init__(self, llm: Any) -> None:
        self._json_model = llm.bind(response_format={"type": "json_object"})

    def parse(self, issue: str) -> IssueIntakeDraft:
        normalized_issue = issue.strip()
        result = self._json_model.invoke(INPUT_EXTRACTION_PROMPT.format(issue=normalized_issue))
        if not isinstance(result.content, str):
            raise TypeError("STA intake model must return JSON text")
        draft = IssueIntakeDraft.model_validate_json(result.content)
        return _reconcile_draft(draft, normalized_issue)


def classify_warehouse_answer(
    answer: str,
) -> WarehouseOperationStatus | Literal["terminate"] | None:
    """Map only explicit warehouse answers; ambiguity remains unresolved."""

    normalized = re.sub(r"[，。！？!?,;；\s]+", "", answer.strip())
    if any(pattern.fullmatch(normalized) for pattern in _TERMINATE_PATTERNS):
        return "terminate"
    if any(pattern.fullmatch(normalized) for pattern in _NOT_STARTED_PATTERNS):
        return WarehouseOperationStatus.NOT_STARTED
    if any(pattern.fullmatch(normalized) for pattern in _COMPLETED_PATTERNS):
        return WarehouseOperationStatus.COMPLETED
    return None


def _reconcile_draft(draft: IssueIntakeDraft, issue: str) -> IssueIntakeDraft:
    names = tuple(dict.fromkeys(_STA_NAME_PATTERN.findall(issue)))
    updates: dict[str, Any] = {}
    if len(names) >= 2:
        updates["old_sta_name"] = names[0]
        updates["new_sta_name"] = names[1]
    elif names:
        if draft.new_sta_name and not draft.old_sta_name:
            updates["old_sta_name"] = None
            updates["new_sta_name"] = names[0]
        else:
            updates["old_sta_name"] = names[0]
            updates["new_sta_name"] = None

    if draft.target_skus:
        updates["repair_mode"] = RepairMode.REMOVE_SKUS
    elif _EXPLICIT_FULL_MIGRATION.search(issue):
        updates["repair_mode"] = RepairMode.FULL_STA_MIGRATION
        updates["target_skus"] = ()

    explicit_status = classify_warehouse_answer(issue)
    if isinstance(explicit_status, WarehouseOperationStatus):
        updates["warehouse_operation_status"] = explicit_status
    else:
        updates["warehouse_operation_status"] = WarehouseOperationStatus.UNKNOWN
    return draft.model_copy(update=updates) if updates else draft
