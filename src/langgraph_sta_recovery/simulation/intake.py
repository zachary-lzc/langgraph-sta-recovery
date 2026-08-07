"""Natural-language intake using a real OpenAI-compatible Zhipu model."""

import re
from typing import Any

from langgraph_sta_recovery.schemas import RepairMode, WarehouseOperationStatus
from langgraph_sta_recovery.simulation.models import SimulationIntakeDraft

INPUT_EXTRACTION_PROMPT = """
你是 STA 发货异常演练系统的输入整理器。请从用户描述中提取候选字段。

重要规则：
1. 不得猜测或编造旧 STA、新 STA、SKU、数量或错误原因。
2. 用户没有明确提供的字段必须返回 null；target_skus 缺失时返回空数组。
3. 只整理输入，不提出修复 SQL，不声称已经执行操作。
4. 只返回一个 JSON 对象，字段必须严格使用：
   old_sta_name、new_sta_name、target_skus、reason、repair_mode、
   warehouse_operation_status、profile。
   target_skus 必须是 SKU 字符串数组，例如 ["SKU-A"]，不要返回对象。
5. repair_mode 只能选择：
   - remove_skus：需要删除一个或多个明确 SKU
   - full_sta_migration：无 SKU 删除，只整体迁移 STA 映射
6. warehouse_operation_status 只能选择：
   - completed：仓库已经拣货、装箱或完成作业
   - not_started：仓库尚未操作
   - unknown：用户没有明确说明
7. profile 只能选择：
   - success：默认成功流程
   - snapshot_change：审批后模拟数据变化
   - upload_retry：首次上传失败后成功
   - matching_delay：首次检查仍是旧 shipment 或未匹配
   - delivery_failure：配送连续失败并转人工

用户描述：
{issue}
""".strip()

_STA_NAME_PATTERN = re.compile(r"(?<![A-Z0-9])[A-Z]{2}\d{9}-[A-Z]+-\d{4}[\u4e00-\u9fff]+-\d+(?!\d)")
_FULL_MIGRATION_PATTERN = re.compile(
    r"(?:无\s*SKU|没有\s*SKU|无需删除\s*SKU|整体替换|整体迁移)", re.IGNORECASE
)
_NEGATED_FULL_MIGRATION_PATTERN = re.compile(
    r"(?:不是|并非|不需要|不需|不必|不用|不做|不要|无须|无需)"
    r"\s*(?:进行|做)?\s*(?:整体替换|整体迁移)"
)
_COMPLETED_OPERATION_PATTERN = re.compile(
    r"(?:已经|已)?(?:拣货|装箱|仓库作业)(?:已经|已)?完成|完成(?:拣货|装箱|仓库作业)"
)
_INCOMPLETE_OPERATION_PATTERN = re.compile(
    r"(?:未能|没能|不能|无法|尚未|还没|没有|没|未)"
    r"\s*完成\s*(?:拣货|装箱|仓库作业)|"
    r"(?:拣货|装箱|仓库作业)\s*"
    r"(?:未能|没能|不能|无法|尚未|还没|没有|没|未)\s*完成"
)
_NOT_STARTED_OPERATION_PATTERN = re.compile(
    r"(?:现场|仓库)?(?:还)?(?:没有|没|未)(?:操作|作业|拣货|装箱)"
)


class ZhipuIssueParser:
    """Return an untrusted structured draft that must be confirmed by a human."""

    def __init__(self, llm: Any) -> None:
        self._json_model = llm.bind(response_format={"type": "json_object"})

    def parse(self, issue: str) -> SimulationIntakeDraft:
        prompt = INPUT_EXTRACTION_PROMPT.format(issue=issue.strip())
        result = self._json_model.invoke(prompt)
        content = result.content
        if not isinstance(content, str):
            raise TypeError("Zhipu simulation intake must return JSON text")
        draft = SimulationIntakeDraft.model_validate_json(content)
        draft = _reconcile_explicit_sta_names(draft, issue)
        return _reconcile_business_semantics(draft, issue)


def _reconcile_explicit_sta_names(
    draft: SimulationIntakeDraft,
    issue: str,
) -> SimulationIntakeDraft:
    names = tuple(dict.fromkeys(_STA_NAME_PATTERN.findall(issue)))
    updates: dict[str, str] = {}
    if names and not draft.old_sta_name:
        updates["old_sta_name"] = names[0]
    if len(names) >= 2 and not draft.new_sta_name:
        updates["new_sta_name"] = names[1]
    if (
        len(names) == 2
        and draft.old_sta_name
        and draft.old_sta_name == draft.new_sta_name
        and draft.old_sta_name in names
    ):
        corrected_new_sta = next(name for name in names if name != draft.old_sta_name)
        updates["new_sta_name"] = corrected_new_sta
    return draft.model_copy(update=updates) if updates else draft


def _reconcile_business_semantics(
    draft: SimulationIntakeDraft,
    issue: str,
) -> SimulationIntakeDraft:
    updates: dict[str, Any] = {}
    full_migration_negated = _NEGATED_FULL_MIGRATION_PATTERN.search(issue)
    if not full_migration_negated and _FULL_MIGRATION_PATTERN.search(issue):
        updates["repair_mode"] = RepairMode.FULL_STA_MIGRATION
        updates["target_skus"] = ()
    elif draft.repair_mode is None and draft.target_skus:
        updates["repair_mode"] = RepairMode.REMOVE_SKUS

    if _INCOMPLETE_OPERATION_PATTERN.search(issue):
        updates["warehouse_operation_status"] = WarehouseOperationStatus.UNKNOWN
    elif _NOT_STARTED_OPERATION_PATTERN.search(issue):
        updates["warehouse_operation_status"] = WarehouseOperationStatus.NOT_STARTED
    elif _COMPLETED_OPERATION_PATTERN.search(issue):
        updates["warehouse_operation_status"] = WarehouseOperationStatus.COMPLETED

    return draft.model_copy(update=updates) if updates else draft
