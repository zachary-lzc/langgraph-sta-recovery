"""Natural-language intake using a real OpenAI-compatible Zhipu model."""

from typing import Any

from langgraph_sta_recovery.simulation.models import SimulationIntakeDraft

INPUT_EXTRACTION_PROMPT = """
你是 STA 发货异常演练系统的输入整理器。请从用户描述中提取候选字段。

重要规则：
1. 不得猜测或编造旧 STA、新 STA、SKU、数量或错误原因。
2. 用户没有明确提供的字段必须返回 null；target_skus 缺失时返回空数组。
3. 只整理输入，不提出修复 SQL，不声称已经执行操作。
4. 只返回一个 JSON 对象，字段必须严格使用：
   old_sta_name、new_sta_name、target_skus、reason、profile。
5. profile 只能选择：
   - success：默认成功流程
   - snapshot_change：审批后模拟数据变化
   - upload_retry：首次上传失败后成功
   - matching_delay：首次检查仍是旧 shipment 或未匹配
   - delivery_failure：配送连续失败并转人工

用户描述：
{issue}
""".strip()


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
        return SimulationIntakeDraft.model_validate_json(content)
