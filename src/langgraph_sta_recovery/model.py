"""OpenAI-compatible plan explanation boundary."""

import httpx
from langchain_openai import ChatOpenAI

from langgraph_sta_recovery.config import RuntimeSettings
from langgraph_sta_recovery.schemas import RemovalRepairPlan


class ZhipuPlanExplainer:
    def __init__(self, llm: ChatOpenAI) -> None:
        self.llm = llm

    def explain(self, plan: RemovalRepairPlan) -> str:
        prompt = f"""
你是供应链异常修复助手。请用简洁中文解释以下已经由确定性代码生成的方案。
不得修改数字、不得补充 SQL、不得声称操作已经执行。

旧 STA：{plan.old_sta.inbound_plan_name} ({plan.old_sta.inbound_plan_id})
新 STA：{plan.new_sta.inbound_plan_name} ({plan.new_sta.inbound_plan_id})
目标 SKU：{", ".join(plan.target_skus)}
删除商品行：{list(plan.delete_product_ids)}
删除拣货明细：{list(plan.delete_detail_ids)}
删除空箱：{list(plan.delete_empty_box_ids)}
迁移保留商品：{list(plan.retained_product_ids)}
重置重量更新标志的保留箱：{list(plan.reset_box_ids)}
""".strip()
        response = self.llm.invoke(prompt)
        return str(response.content)


def build_zhipu_chat_model(
    *,
    api_key: str,
    base_url: str,
    model: str,
) -> ChatOpenAI:
    """Build the shared deterministic Zhipu-compatible chat boundary."""

    return ChatOpenAI(
        api_key=api_key,
        base_url=base_url,
        model=model,
        temperature=0,
        http_client=httpx.Client(trust_env=False),
        http_async_client=httpx.AsyncClient(trust_env=False),
    )


def build_plan_explainer(settings: RuntimeSettings) -> ZhipuPlanExplainer:
    llm = build_zhipu_chat_model(
        api_key=settings.zhipu_api_key.get_secret_value(),
        base_url=str(settings.zhipu_base_url),
        model=settings.zhipu_chat_model,
    )
    return ZhipuPlanExplainer(llm)
