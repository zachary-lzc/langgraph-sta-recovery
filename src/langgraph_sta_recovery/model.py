"""OpenAI-compatible plan explanation boundary."""

import httpx
from langchain_openai import ChatOpenAI

from langgraph_sta_recovery.config import RuntimeSettings
from langgraph_sta_recovery.schemas import RemovalRepairPlan, RepairMode


class ZhipuPlanExplainer:
    def __init__(self, llm: ChatOpenAI) -> None:
        self.llm = llm

    def explain(self, plan: RemovalRepairPlan) -> str:
        if plan.repair_mode is RepairMode.FULL_STA_MIGRATION:
            return (
                f"仓库已完成作业，旧 STA {plan.old_sta.inbound_plan_name} 需要迁移到"
                f"新 STA {plan.new_sta.inbound_plan_name}。本方案不删除商品、拣货明细或箱子；"
                f"迁移全部 {len(plan.retained_product_ids)} 条商品，并重置"
                f" {len(plan.reset_box_ids)} 个箱子的后续上传状态，等待人工审批后执行。"
            )
        target_skus = ", ".join(plan.target_skus) or "无（整体迁移）"
        prompt = f"""
你是供应链异常修复助手。请用简洁中文解释以下已经由确定性代码生成的方案。
不得修改数字、不得补充 SQL、不得声称操作已经执行。

旧 STA：{plan.old_sta.inbound_plan_name} ({plan.old_sta.inbound_plan_id})
新 STA：{plan.new_sta.inbound_plan_name} ({plan.new_sta.inbound_plan_id})
修复类型：{plan.repair_mode.value}
目标 SKU：{target_skus}
删除商品行：{list(plan.delete_product_ids)}
删除拣货明细：{list(plan.delete_detail_ids)}
删除空箱：{list(plan.delete_empty_box_ids)}
迁移保留商品：{list(plan.retained_product_ids)}
重置重量更新标志的保留箱：{list(plan.reset_box_ids)}

如果修复类型是 full_sta_migration，必须明确说明不删除商品、拣货明细和箱子，
只迁移全部保留商品并重置全部保留箱；不得虚构目标 SKU。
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
