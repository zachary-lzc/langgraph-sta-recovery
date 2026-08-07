import asyncio

from conftest import sample_new_sta, sample_snapshot

import langgraph_sta_recovery.model as model_module
from langgraph_sta_recovery.model import ZhipuPlanExplainer
from langgraph_sta_recovery.nodes.planning import build_removal_plan
from langgraph_sta_recovery.schemas import RepairMode


def test_plan_removes_targets_and_resets_only_surviving_boxes() -> None:
    plan = build_removal_plan(
        exception_id="EX-1",
        proposal_version=1,
        snapshot=sample_snapshot(),
        new_sta=sample_new_sta(),
        target_skus=("SKU-A",),
    )

    assert plan.delete_product_ids == (101,)
    assert plan.delete_detail_ids == (201,)
    assert plan.delete_empty_box_ids == (301,)
    assert plan.retained_product_ids == (102,)
    assert plan.reset_box_ids == (302,)


def test_full_sta_migration_deletes_nothing_and_migrates_everything() -> None:
    snapshot = sample_snapshot()

    plan = build_removal_plan(
        exception_id="EX-FULL",
        proposal_version=1,
        snapshot=snapshot,
        new_sta=sample_new_sta(),
        repair_mode=RepairMode.FULL_STA_MIGRATION,
        target_skus=(),
    )

    assert plan.delete_product_ids == ()
    assert plan.delete_detail_ids == ()
    assert plan.delete_empty_box_ids == ()
    assert plan.retained_product_ids == (101, 102)
    assert plan.reset_box_ids == (301, 302)


def test_full_sta_migration_explanation_is_deterministic() -> None:
    class UnexpectedLlm:
        def invoke(self, prompt: str):
            raise AssertionError(f"LLM must not explain deterministic full migration: {prompt}")

    snapshot = sample_snapshot().model_copy(
        update={"target_products": (), "target_details": (), "empty_box_ids": ()}
    )
    plan = build_removal_plan(
        exception_id="EX-FULL",
        proposal_version=1,
        snapshot=snapshot,
        new_sta=sample_new_sta(),
        target_skus=(),
        repair_mode=RepairMode.FULL_STA_MIGRATION,
    )

    explanation = ZhipuPlanExplainer(UnexpectedLlm()).explain(plan)

    assert "不删除商品、拣货明细或箱子" in explanation
    assert "迁移全部 2 条商品" in explanation
    assert "重置 2 个箱子" in explanation


def test_zhipu_model_clients_ignore_broken_environment_proxies(monkeypatch) -> None:
    captured = {}
    sentinel = object()

    def fake_chat_openai(**kwargs):
        captured.update(kwargs)
        return sentinel

    monkeypatch.setattr(model_module, "ChatOpenAI", fake_chat_openai)

    result = model_module.build_zhipu_chat_model(
        api_key="test-key",
        base_url="https://example.com/v1/",
        model="glm-test",
    )

    assert result is sentinel
    assert captured["http_client"]._trust_env is False
    assert captured["http_async_client"]._trust_env is False
    captured["http_client"].close()
    asyncio.run(captured["http_async_client"].aclose())
