import json
from types import SimpleNamespace

from langgraph_sta_recovery.simulation.intake import ZhipuIssueParser
from langgraph_sta_recovery.simulation.models import (
    ConfirmedSimulationInput,
    SimulationIntakeDraft,
    SimulationProfile,
)


class StubJsonModel:
    def __init__(self, payload: dict) -> None:
        self.payload = payload
        self.bound_kwargs = None
        self.prompts: list[str] = []

    def bind(self, **kwargs):
        self.bound_kwargs = kwargs
        return self

    def invoke(self, prompt: str):
        self.prompts.append(prompt)
        return SimpleNamespace(content=json.dumps(self.payload, ensure_ascii=False))


def test_issue_parser_keeps_missing_business_fields_empty() -> None:
    llm = StubJsonModel(
        {
            "old_sta_name": "OLD",
            "new_sta_name": None,
            "target_skus": ["SKU-A"],
            "reason": "商品异常，需要全部移除",
            "profile": "success",
        }
    )
    parser = ZhipuIssueParser(llm)

    draft = parser.parse("旧单 OLD 的 SKU-A 有问题")

    assert draft.new_sta_name is None
    assert draft.missing_fields() == ("new_sta_name",)
    assert llm.bound_kwargs == {"response_format": {"type": "json_object"}}
    assert "不得猜测" in llm.prompts[0]
    assert "旧单 OLD" in llm.prompts[0]


def test_issue_parser_maps_explicit_retry_scenario() -> None:
    parser = ZhipuIssueParser(
        StubJsonModel(
            {
                "old_sta_name": "OLD",
                "new_sta_name": "NEW",
                "target_skus": ["SKU-A", "SKU-A"],
                "reason": "首次上传失败后重试",
                "profile": "upload_retry",
            }
        )
    )

    draft = parser.parse("OLD 到 NEW，SKU-A，模拟第一次上传失败")
    confirmed = draft.to_confirmed()

    assert confirmed == ConfirmedSimulationInput(
        old_sta_name="OLD",
        new_sta_name="NEW",
        target_skus=("SKU-A",),
        reason="首次上传失败后重试",
        profile=SimulationProfile.UPLOAD_RETRY,
    )


def test_draft_reports_every_required_missing_field_in_prompt_order() -> None:
    draft = SimulationIntakeDraft()

    assert draft.missing_fields() == (
        "old_sta_name",
        "new_sta_name",
        "target_skus",
        "reason",
    )


def test_issue_parser_defaults_null_profile_to_success() -> None:
    parser = ZhipuIssueParser(
        StubJsonModel(
            {
                "old_sta_name": "OLD",
                "new_sta_name": None,
                "target_skus": ["SKU-A"],
                "reason": "库存只有4件",
                "profile": None,
            }
        )
    )

    draft = parser.parse("OLD 的 SKU-A 只有4件")

    assert draft.profile is SimulationProfile.SUCCESS


def test_issue_parser_accepts_sku_objects_returned_by_zhipu() -> None:
    parser = ZhipuIssueParser(
        StubJsonModel(
            {
                "old_sta_name": "RP260806006-BRAUS-0806海运快-835",
                "new_sta_name": "RP260806006-BRAUS-0806海运快-830",
                "target_skus": [{"sku": "AB2259B00L-B74", "quantity": 4}],
                "reason": "现场未操作，新 STA 已将该 SKU 全部删除",
                "profile": "success",
            }
        )
    )

    draft = parser.parse("AB2259B00L-B74 只有4件，重建新 STA 后已全部删除")

    assert draft.target_skus == ("AB2259B00L-B74",)


def test_issue_parser_repairs_duplicate_sta_labels_from_two_explicit_names() -> None:
    old_sta = "RP260806006-BRAUS-0806海运快-835"
    new_sta = "RP260806006-BRAUS-0806海运快-830"
    parser = ZhipuIssueParser(
        StubJsonModel(
            {
                "old_sta_name": old_sta,
                "new_sta_name": old_sta,
                "target_skus": ["AB2259B00L-B74"],
                "reason": "库存调整",
                "profile": "success",
            }
        )
    )

    draft = parser.parse(f"{old_sta}这任务处理失败，已重新创建 {new_sta}")

    assert draft.old_sta_name == old_sta
    assert draft.new_sta_name == new_sta
