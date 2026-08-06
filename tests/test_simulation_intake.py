from langgraph_sta_recovery.simulation.intake import ZhipuIssueParser
from langgraph_sta_recovery.simulation.models import (
    ConfirmedSimulationInput,
    SimulationIntakeDraft,
    SimulationProfile,
)


class StubStructuredModel:
    def __init__(self, payload: dict) -> None:
        self.payload = payload
        self.schema = None
        self.prompts: list[str] = []

    def with_structured_output(self, schema):
        self.schema = schema
        return self

    def invoke(self, prompt: str):
        self.prompts.append(prompt)
        return self.schema.model_validate(self.payload)


def test_issue_parser_keeps_missing_business_fields_empty() -> None:
    llm = StubStructuredModel(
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
    assert "不得猜测" in llm.prompts[0]
    assert "旧单 OLD" in llm.prompts[0]


def test_issue_parser_maps_explicit_retry_scenario() -> None:
    parser = ZhipuIssueParser(
        StubStructuredModel(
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
