import json
from types import SimpleNamespace

import pytest

from langgraph_sta_recovery.conversation.intake import (
    ProductionIssueParser,
    classify_warehouse_answer,
)
from langgraph_sta_recovery.schemas import RepairMode, WarehouseOperationStatus

USER_TEXT = (
    "RP260806001-IriUS-0806海运慢-645，生成的5个货件数量不一致，需要取消重新创建 "
    "RP260806001-IriUS-0811海运慢-645，已重新创建"
)


class FakeJsonLlm:
    def __init__(self, response: dict, expected_issue: str = USER_TEXT) -> None:
        self.response = response
        self.expected_issue = expected_issue

    def bind(self, **kwargs):
        assert kwargs == {"response_format": {"type": "json_object"}}
        return self

    def invoke(self, prompt: str):
        assert self.expected_issue in prompt
        return SimpleNamespace(content=json.dumps(self.response, ensure_ascii=False))


def test_parser_extracts_full_migration_without_guessing_warehouse_status() -> None:
    llm = FakeJsonLlm(
        {
            "old_sta_name": "RP260806001-IriUS-0806海运慢-645",
            "new_sta_name": "RP260806001-IriUS-0811海运慢-645",
            "target_skus": [],
            "reason": "货件数量不一致，已经取消重新创建",
            "repair_mode": "full_sta_migration",
            "warehouse_operation_status": "unknown",
        }
    )

    draft = ProductionIssueParser(llm).parse(USER_TEXT)

    assert draft.old_sta_name == "RP260806001-IriUS-0806海运慢-645"
    assert draft.new_sta_name == "RP260806001-IriUS-0811海运慢-645"
    assert draft.repair_mode is RepairMode.FULL_STA_MIGRATION
    assert draft.target_skus == ()
    assert draft.warehouse_operation_status is WarehouseOperationStatus.UNKNOWN
    assert draft.missing_fields() == ()


def test_parser_repairs_truncated_sta_names_and_rejects_guessed_warehouse_status() -> None:
    llm = FakeJsonLlm(
        {
            "old_sta_name": "RP260806001-IriUS-0806",
            "new_sta_name": "RP260806001-IriUS-0811",
            "target_skus": [],
            "reason": "货件数量不一致，需要取消重新创建",
            "repair_mode": "full_sta_migration",
            "warehouse_operation_status": "not_started",
        }
    )

    draft = ProductionIssueParser(llm).parse(USER_TEXT)

    assert draft.old_sta_name == "RP260806001-IriUS-0806海运慢-645"
    assert draft.new_sta_name == "RP260806001-IriUS-0811海运慢-645"
    assert draft.warehouse_operation_status is WarehouseOperationStatus.UNKNOWN


@pytest.mark.parametrize(
    ("model_field", "model_value"),
    [
        ("old_sta_name", "RP260806001-IriUS-0811"),
        ("new_sta_name", "IriUS-0811"),
    ],
)
def test_parser_repairs_one_truncated_sta_using_exact_name_from_message(
    model_field: str,
    model_value: str,
) -> None:
    issue = "RP260806001-IriUS-0811海运慢-645"
    response = {
        "old_sta_name": None,
        "new_sta_name": None,
        "target_skus": [],
        "reason": issue,
        "repair_mode": None,
        "warehouse_operation_status": "unknown",
    }
    response[model_field] = model_value
    llm = FakeJsonLlm(response, expected_issue=issue)

    draft = ProductionIssueParser(llm).parse(issue)

    assert getattr(draft, model_field) == issue


def test_parser_discards_extra_model_candidate_when_message_has_one_sta() -> None:
    issue = "RP260806001-IriUS-0811海运慢-645"
    llm = FakeJsonLlm(
        {
            "old_sta_name": issue,
            "new_sta_name": "IriUS-0811",
            "target_skus": [],
            "reason": issue,
            "repair_mode": None,
            "warehouse_operation_status": "unknown",
        },
        expected_issue=issue,
    )

    draft = ProductionIssueParser(llm).parse(issue)

    assert draft.old_sta_name == issue
    assert draft.new_sta_name is None


def test_parser_accepts_sku_objects_but_keeps_only_sku_strings() -> None:
    llm = FakeJsonLlm(
        {
            "old_sta_name": "OLD",
            "new_sta_name": "NEW",
            "target_skus": [{"sku": "SKU-1", "quantity": 4}, {"sku": "SKU-1"}],
            "reason": "库存不足",
            "repair_mode": "remove_skus",
            "warehouse_operation_status": "completed",
        }
    )

    draft = ProductionIssueParser(llm).parse(USER_TEXT)

    assert draft.target_skus == ("SKU-1",)
    assert draft.repair_mode is RepairMode.REMOVE_SKUS


@pytest.mark.parametrize("answer", ["差不多了", "应该好了", "可以了", "没问题"])
def test_ambiguous_warehouse_answer_is_not_completed(answer: str) -> None:
    assert classify_warehouse_answer(answer) is None


@pytest.mark.parametrize("answer", ["已完成", "仓库作业完成了", "已经拣货完成"])
def test_explicit_completed_answers_are_constrained(answer: str) -> None:
    assert classify_warehouse_answer(answer) is WarehouseOperationStatus.COMPLETED


@pytest.mark.parametrize("answer", ["现场还没操作", "仓库尚未开始", "没有拣货"])
def test_explicit_not_started_answers_are_constrained(answer: str) -> None:
    assert classify_warehouse_answer(answer) is WarehouseOperationStatus.NOT_STARTED


@pytest.mark.parametrize("answer", ["取消", "终止案件", "不处理了"])
def test_terminate_answers_are_constrained(answer: str) -> None:
    assert classify_warehouse_answer(answer) == "terminate"
