import json
from types import SimpleNamespace

from langgraph_sta_recovery.schemas import RepairMode, WarehouseOperationStatus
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
            "warehouse_operation_status": "completed",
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
                "warehouse_operation_status": "completed",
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
        warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
        profile=SimulationProfile.UPLOAD_RETRY,
    )


def test_draft_reports_every_required_missing_field_in_prompt_order() -> None:
    draft = SimulationIntakeDraft()

    assert draft.missing_fields() == (
        "old_sta_name",
        "new_sta_name",
        "repair_mode",
        "warehouse_operation_status",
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


def test_confirmed_input_defaults_warehouse_status_to_unknown() -> None:
    confirmed = ConfirmedSimulationInput(
        old_sta_name="OLD",
        new_sta_name="NEW",
        target_skus=("SKU-A",),
        reason="商品异常",
    )

    assert confirmed.warehouse_operation_status is WarehouseOperationStatus.UNKNOWN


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


def test_issue_parser_recognizes_completed_full_sta_migration() -> None:
    old_sta = "RP260803001-NEBUS-0830空运快线-178"
    new_sta = "RP260803001-NEBUS-0806空运快线-178"
    parser = ZhipuIssueParser(
        StubJsonModel(
            {
                "old_sta_name": None,
                "new_sta_name": None,
                "target_skus": [],
                "reason": "创建失败，需要新建任务，已经拣货完成",
                "repair_mode": None,
                "warehouse_operation_status": None,
                "profile": "success",
            }
        )
    )

    draft = parser.parse(
        f"{old_sta} 创建失败，已重建 {new_sta}，无 SKU 整体替换即可，已经拣货完成"
    )
    confirmed = draft.to_confirmed()

    assert confirmed.old_sta_name == old_sta
    assert confirmed.new_sta_name == new_sta
    assert confirmed.repair_mode is RepairMode.FULL_STA_MIGRATION
    assert confirmed.warehouse_operation_status is WarehouseOperationStatus.COMPLETED
    assert confirmed.target_skus == ()


def test_negated_full_migration_does_not_override_sku_removal() -> None:
    parser = ZhipuIssueParser(
        StubJsonModel(
            {
                "old_sta_name": "OLD",
                "new_sta_name": "NEW",
                "target_skus": ["SKU-A"],
                "reason": "删除异常商品",
                "repair_mode": "remove_skus",
                "warehouse_operation_status": "completed",
                "profile": "success",
            }
        )
    )

    draft = parser.parse("删除 SKU-A，不是整体迁移，已经拣货完成")

    assert draft.repair_mode is RepairMode.REMOVE_SKUS
    assert draft.target_skus == ("SKU-A",)


def test_no_need_for_full_migration_does_not_override_sku_removal() -> None:
    parser = ZhipuIssueParser(
        StubJsonModel(
            {
                "old_sta_name": "OLD",
                "new_sta_name": "NEW",
                "target_skus": ["SKU-A"],
                "reason": "删除异常商品",
                "repair_mode": "remove_skus",
                "warehouse_operation_status": "completed",
                "profile": "success",
            }
        )
    )

    draft = parser.parse("删除 SKU-A，不需要整体迁移，已经拣货完成")

    assert draft.repair_mode is RepairMode.REMOVE_SKUS
    assert draft.target_skus == ("SKU-A",)


def test_unfinished_picking_overrides_model_completed_status_to_unknown() -> None:
    parser = ZhipuIssueParser(
        StubJsonModel(
            {
                "old_sta_name": "OLD",
                "new_sta_name": "NEW",
                "target_skus": [],
                "reason": "整体迁移但作业状态冲突",
                "repair_mode": "full_sta_migration",
                "warehouse_operation_status": "completed",
                "profile": "success",
            }
        )
    )

    draft = parser.parse("整体迁移，但仓库未完成拣货")

    assert draft.warehouse_operation_status is WarehouseOperationStatus.UNKNOWN


def test_failed_to_finish_picking_overrides_model_completed_status_to_unknown() -> None:
    parser = ZhipuIssueParser(
        StubJsonModel(
            {
                "old_sta_name": "OLD",
                "new_sta_name": "NEW",
                "target_skus": [],
                "reason": "作业状态冲突",
                "repair_mode": "full_sta_migration",
                "warehouse_operation_status": "completed",
                "profile": "success",
            }
        )
    )

    draft = parser.parse("整体迁移，但仓库未能完成拣货")

    assert draft.warehouse_operation_status is WarehouseOperationStatus.UNKNOWN


def test_colloquial_negations_do_not_create_full_completed_case() -> None:
    parser = ZhipuIssueParser(
        StubJsonModel(
            {
                "old_sta_name": "OLD",
                "new_sta_name": "NEW",
                "target_skus": ["SKU-A"],
                "reason": "删除异常商品",
                "repair_mode": "remove_skus",
                "warehouse_operation_status": "completed",
                "profile": "success",
            }
        )
    )

    draft = parser.parse("删除 SKU-A，不用整体迁移，仓库还没完成拣货")

    assert draft.repair_mode is RepairMode.REMOVE_SKUS
    assert draft.target_skus == ("SKU-A",)
    assert draft.warehouse_operation_status is WarehouseOperationStatus.UNKNOWN
