import pytest
from langgraph.types import Command

import langgraph_sta_recovery.nodes.planning as planning_module
from langgraph_sta_recovery.graph import build_graph
from langgraph_sta_recovery.nodes.planning import validate_repair_plan
from langgraph_sta_recovery.schemas import RepairMode, WarehouseOperationStatus


def test_graph_pauses_before_database_write(fakes, valid_input, config) -> None:
    graph = build_graph(services=fakes.services)

    paused = graph.invoke(valid_input, config=config)

    assert paused["__interrupt__"][0].value["kind"] == "approval"
    assert paused["repair_plan"]["delete_product_ids"] == [101]
    assert "removal_plan_built" in [event["event"] for event in paused["audit_events"]]
    assert fakes.repair.calls == []
    assert fakes.publisher.upload_messages == []


def test_approval_contains_sql_preview_matching_plan(fakes, valid_input, config) -> None:
    graph = build_graph(services=fakes.services)

    paused = graph.invoke(valid_input, config=config)

    payload = paused["__interrupt__"][0].value
    preview = payload["sql_preview"]
    plan = payload["repair_plan"]
    assert preview["snapshot_hash"] == payload["snapshot_hash"]
    assert preview["proposal_version"] == payload["proposal_version"]
    assert preview["affected_ids"]["delete_product_ids"] == plan["delete_product_ids"]
    assert preview["affected_ids"]["retained_product_ids"] == plan["retained_product_ids"]
    assert "DELETE FROM sta_shipments_plan_product" in preview["expanded_sql"]
    assert fakes.repair.calls == []


def test_plan_validation_rejects_tampered_expanded_sql(fakes, valid_input, config) -> None:
    graph = build_graph(services=fakes.services)
    paused = graph.invoke(valid_input, config=config)
    tampered_preview = {
        **paused["sql_preview"],
        "expanded_sql": paused["sql_preview"]["expanded_sql"]
        + "\nDELETE FROM sta_shipments_plan_product;",
    }

    validation = validate_repair_plan({**paused, "sql_preview": tampered_preview})

    assert validation["validation_result"]["valid"] is False
    assert "SQL preview content differs" in validation["error"]


def test_completed_full_sta_migration_pauses_with_no_deletions(
    fakes,
    valid_input,
    config,
) -> None:
    fakes.query.snapshot = fakes.query.snapshot.model_copy(
        update={"target_products": (), "target_details": (), "empty_box_ids": ()}
    )
    full_input = {
        **valid_input,
        "target_skus": [],
        "repair_mode": RepairMode.FULL_STA_MIGRATION.value,
        "warehouse_operation_status": WarehouseOperationStatus.COMPLETED.value,
    }
    graph = build_graph(services=fakes.services)

    paused = graph.invoke(full_input, config=config)

    assert paused["__interrupt__"][0].value["kind"] == "approval"
    assert paused["repair_plan"]["repair_mode"] == RepairMode.FULL_STA_MIGRATION.value
    assert paused["repair_plan"]["delete_product_ids"] == []
    assert paused["repair_plan"]["delete_detail_ids"] == []
    assert paused["repair_plan"]["delete_empty_box_ids"] == []
    assert paused["repair_plan"]["retained_product_ids"] == [101, 102]
    assert paused["repair_plan"]["reset_box_ids"] == [301, 302]
    assert "DELETE FROM" not in paused["sql_preview"]["expanded_sql"]
    assert "full_sta_migration_plan_built" in [
        event["event"] for event in paused["audit_events"]
    ]


def test_not_started_warehouse_case_uses_standard_rebuild_without_approval(
    fakes,
    valid_input,
    config,
) -> None:
    graph = build_graph(services=fakes.services)
    not_started_input = {
        **valid_input,
        "warehouse_operation_status": WarehouseOperationStatus.NOT_STARTED.value,
    }

    final = graph.invoke(not_started_input, config=config)

    assert "__interrupt__" not in final
    assert final["workflow_stage"] == "cancelled"
    assert fakes.query.snapshot_calls == 0
    assert fakes.repair.calls == []
    assert fakes.publisher.upload_messages == []


def test_unknown_warehouse_status_pauses_before_external_reads(
    fakes,
    valid_input,
    config,
) -> None:
    graph = build_graph(services=fakes.services)
    unknown_input = {
        **valid_input,
        "warehouse_operation_status": WarehouseOperationStatus.UNKNOWN.value,
    }

    paused = graph.invoke(unknown_input, config=config)

    interrupt_value = paused["__interrupt__"][0].value
    assert interrupt_value["kind"] == "manual_intervention"
    assert "确认仓库是否已经完成作业" in interrupt_value["question"]
    assert fakes.query.old_sta_calls == 0
    assert fakes.query.snapshot_calls == 0
    assert fakes.lingxing.find_calls == 0
    assert fakes.repair.calls == []


def test_unknown_warehouse_status_interrupt_has_stable_reason_code(
    fakes,
    valid_input,
    config,
) -> None:
    graph = build_graph(services=fakes.services)

    paused = graph.invoke(
        {
            **valid_input,
            "repair_mode": RepairMode.FULL_STA_MIGRATION.value,
            "target_skus": [],
            "warehouse_operation_status": WarehouseOperationStatus.UNKNOWN.value,
        },
        config=config,
    )

    payload = paused["__interrupt__"][0].value
    assert payload["kind"] == "manual_intervention"
    assert payload["reason_code"] == (
        "warehouse_operation_status_confirmation_required"
    )
    assert "复用现有拣货和装箱数据" in payload["question"]


def test_manual_completed_confirmation_is_audited_and_reaches_approval(
    fakes,
    valid_input,
    config,
) -> None:
    fakes.query.snapshot = fakes.query.snapshot.model_copy(
        update={"target_products": (), "target_details": (), "empty_box_ids": ()}
    )
    graph = build_graph(services=fakes.services)
    graph.invoke(
        {
            **valid_input,
            "repair_mode": RepairMode.FULL_STA_MIGRATION.value,
            "target_skus": [],
            "warehouse_operation_status": WarehouseOperationStatus.UNKNOWN.value,
        },
        config=config,
    )

    paused = graph.invoke(
        Command(
            resume={
                "action": "retry_after_correction",
                "warehouse_operation_status": WarehouseOperationStatus.COMPLETED.value,
                "operator": "warehouse-reviewer",
            }
        ),
        config=config,
    )

    assert paused["__interrupt__"][0].value["kind"] == "approval"
    assert paused["warehouse_operation_status"] == "completed"
    event = next(
        item
        for item in paused["audit_events"]
        if item["event"] == "manual_retry_requested"
    )
    assert event["details"] == {
        "action": "retry_after_correction",
        "operator": "warehouse-reviewer",
        "previous_warehouse_operation_status": "unknown",
        "confirmed_warehouse_operation_status": "completed",
    }


def test_unknown_warehouse_status_can_resume_after_operator_confirms_completed(
    fakes,
    valid_input,
    config,
) -> None:
    graph = build_graph(services=fakes.services)
    graph.invoke(
        {
            **valid_input,
            "warehouse_operation_status": WarehouseOperationStatus.UNKNOWN.value,
        },
        config=config,
    )

    paused = graph.invoke(
        Command(
            resume={
                "action": "retry_after_correction",
                "warehouse_operation_status": WarehouseOperationStatus.COMPLETED.value,
                "operator": "warehouse-reviewer",
            }
        ),
        config=config,
    )

    assert paused["__interrupt__"][0].value["kind"] == "approval"
    assert fakes.query.old_sta_calls == 1
    assert fakes.lingxing.find_calls == 1
    assert fakes.query.snapshot_calls == 1


def test_warehouse_confirmation_retry_requires_status(
    fakes,
    valid_input,
    config,
) -> None:
    graph = build_graph(services=fakes.services)
    graph.invoke(
        {
            **valid_input,
            "warehouse_operation_status": WarehouseOperationStatus.UNKNOWN.value,
        },
        config=config,
    )

    with pytest.raises(ValueError, match="warehouse_operation_status is required"):
        graph.invoke(
            Command(
                resume={
                    "action": "retry_after_correction",
                    "operator": "warehouse-reviewer",
                }
            ),
            config=config,
        )


def test_generic_manual_intervention_rejects_warehouse_status_correction(
    monkeypatch,
    fakes,
    valid_input,
    config,
) -> None:
    def fail_preview(plan):
        raise ValueError("preview unavailable")

    monkeypatch.setattr(planning_module, "build_sql_preview", fail_preview)
    graph = build_graph(services=fakes.services)
    paused = graph.invoke(valid_input, config=config)
    assert paused["__interrupt__"][0].value["reason_code"] is None

    with pytest.raises(
        ValueError,
        match="warehouse_operation_status is only accepted",
    ):
        graph.invoke(
            Command(
                resume={
                    "action": "retry_after_correction",
                    "warehouse_operation_status": WarehouseOperationStatus.COMPLETED.value,
                    "operator": "warehouse-reviewer",
                }
            ),
            config=config,
        )


def test_rejected_plan_never_writes(fakes, valid_input, config) -> None:
    graph = build_graph(services=fakes.services)
    graph.invoke(valid_input, config=config)

    final = graph.invoke(
        Command(resume={"action": "reject", "comment": "Need investigation"}),
        config=config,
    )

    assert final["workflow_stage"] == "cancelled"
    assert final["approval_status"] == "rejected"
    assert fakes.repair.calls == []


def test_approved_plan_executes_once_then_pauses_for_upload(fakes, valid_input, config) -> None:
    graph = build_graph(services=fakes.services)
    graph.invoke(valid_input, config=config)

    paused = graph.invoke(
        Command(resume={"action": "approve", "approved_by": "reviewer"}),
        config=config,
    )

    assert paused["__interrupt__"][0].value["kind"] == "upload_wait"
    assert fakes.repair.calls == ["EX-1:1:repair"]
    assert len(fakes.publisher.upload_messages) == 1


def test_changed_snapshot_invalidates_approval(fakes, valid_input, config) -> None:
    changed_product = fakes.query.snapshot.target_products[0].model_copy(
        update={"shipment_plan_quantity": 99}
    )
    fakes.query.next_snapshot = fakes.query.snapshot.model_copy(
        update={
            "products": (changed_product, fakes.query.snapshot.products[1]),
            "target_products": (changed_product,),
        }
    )
    graph = build_graph(services=fakes.services)
    graph.invoke(valid_input, config=config)

    paused = graph.invoke(
        Command(resume={"action": "approve", "approved_by": "reviewer"}),
        config=config,
    )

    assert paused["__interrupt__"][0].value["kind"] == "approval"
    assert paused["proposal_version"] == 2
    assert paused["sql_preview"]["proposal_version"] == 2
    assert paused["sql_preview"]["snapshot_hash"] == paused["snapshot_hash"]
    assert fakes.repair.calls == []


def test_sql_preview_failure_stops_for_manual_intervention(
    monkeypatch,
    fakes,
    valid_input,
    config,
) -> None:
    def fail_preview(plan):
        raise ValueError("preview unavailable")

    monkeypatch.setattr(planning_module, "build_sql_preview", fail_preview)
    graph = build_graph(services=fakes.services)

    paused = graph.invoke(valid_input, config=config)

    interrupt_value = paused["__interrupt__"][0].value
    assert interrupt_value["kind"] == "manual_intervention"
    assert "preview unavailable" in interrupt_value["question"]
    assert fakes.repair.calls == []
