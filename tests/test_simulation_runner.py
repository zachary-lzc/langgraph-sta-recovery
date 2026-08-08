from pathlib import Path

import pytest
from langgraph.checkpoint.memory import MemorySaver

from langgraph_sta_recovery.schemas import (
    RepairMode,
    WarehouseOperationStatus,
    WorkflowStage,
)
from langgraph_sta_recovery.simulation.models import (
    ConfirmedSimulationInput,
    SimulationProfile,
)
from langgraph_sta_recovery.simulation.runner import SimulationRunner
from langgraph_sta_recovery.simulation.store import (
    SimulationCaseNotFoundError,
    SimulationCaseStore,
)


class FakeExplainer:
    def explain(self, plan) -> str:
        return f"模拟方案 {plan.exception_id}，删除 {len(plan.delete_product_ids)} 个商品。"


def make_runner(tmp_path: Path) -> SimulationRunner:
    return SimulationRunner(
        store=SimulationCaseStore(tmp_path),
        checkpointer=MemorySaver(),
        explainer=FakeExplainer(),
        operator="tester",
        max_auto_steps=20,
    )


def case(profile: SimulationProfile = SimulationProfile.SUCCESS) -> ConfirmedSimulationInput:
    return ConfirmedSimulationInput(
        old_sta_name="OLD",
        new_sta_name="NEW",
        target_skus=("SKU-A",),
        reason="remove",
        warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
        profile=profile,
    )


def unknown_full_case() -> ConfirmedSimulationInput:
    return ConfirmedSimulationInput(
        old_sta_name="OLD",
        new_sta_name="NEW",
        target_skus=(),
        reason="创建失败，复用仓库作业结果",
        repair_mode=RepairMode.FULL_STA_MIGRATION,
        warehouse_operation_status=WarehouseOperationStatus.UNKNOWN,
    )


def test_runner_pauses_for_real_approval_then_completes(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)

    started = runner.start(case_input=case(), thread_id="SIM-1")
    before_approval = runner.store.load("SIM-1")
    completed = runner.resume_approval(
        thread_id="SIM-1",
        action="approve",
        approved_by="tester",
    )
    after = runner.store.load("SIM-1")

    assert started.interrupt_kind == "approval"
    assert before_approval.repair_executions == {}
    assert before_approval.published_messages == []
    assert completed.interrupt_kind is None
    assert completed.workflow_stage == WorkflowStage.COMPLETED.value
    assert len(after.repair_executions) == 1
    assert [message.topic for message in after.published_messages] == [
        "sta_upload_packing",
        "upload_sta_delivery",
    ]
    assert after.boxes[0].fba_shipment_id in after.shipment_ids
    assert after.boxes[0].update_weight_flag == 1


def test_runner_streams_node_progress_before_approval(tmp_path: Path) -> None:
    events = []
    runner = make_runner(tmp_path)

    result = runner.start(
        case_input=case(),
        thread_id="SIM-STREAM",
        progress_callback=events.append,
    )

    assert result.interrupt_kind == "approval"
    assert [event.node_name for event in events[:3]] == [
        "normalize_request",
        "validate_request",
        "resolve_sta_context",
    ]
    assert "build_sql_preview" in [event.node_name for event in events]
    assert events[-1].node_name == "request_approval"
    assert events[-1].details["interrupt_kind"] == "approval"


def test_inspect_restores_persisted_approval_interrupt(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    started = runner.start(case_input=case(), thread_id="SIM-INSPECT-PAUSED")

    inspected = runner.inspect("SIM-INSPECT-PAUSED")

    assert started.interrupt_kind == "approval"
    assert inspected.interrupt_kind == "approval"
    assert inspected.interrupt_payload == started.interrupt_payload


def test_progress_callback_failure_does_not_stop_graph(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)

    def fail_callback(event) -> None:
        raise RuntimeError(f"cannot render {event.node_name}")

    result = runner.start(
        case_input=case(),
        thread_id="SIM-STREAM-ERROR",
        progress_callback=fail_callback,
    )

    assert result.interrupt_kind == "approval"
    assert runner.progress_errors
    assert runner.progress_errors[0].startswith("normalize_request: cannot render")


def test_runner_resumes_unknown_full_migration_after_completed_confirmation(
    tmp_path: Path,
) -> None:
    runner = make_runner(tmp_path)
    started = runner.start(
        case_input=unknown_full_case(),
        thread_id="SIM-MANUAL-COMPLETED",
    )

    resumed = runner.resume_manual_intervention(
        thread_id="SIM-MANUAL-COMPLETED",
        action="retry_after_correction",
        warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
    )

    assert started.interrupt_kind == "manual_intervention"
    assert resumed.interrupt_kind == "approval"
    assert resumed.state["warehouse_operation_status"] == "completed"
    assert resumed.state["repair_plan"]["repair_mode"] == "full_sta_migration"
    assert resumed.state["repair_plan"]["delete_product_ids"] == []
    event = next(
        item
        for item in resumed.state["audit_events"]
        if item["event"] == "manual_retry_requested"
    )
    assert event["details"]["operator"] == "tester"


def test_runner_cancels_unknown_case_after_not_started_confirmation(
    tmp_path: Path,
) -> None:
    runner = make_runner(tmp_path)
    runner.start(
        case_input=unknown_full_case(),
        thread_id="SIM-MANUAL-NOT-STARTED",
    )

    result = runner.resume_manual_intervention(
        thread_id="SIM-MANUAL-NOT-STARTED",
        action="retry_after_correction",
        warehouse_operation_status=WarehouseOperationStatus.NOT_STARTED,
    )

    world = runner.store.load("SIM-MANUAL-NOT-STARTED")
    assert result.workflow_stage == "cancelled"
    assert result.interrupt_kind is None
    assert world.repair_executions == {}
    assert world.published_messages == []


def test_runner_rejects_manual_resume_for_missing_thread(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)

    with pytest.raises(SimulationCaseNotFoundError):
        runner.resume_manual_intervention(
            thread_id="SIM-MISSING",
            action="retry_after_correction",
            warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
        )

    assert not runner.store.case_path("SIM-MISSING").exists()


def test_runner_rejects_manual_resume_when_current_interrupt_is_approval(
    tmp_path: Path,
) -> None:
    runner = make_runner(tmp_path)
    runner.start(case_input=unknown_full_case(), thread_id="SIM-WRONG-INTERRUPT")
    runner.resume_manual_intervention(
        thread_id="SIM-WRONG-INTERRUPT",
        action="retry_after_correction",
        warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
    )

    with pytest.raises(RuntimeError, match="expected manual_intervention"):
        runner.resume_manual_intervention(
            thread_id="SIM-WRONG-INTERRUPT",
            action="retry_after_correction",
            warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
        )

    assert runner.inspect("SIM-WRONG-INTERRUPT").interrupt_kind == "approval"


def test_runner_rejects_warehouse_confirmation_for_generic_manual_interrupt(
    tmp_path: Path,
) -> None:
    runner = make_runner(tmp_path)
    runner.start(
        case_input=case(SimulationProfile.DELIVERY_FAILURE),
        thread_id="SIM-GENERIC-MANUAL-REJECT",
    )
    paused = runner.resume_approval(
        thread_id="SIM-GENERIC-MANUAL-REJECT",
        action="approve",
        approved_by="tester",
    )
    assert paused.interrupt_kind == "manual_intervention"
    assert paused.interrupt_payload["reason_code"] is None

    with pytest.raises(RuntimeError, match="expected reason code"):
        runner.resume_manual_intervention(
            thread_id="SIM-GENERIC-MANUAL-REJECT",
            action="retry_after_correction",
            warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
        )

    inspected = runner.inspect("SIM-GENERIC-MANUAL-REJECT")
    assert inspected.interrupt_kind == "manual_intervention"
    assert inspected.state["warehouse_operation_status"] == "completed"


def test_runner_clears_manual_prompt_state_after_termination(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.start(case_input=unknown_full_case(), thread_id="SIM-MANUAL-TERMINATE")

    result = runner.resume_manual_intervention(
        thread_id="SIM-MANUAL-TERMINATE",
        action="terminate",
    )

    assert result.workflow_stage == "cancelled"
    assert result.state["manual_reason_code"] is None
    assert result.state["pending_question"] is None
    assert result.state["error"] is None


def test_full_sta_migration_completes_without_deleting_warehouse_data(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    case_input = ConfirmedSimulationInput(
        old_sta_name="OLD",
        new_sta_name="NEW",
        target_skus=(),
        reason="warehouse work completed; migrate the full STA mapping",
        repair_mode=RepairMode.FULL_STA_MIGRATION,
        warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
    )

    started = runner.start(case_input=case_input, thread_id="SIM-FULL")
    before = runner.store.load("SIM-FULL")
    completed = runner.resume_approval(
        thread_id="SIM-FULL",
        action="approve",
        approved_by="tester",
    )
    after = runner.store.load("SIM-FULL")

    assert started.state["repair_plan"]["delete_product_ids"] == []
    assert started.state["repair_plan"]["delete_detail_ids"] == []
    assert started.state["repair_plan"]["delete_empty_box_ids"] == []
    assert completed.workflow_stage == WorkflowStage.COMPLETED.value
    assert [product.id for product in after.products] == [product.id for product in before.products]
    assert [detail.id for detail in after.picking_details] == [
        detail.id for detail in before.picking_details
    ]
    assert [box.id for box in after.boxes] == [box.id for box in before.boxes]
    assert all(
        product.inbound_plan_id == after.new_sta.inbound_plan_id for product in after.products
    )


def test_rejection_has_no_simulated_side_effects(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.start(case_input=case(), thread_id="SIM-REJECT")

    result = runner.resume_approval(
        thread_id="SIM-REJECT",
        action="reject",
        comment="not approved",
    )
    world = runner.store.load("SIM-REJECT")

    assert result.workflow_stage == WorkflowStage.CANCELLED.value
    assert world.repair_executions == {}
    assert world.published_messages == []


def test_snapshot_change_invalidates_approval_and_pauses_again(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.start(
        case_input=case(SimulationProfile.SNAPSHOT_CHANGE),
        thread_id="SIM-STALE",
    )

    result = runner.resume_approval(
        thread_id="SIM-STALE",
        action="approve",
        approved_by="tester",
    )
    world = runner.store.load("SIM-STALE")

    assert result.interrupt_kind == "approval"
    assert result.state["proposal_version"] == 2
    assert world.snapshot_mutation_applied is True
    assert world.repair_executions == {}


def test_upload_failure_is_republished_then_completes(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.start(case_input=case(SimulationProfile.UPLOAD_RETRY), thread_id="SIM-RETRY")

    result = runner.resume_approval(
        thread_id="SIM-RETRY",
        action="approve",
        approved_by="tester",
    )
    world = runner.store.load("SIM-RETRY")

    assert result.workflow_stage == WorkflowStage.COMPLETED.value
    assert world.upload_publish_count == 2


def test_matching_delay_waits_without_accepting_old_mapping(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.start(
        case_input=case(SimulationProfile.MATCHING_DELAY),
        thread_id="SIM-MATCH",
    )

    result = runner.resume_approval(
        thread_id="SIM-MATCH",
        action="approve",
        approved_by="tester",
    )

    assert result.workflow_stage == WorkflowStage.COMPLETED.value
    assert result.state["matching_check_attempts"] == 2


def test_delivery_retry_limit_stops_for_manual_intervention(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.start(
        case_input=case(SimulationProfile.DELIVERY_FAILURE),
        thread_id="SIM-DELIVERY-FAIL",
    )

    result = runner.resume_approval(
        thread_id="SIM-DELIVERY-FAIL",
        action="approve",
        approved_by="tester",
    )
    world = runner.store.load("SIM-DELIVERY-FAIL")

    assert result.interrupt_kind == "manual_intervention"
    assert result.workflow_stage == WorkflowStage.MANUAL.value
    assert world.delivery_publish_count == 3


def test_runner_rejects_duplicate_thread_id(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    runner.start(case_input=case(), thread_id="SIM-DUPLICATE")

    with pytest.raises(ValueError, match="already exists"):
        runner.start(case_input=case(), thread_id="SIM-DUPLICATE")
