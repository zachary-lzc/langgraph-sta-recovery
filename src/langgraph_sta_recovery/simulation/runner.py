"""Run the production graph against a persisted synthetic business world."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from langgraph.types import Command

from langgraph_sta_recovery.graph import build_graph
from langgraph_sta_recovery.ports import PlanExplainer
from langgraph_sta_recovery.schemas import (
    ManualReasonCode,
    ProgressStatus,
    WarehouseOperationStatus,
    WorkflowStage,
)
from langgraph_sta_recovery.simulation.adapters import build_simulation_services
from langgraph_sta_recovery.simulation.factory import build_simulation_world
from langgraph_sta_recovery.simulation.models import (
    ConfirmedSimulationInput,
    GraphProgressEvent,
    SimulationEvent,
)
from langgraph_sta_recovery.simulation.store import SimulationCaseStore


class SimulationLoopLimitError(RuntimeError):
    pass


class SimulationResumeError(RuntimeError):
    pass


@dataclass(frozen=True)
class SimulationRunResult:
    thread_id: str
    workflow_stage: str
    interrupt_kind: str | None
    interrupt_payload: dict[str, Any] | None
    state: dict[str, Any]


class SimulationWorldAdvancer:
    """Act as the Java consumers and external systems between Graph wakeups."""

    def __init__(self, store: SimulationCaseStore) -> None:
        self.store = store

    def advance(self, thread_id: str, interrupt_kind: str) -> None:
        if interrupt_kind == "upload_wait":
            self._advance_upload(thread_id)
            return
        if interrupt_kind == "delivery_wait":
            self._advance_delivery(thread_id)
            return
        raise ValueError(f"Cannot automatically advance interrupt: {interrupt_kind}")

    def _advance_upload(self, thread_id: str) -> None:
        world = self.store.load(thread_id)
        world.upload_check_count += 1
        if world.upload_publish_count <= world.behavior.upload_failures_before_success:
            world.upload_status = ProgressStatus.FAILED
            world.upload_error = "Simulated packing upload failure"
            world.timeline.append(
                SimulationEvent(
                    kind="simulated_upload_failed",
                    details={"publish_attempt": world.upload_publish_count},
                )
            )
            self.store.save(world)
            return

        if world.upload_check_count <= world.behavior.upload_pending_checks:
            world.upload_status = ProgressStatus.PENDING
            world.timeline.append(SimulationEvent(kind="simulated_upload_pending"))
            self.store.save(world)
            return

        world.upload_status = ProgressStatus.SUCCEEDED
        world.upload_error = None
        shipment_id = f"SIM-NEW-SHIPMENT-{thread_id}"
        world.shipment_ids = {shipment_id}
        if world.matching_check_count < world.behavior.matching_pending_checks:
            world.matching_check_count += 1
            world.timeline.append(SimulationEvent(kind="simulated_matching_pending"))
        else:
            world.boxes = [
                box.model_copy(
                    update={
                        "fba_shipment_id": shipment_id,
                        "fba_box_id": f"SIM-NEW-FBA-BOX-{box.id}",
                        "fba_box_packing_id": f"SIM-NEW-PACKING-{box.id}",
                        "fba_shipment_box_no": f"SIM-NEW-BOX-NAME-{box.id}",
                    }
                )
                for box in world.boxes
            ]
            world.timeline.append(
                SimulationEvent(
                    kind="simulated_shipment_matching_completed",
                    details={"shipment_id": shipment_id},
                )
            )
        self.store.save(world)

    def _advance_delivery(self, thread_id: str) -> None:
        world = self.store.load(thread_id)
        world.delivery_check_count += 1
        if world.delivery_publish_count <= world.behavior.delivery_failures_before_success:
            world.delivery_status = ProgressStatus.FAILED
            world.timeline.append(
                SimulationEvent(
                    kind="simulated_delivery_failed",
                    details={"publish_attempt": world.delivery_publish_count},
                )
            )
            self.store.save(world)
            return

        if world.delivery_check_count <= world.behavior.delivery_pending_checks:
            world.delivery_status = ProgressStatus.PENDING
            world.timeline.append(SimulationEvent(kind="simulated_delivery_pending"))
            self.store.save(world)
            return

        world.delivery_status = ProgressStatus.SUCCEEDED
        world.boxes = [box.model_copy(update={"update_weight_flag": 1}) for box in world.boxes]
        world.timeline.append(SimulationEvent(kind="simulated_delivery_completed"))
        self.store.save(world)


class SimulationRunner:
    """Start and resume production-shaped graphs in an isolated local runtime."""

    def __init__(
        self,
        *,
        store: SimulationCaseStore,
        checkpointer: Any,
        explainer: PlanExplainer,
        operator: str,
        max_auto_steps: int = 20,
        max_recovery_attempts: int = 3,
    ) -> None:
        self.store = store
        self.checkpointer = checkpointer
        self.explainer = explainer
        self.operator = operator
        self.max_auto_steps = max_auto_steps
        self.max_recovery_attempts = max_recovery_attempts
        self.advancer = SimulationWorldAdvancer(store)
        self.progress_errors: list[str] = []

    def start(
        self,
        *,
        case_input: ConfirmedSimulationInput,
        thread_id: str,
        progress_callback: Callable[[GraphProgressEvent], None] | None = None,
    ) -> SimulationRunResult:
        if self.store.case_path(thread_id).exists():
            raise ValueError(f"Simulation case already exists: {thread_id}")
        world = build_simulation_world(thread_id=thread_id, case_input=case_input)
        self.store.save(world)
        graph = self._graph(thread_id)
        result = self._invoke_streaming(
            graph,
            {
                "exception_id": thread_id,
                "tenant_id": "simulation",
                "submitted_by": self.operator,
                "old_sta_name": case_input.old_sta_name,
                "new_sta_name": case_input.new_sta_name,
                "target_skus": list(case_input.target_skus),
                "repair_mode": case_input.repair_mode.value,
                "warehouse_operation_status": case_input.warehouse_operation_status.value,
                "reason": case_input.reason,
                "messages": [],
                "audit_events": [],
            },
            config=self._config(thread_id),
            progress_callback=progress_callback,
        )
        return self._summarize(thread_id, result)

    def resume_approval(
        self,
        *,
        thread_id: str,
        action: str,
        approved_by: str | None = None,
        comment: str = "",
        progress_callback: Callable[[GraphProgressEvent], None] | None = None,
    ) -> SimulationRunResult:
        payload: dict[str, Any] = {"action": action, "comment": comment}
        if approved_by:
            payload["approved_by"] = approved_by
        result = self._invoke_streaming(
            self._graph(thread_id),
            Command(resume=payload),
            config=self._config(thread_id),
            progress_callback=progress_callback,
        )
        return self._auto_drive(thread_id, result, progress_callback=progress_callback)

    def resume_manual_intervention(
        self,
        *,
        thread_id: str,
        action: str,
        warehouse_operation_status: WarehouseOperationStatus | None = None,
        progress_callback: Callable[[GraphProgressEvent], None] | None = None,
    ) -> SimulationRunResult:
        graph = self._require_warehouse_confirmation_interrupt(thread_id)
        payload: dict[str, Any] = {"action": action, "operator": self.operator}
        if warehouse_operation_status is not None:
            payload["warehouse_operation_status"] = warehouse_operation_status.value
        result = self._invoke_streaming(
            graph,
            Command(resume=payload),
            config=self._config(thread_id),
            progress_callback=progress_callback,
        )
        return self._auto_drive(
            thread_id,
            result,
            progress_callback=progress_callback,
        )

    def _require_warehouse_confirmation_interrupt(self, thread_id: str):
        self.store.load(thread_id)
        graph = self._graph(thread_id)
        snapshot = _state_snapshot_result(graph.get_state(self._config(thread_id)))
        kind, payload = _interrupt_details(snapshot)
        if kind != "manual_intervention":
            raise SimulationResumeError(
                "Cannot resume warehouse confirmation: expected manual_intervention "
                f"interrupt, found {kind or 'none'}"
            )
        expected_reason = (
            ManualReasonCode.WAREHOUSE_STATUS_CONFIRMATION_REQUIRED.value
        )
        actual_reason = (payload or {}).get("reason_code")
        if actual_reason != expected_reason:
            raise SimulationResumeError(
                "Cannot resume warehouse confirmation: expected reason code "
                f"{expected_reason}, found {actual_reason or 'none'}"
            )
        return graph

    def inspect(self, thread_id: str) -> SimulationRunResult:
        snapshot = self._graph(thread_id).get_state(self._config(thread_id))
        return self._summarize(thread_id, _state_snapshot_result(snapshot))

    def _auto_drive(
        self,
        thread_id: str,
        result: dict[str, Any],
        *,
        progress_callback: Callable[[GraphProgressEvent], None] | None,
    ) -> SimulationRunResult:
        for _ in range(self.max_auto_steps):
            kind, _payload = _interrupt_details(result)
            if kind not in {"upload_wait", "delivery_wait"}:
                return self._summarize(thread_id, result)
            self.advancer.advance(thread_id, kind)
            result = self._invoke_streaming(
                self._graph(thread_id),
                Command(resume={"action": "check"}),
                config=self._config(thread_id),
                progress_callback=progress_callback,
            )
        raise SimulationLoopLimitError(
            f"Simulation {thread_id} exceeded {self.max_auto_steps} automatic wakeups"
        )

    def _graph(self, thread_id: str):
        services = build_simulation_services(self.store, thread_id, self.explainer)
        return build_graph(
            services=services,
            checkpointer=self.checkpointer,
            max_recovery_attempts=self.max_recovery_attempts,
        )

    def _invoke_streaming(
        self,
        graph,
        graph_input: Any,
        *,
        config: dict[str, dict[str, str]],
        progress_callback: Callable[[GraphProgressEvent], None] | None,
    ) -> dict[str, Any]:
        interrupts: Any = None
        for chunk in graph.stream(graph_input, config=config, stream_mode="updates"):
            for node_name, update in chunk.items():
                if node_name == "__interrupt__":
                    interrupts = update
                    self._publish_progress(
                        progress_callback,
                        _interrupt_progress_event(update),
                    )
                    continue
                self._publish_progress(
                    progress_callback,
                    _node_progress_event(node_name, update),
                )
        result = _state_snapshot_result(graph.get_state(config))
        if interrupts:
            result["__interrupt__"] = interrupts
        return result

    def _publish_progress(
        self,
        callback: Callable[[GraphProgressEvent], None] | None,
        event: GraphProgressEvent,
    ) -> None:
        if callback is None:
            return
        try:
            callback(event)
        except Exception as exc:
            self.progress_errors.append(f"{event.node_name}: {exc}")

    @staticmethod
    def _config(thread_id: str) -> dict[str, dict[str, str]]:
        return {"configurable": {"thread_id": thread_id}}

    @staticmethod
    def _summarize(thread_id: str, result: dict[str, Any]) -> SimulationRunResult:
        kind, payload = _interrupt_details(result)
        state = {key: value for key, value in result.items() if key != "__interrupt__"}
        stage = str(state.get("workflow_stage") or WorkflowStage.INTAKE.value)
        return SimulationRunResult(
            thread_id=thread_id,
            workflow_stage=stage,
            interrupt_kind=kind,
            interrupt_payload=payload,
            state=state,
        )


def _interrupt_details(result: dict[str, Any]) -> tuple[str | None, dict[str, Any] | None]:
    interrupts = result.get("__interrupt__") or ()
    if not interrupts:
        return None, None
    payload = interrupts[0].value
    if not isinstance(payload, dict):
        return None, None
    return str(payload.get("kind") or "") or None, payload


def _state_snapshot_result(snapshot: Any) -> dict[str, Any]:
    result = dict(snapshot.values)
    interrupts = tuple(
        interrupt
        for task in snapshot.tasks
        for interrupt in getattr(task, "interrupts", ())
    )
    if interrupts:
        result["__interrupt__"] = interrupts
    return result


_NODE_MESSAGES = {
    "normalize_request": "输入已标准化",
    "validate_request": "输入校验完成",
    "resolve_sta_context": "已解析旧 STA 与新 STA",
    "collect_repair_evidence": "本地业务数据已收集",
    "check_business_eligibility": "业务资格校验完成",
    "build_removal_plan": "确定性修复方案已生成",
    "build_sql_preview": "SQL 审批视图已生成",
    "explain_repair_plan": "方案说明已生成",
    "validate_repair_plan": "方案与 SQL 一致性校验完成",
    "refresh_and_compare_snapshot": "审批后快照复验完成",
    "execute_repair_transaction": "模拟修复事务已完成",
    "verify_repair_result": "修复结果校验完成",
    "trigger_upload_recovery": "已触发装箱上传恢复",
    "wait_for_upload": "等待装箱上传结果",
    "check_upload_progress": "装箱上传状态已检查",
    "check_new_fba_matching": "新 shipment 匹配已检查",
    "evaluate_upload_recovery": "装箱上传恢复结果已评估",
    "trigger_delivery_recovery": "已触发配送服务恢复",
    "wait_for_delivery": "等待配送服务结果",
    "check_delivery_progress": "配送服务状态已检查",
    "evaluate_delivery_recovery": "配送恢复结果已评估",
    "complete_recovery": "异常恢复已完成",
    "cancel_recovery": "异常恢复已取消",
}


def _node_progress_event(node_name: str, update: Any) -> GraphProgressEvent:
    payload = update if isinstance(update, dict) else {}
    details: dict[str, Any] = {}
    if payload.get("proposal_version") is not None:
        details["proposal_version"] = payload["proposal_version"]
    plan = payload.get("repair_plan")
    if isinstance(plan, dict):
        details.update(
            {
                "delete_products": len(plan.get("delete_product_ids") or ()),
                "retained_products": len(plan.get("retained_product_ids") or ()),
                "reset_boxes": len(plan.get("reset_box_ids") or ()),
            }
        )
    preview = payload.get("sql_preview")
    if isinstance(preview, dict):
        details["statement_count"] = preview.get("statement_count")
    validation = payload.get("validation_result")
    if isinstance(validation, dict):
        details["valid"] = validation.get("valid")
    if payload.get("error"):
        details["error"] = str(payload["error"])
    return GraphProgressEvent(
        node_name=node_name,
        stage=str(payload.get("workflow_stage") or ""),
        message=_NODE_MESSAGES.get(node_name, "Node 执行完成"),
        details=details,
    )


def _interrupt_progress_event(interrupts: Any) -> GraphProgressEvent:
    payload: dict[str, Any] = {}
    if interrupts:
        value = getattr(interrupts[0], "value", None)
        if isinstance(value, dict):
            payload = value
    kind = str(payload.get("kind") or "unknown")
    node_name = {
        "approval": "request_approval",
        "manual_intervention": "request_manual_intervention",
        "upload_wait": "wait_for_upload",
        "delivery_wait": "wait_for_delivery",
    }.get(kind, "interrupt")
    return GraphProgressEvent(
        node_name=node_name,
        stage=str(payload.get("stage") or ""),
        message=f"流程暂停：{kind}",
        details={"interrupt_kind": kind},
    )
