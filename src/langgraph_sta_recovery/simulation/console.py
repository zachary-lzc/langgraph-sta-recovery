"""Long-running interactive console for production-isolated STA exercises."""

import json
from collections.abc import Callable
from datetime import datetime
from typing import Any
from uuid import uuid4

from langgraph_sta_recovery.model import ZhipuPlanExplainer, build_zhipu_chat_model
from langgraph_sta_recovery.runtime import open_sqlite_checkpointer
from langgraph_sta_recovery.schemas import (
    ManualReasonCode,
    RepairMode,
    WarehouseOperationStatus,
)
from langgraph_sta_recovery.simulation.config import SimulationSettings
from langgraph_sta_recovery.simulation.intake import ZhipuIssueParser
from langgraph_sta_recovery.simulation.models import (
    ConfirmedSimulationInput,
    GraphProgressEvent,
    SimulationIntakeDraft,
)
from langgraph_sta_recovery.simulation.runner import SimulationRunner, SimulationRunResult
from langgraph_sta_recovery.simulation.store import SimulationCaseNotFoundError, SimulationCaseStore

FIELD_PROMPTS = {
    "old_sta_name": "请输入旧 STA：",
    "new_sta_name": "请输入新 STA：",
    "repair_mode": "请输入修复类型 [full/remove]：",
    "target_skus": "请输入目标 SKU，多个值用逗号分隔：",
    "warehouse_operation_status": "请输入仓库作业状态 [completed/not_started/unknown]：",
    "reason": "请输入异常原因：",
}


def _console_output(message: str) -> None:
    print(message, flush=True)


class SimulationConsole:
    """A synchronous REPL with injectable I/O for deterministic testing."""

    def __init__(
        self,
        *,
        parser: Any,
        runner: SimulationRunner,
        input_fn: Callable[[str], str] = input,
        output_fn: Callable[[str], None] = _console_output,
        thread_id_factory: Callable[[], str] | None = None,
    ) -> None:
        self.parser = parser
        self.runner = runner
        self.input_fn = input_fn
        self.output_fn = output_fn
        self.thread_id_factory = thread_id_factory or _new_thread_id

    def run(self) -> None:
        self._write_banner()
        while True:
            try:
                text = self.input_fn("\n请输入异常问题（/help 查看命令）：\n> ").strip()
            except (EOFError, KeyboardInterrupt):
                self.output_fn("\n已退出 STA 异常演练系统。")
                return
            if not text:
                continue
            if text == "/exit":
                self.output_fn("已退出 STA 异常演练系统。")
                return
            if text.startswith("/"):
                self._handle_command(text)
                continue
            self._handle_issue(text)

    def _handle_issue(self, issue: str) -> None:
        self.output_fn("\n[SIMULATION] 正在使用智谱整理异常输入……")
        try:
            draft = self.parser.parse(issue)
            draft = self._fill_missing_fields(draft)
            confirmed = draft.to_confirmed()
        except Exception as exc:
            self.output_fn(f"输入整理失败：{exc}")
            return
        self._render_confirmed_input(confirmed)
        if self.input_fn("确认以上输入？[yes/no] ").strip().lower() not in {"yes", "y"}:
            self.output_fn("已取消本次输入，未创建案件。")
            return

        thread_id = self.thread_id_factory()
        try:
            result = self.runner.start(
                case_input=confirmed,
                thread_id=thread_id,
                progress_callback=self._render_progress,
            )
        except Exception as exc:
            self.output_fn(f"案件启动失败：{exc}")
            return
        self._render_result(result)
        self._interrupt_loop(result)

    def _fill_missing_fields(self, draft: SimulationIntakeDraft) -> SimulationIntakeDraft:
        values = draft.model_dump(mode="python")
        while True:
            current = SimulationIntakeDraft.model_validate(values)
            missing = current.missing_fields()
            if not missing:
                return current
            field = missing[0]
            entered = self.input_fn(FIELD_PROMPTS[field]).strip()
            if field == "target_skus":
                entered = entered.replace("，", ",")
                values[field] = tuple(part.strip() for part in entered.split(",") if part.strip())
            elif field == "repair_mode":
                repair_mode = _parse_repair_mode(entered)
                values[field] = repair_mode
                if repair_mode == RepairMode.FULL_STA_MIGRATION.value:
                    values["target_skus"] = ()
            elif field == "warehouse_operation_status":
                values[field] = _parse_operation_status(entered)
            else:
                values[field] = entered

    def _interrupt_loop(self, result: SimulationRunResult) -> None:
        while result.interrupt_kind is not None:
            if result.interrupt_kind == "approval":
                action = self.input_fn("审批操作 [approve/revise/reject]：").strip().lower()
                if action not in {"approve", "revise", "reject"}:
                    self.output_fn("无效审批操作，请输入 approve、revise 或 reject。")
                    continue
                try:
                    result = self.runner.resume_approval(
                        thread_id=result.thread_id,
                        action=action,
                        approved_by=self.runner.operator if action == "approve" else None,
                        progress_callback=self._render_progress,
                    )
                except Exception as exc:
                    self.output_fn(f"案件恢复失败：{exc}")
                    return
                self._render_result(result)
                continue

            payload = result.interrupt_payload or {}
            if payload.get("reason_code") != (
                ManualReasonCode.WAREHOUSE_STATUS_CONFIRMATION_REQUIRED.value
            ):
                question = payload.get("question") or result.state.get("error")
                self.output_fn(f"案件已停止并等待人工处理：{question}")
                return

            entered = self.input_fn(
                "确认仓库状态 [completed/not_started/cancel]："
            ).strip()
            normalized = entered.lower().replace(" ", "")
            if normalized in {"cancel", "取消"}:
                action = "terminate"
                status = None
            else:
                parsed = _parse_operation_status(entered)
                if parsed not in {
                    WarehouseOperationStatus.COMPLETED.value,
                    WarehouseOperationStatus.NOT_STARTED.value,
                }:
                    self.output_fn(
                        "无效仓库状态，请输入 completed、not_started 或 cancel。"
                    )
                    continue
                action = "retry_after_correction"
                status = WarehouseOperationStatus(parsed)
            try:
                result = self.runner.resume_manual_intervention(
                    thread_id=result.thread_id,
                    action=action,
                    warehouse_operation_status=status,
                    progress_callback=self._render_progress,
                )
            except Exception as exc:
                self.output_fn(f"案件恢复失败：{exc}")
                return
            self._render_result(result)

    def _handle_command(self, command: str) -> None:
        if command == "/help":
            self.output_fn(
                "/help 查看命令\n/list 列出案件\n/inspect <thread_id> 查看案件\n/exit 退出控制台"
            )
            return
        if command == "/list":
            worlds = self.runner.store.list_cases()
            if not worlds:
                self.output_fn("当前没有本地模拟案件。")
                return
            lines = ["本地模拟案件："]
            for world in worlds:
                try:
                    stage = self.runner.inspect(world.thread_id).workflow_stage
                except Exception:
                    stage = "checkpoint_unavailable"
                lines.append(f"- {world.thread_id}: {stage} / {world.case_input.profile.value}")
            self.output_fn("\n".join(lines))
            return
        if command.startswith("/inspect "):
            thread_id = command.split(maxsplit=1)[1].strip()
            self._inspect(thread_id)
            return
        self.output_fn("未知命令。输入 /help 查看可用命令。")

    def _inspect(self, thread_id: str) -> None:
        try:
            world = self.runner.store.load(thread_id)
            result = self.runner.inspect(thread_id)
        except SimulationCaseNotFoundError:
            self.output_fn(f"未找到案件：{thread_id}")
            return
        state = result.state
        self.output_fn(
            json.dumps(
                {
                    "mode": "SIMULATION",
                    "thread_id": thread_id,
                    "workflow_stage": result.workflow_stage,
                    "interrupt_kind": result.interrupt_kind,
                    "case_input": world.case_input.model_dump(mode="json"),
                    "proposal_version": state.get("proposal_version"),
                    "repair_mode": state.get("repair_mode"),
                    "approval_status": state.get("approval_status"),
                    "error": state.get("error"),
                    "repair_plan": state.get("repair_plan"),
                    "sql_preview": state.get("sql_preview"),
                    "result_summary": {
                        "repair_execution_count": len(world.repair_executions),
                        "published_message_count": len(world.published_messages),
                        "product_count": len(world.products),
                        "picking_detail_count": len(world.picking_details),
                        "box_count": len(world.boxes),
                        "shipment_ids": sorted(world.shipment_ids),
                        "timeline_event_count": len(world.timeline),
                        "case_path": str(self.runner.store.case_path(thread_id)),
                    },
                },
                ensure_ascii=False,
                indent=2,
                default=str,
            )
        )

    def _write_banner(self) -> None:
        self.output_fn(
            "STA 异常演练系统 [SIMULATION]\n"
            "不会连接 MySQL、领星或 Pulsar；真实智谱是唯一允许的网络调用。"
        )

    def _render_confirmed_input(self, value: ConfirmedSimulationInput) -> None:
        self.output_fn(
            "\n[SIMULATION] 智谱整理结果\n"
            f"旧 STA：{value.old_sta_name}\n"
            f"新 STA：{value.new_sta_name}\n"
            f"修复类型：{value.repair_mode.value}\n"
            f"仓库作业状态：{value.warehouse_operation_status.value}\n"
            f"目标 SKU：{', '.join(value.target_skus) or '无（整体迁移）'}\n"
            f"异常原因：{value.reason}\n"
            f"模拟场景：{value.profile.value}"
        )

    def _render_result(self, result: SimulationRunResult) -> None:
        payload = result.interrupt_payload or {}
        if payload.get("reason_code") == (
            ManualReasonCode.WAREHOUSE_STATUS_CONFIRMATION_REQUIRED.value
        ):
            self.output_fn(
                "\n[SIMULATION] 等待仓库状态确认\n"
                f"案件：{result.thread_id}\n"
                f"问题：{payload.get('question') or result.state.get('error')}"
            )
            return
        if result.interrupt_kind == "approval":
            plan = payload.get("repair_plan") or {}
            preview = payload.get("sql_preview") or {}
            logic_summary = "\n".join(
                f"  {index}. {item}"
                for index, item in enumerate(preview.get("logic_summary") or (), start=1)
            )
            sql_parameters = json.dumps(
                preview.get("parameters") or {},
                ensure_ascii=False,
                indent=2,
                default=str,
            )
            self.output_fn(
                "\n[SIMULATION] 等待审批\n"
                f"案件：{result.thread_id}\n"
                f"方案版本：{payload.get('proposal_version')}\n"
                f"修复类型：{payload.get('repair_mode')}\n"
                f"快照：{payload.get('snapshot_hash')}\n"
                f"\n业务逻辑：\n{logic_summary}\n"
                f"删除商品：{plan.get('delete_product_ids', [])}\n"
                f"删除明细：{plan.get('delete_detail_ids', [])}\n"
                f"删除空箱：{plan.get('delete_empty_box_ids', [])}\n"
                f"迁移商品：{plan.get('retained_product_ids', [])}\n"
                f"重置箱子：{plan.get('reset_box_ids', [])}\n"
                f"方案说明：{payload.get('plan_explanation', '')}\n"
                f"\n参数化 SQL：\n{preview.get('parameterized_sql', '')}\n"
                f"\nSQL 参数：\n{sql_parameters}\n"
                f"\n完整展开 SQL：\n{preview.get('expanded_sql', '')}\n"
                f"\n安全提示：{'；'.join(preview.get('warnings') or ())}"
            )
            return
        stage = result.workflow_stage.upper()
        self.output_fn(f"\n[SIMULATION] 最终状态：{stage}\n案件：{result.thread_id}")
        if result.workflow_stage in {"completed", "cancelled", "manual"}:
            world = self.runner.store.load(result.thread_id)
            transaction_results = [
                execution.model_dump(mode="json")
                for execution in world.repair_executions.values()
            ]
            product_mappings = [
                {
                    "id": product.id,
                    "sku": product.sku,
                    "inbound_plan_id": product.inbound_plan_id,
                    "inbound_plan_name": product.inbound_plan_name,
                    "packing_group_id": product.packing_group_id,
                }
                for product in world.products
            ]
            box_statuses = [
                {
                    "id": box.id,
                    "fba_shipment_id": box.fba_shipment_id,
                    "update_weight_flag": box.update_weight_flag,
                }
                for box in world.boxes
            ]
            published_messages = [
                message.model_dump(mode="json") for message in world.published_messages
            ]
            self.output_fn(
                f"模拟事务：{len(world.repair_executions)} 次\n"
                f"模拟消息：{len(world.published_messages)} 条\n"
                f"shipment：{sorted(world.shipment_ids)}\n"
                f"事件时间线：{len(world.timeline)} 条\n"
                f"案件数据：{self.runner.store.case_path(result.thread_id)}\n"
                f"\n模拟事务结果：\n{_pretty_json(transaction_results)}\n"
                f"\n最终商品映射：\n{_pretty_json(product_mappings)}\n"
                f"\n最终箱子状态：\n{_pretty_json(box_statuses)}\n"
                f"\n已发布消息：\n{_pretty_json(published_messages)}"
            )

    def _render_progress(self, event: GraphProgressEvent) -> None:
        details = (
            f" {json.dumps(event.details, ensure_ascii=False, default=str)}"
            if event.details
            else ""
        )
        prefix = "[INTERRUPT]" if "interrupt_kind" in event.details else "[NODE]"
        self.output_fn(f"{prefix} {event.node_name:<32} {event.message}{details}")


def run_simulation_console(settings: SimulationSettings) -> None:
    """Build only model and local simulation resources, then enter the REPL."""

    llm = build_zhipu_chat_model(
        api_key=settings.zhipu_api_key.get_secret_value(),
        base_url=str(settings.zhipu_base_url),
        model=settings.zhipu_chat_model,
    )
    parser = ZhipuIssueParser(llm)
    explainer = ZhipuPlanExplainer(llm)
    store = SimulationCaseStore(settings.simulation_root)
    with open_sqlite_checkpointer(settings.checkpoint_path) as checkpointer:
        runner = SimulationRunner(
            store=store,
            checkpointer=checkpointer,
            explainer=explainer,
            operator=settings.simulation_operator,
        )
        SimulationConsole(parser=parser, runner=runner).run()


def _new_thread_id() -> str:
    timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    return f"SIM-{timestamp}-{uuid4().hex[:6]}"


def _parse_repair_mode(value: str) -> str:
    normalized = value.strip().lower().replace(" ", "")
    if normalized in {"full", "full_sta_migration", "整体迁移", "整体替换", "无sku"}:
        return RepairMode.FULL_STA_MIGRATION.value
    if normalized in {"remove", "remove_skus", "删除sku", "移除sku"}:
        return RepairMode.REMOVE_SKUS.value
    return value.strip()


def _parse_operation_status(value: str) -> str:
    normalized = value.strip().lower().replace(" ", "")
    if normalized in {"completed", "完成", "已完成", "已作业", "拣货完成"}:
        return WarehouseOperationStatus.COMPLETED.value
    if normalized in {"not_started", "未开始", "未作业", "未操作"}:
        return WarehouseOperationStatus.NOT_STARTED.value
    if normalized in {"unknown", "未知", "不确定"}:
        return WarehouseOperationStatus.UNKNOWN.value
    return value.strip()


def _pretty_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2, default=str)
