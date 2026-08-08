from collections.abc import Iterator
from pathlib import Path

from langgraph.checkpoint.memory import MemorySaver

from langgraph_sta_recovery.schemas import RepairMode, WarehouseOperationStatus
from langgraph_sta_recovery.simulation.console import SimulationConsole
from langgraph_sta_recovery.simulation.models import SimulationIntakeDraft
from langgraph_sta_recovery.simulation.runner import SimulationRunner, SimulationRunResult
from langgraph_sta_recovery.simulation.store import SimulationCaseStore


class FakeParser:
    def __init__(self, drafts: list[SimulationIntakeDraft]) -> None:
        self._drafts: Iterator[SimulationIntakeDraft] = iter(drafts)
        self.issues: list[str] = []

    def parse(self, issue: str) -> SimulationIntakeDraft:
        self.issues.append(issue)
        return next(self._drafts)


class FakeExplainer:
    def explain(self, plan) -> str:
        return f"删除 {list(plan.delete_product_ids)}，迁移 {list(plan.retained_product_ids)}"


class ScriptedIO:
    def __init__(self, *answers: str) -> None:
        self.answers = iter(answers)
        self.prompts: list[str] = []
        self.output: list[str] = []

    def input(self, prompt: str) -> str:
        self.prompts.append(prompt)
        return next(self.answers)

    def write(self, message: str) -> None:
        self.output.append(message)


def make_console(
    tmp_path: Path,
    io: ScriptedIO,
    parser: FakeParser,
    thread_ids: list[str],
) -> SimulationConsole:
    runner = SimulationRunner(
        store=SimulationCaseStore(tmp_path),
        checkpointer=MemorySaver(),
        explainer=FakeExplainer(),
        operator="tester",
    )
    ids = iter(thread_ids)
    return SimulationConsole(
        parser=parser,
        runner=runner,
        input_fn=io.input,
        output_fn=io.write,
        thread_id_factory=lambda: next(ids),
    )


def complete_draft(old: str = "OLD", new: str = "NEW") -> SimulationIntakeDraft:
    return SimulationIntakeDraft(
        old_sta_name=old,
        new_sta_name=new,
        target_skus=("SKU-A",),
        reason="商品异常，需要全部移除",
        repair_mode=RepairMode.REMOVE_SKUS,
        warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
    )


def test_console_handles_case_then_returns_to_main_prompt(tmp_path: Path) -> None:
    io = ScriptedIO(
        "OLD 到 NEW，删除 SKU-A",
        "yes",
        "approve",
        "/list",
        "/exit",
    )
    parser = FakeParser([complete_draft()])
    console = make_console(tmp_path, io, parser, ["SIM-1"])

    console.run()

    output = "\n".join(io.output)
    assert "STA 异常演练系统 [SIMULATION]" in output
    assert "等待审批" in output
    assert "最终状态：COMPLETED" in output
    assert "SIM-1" in output
    assert parser.issues == ["OLD 到 NEW，删除 SKU-A"]
    assert sum("请输入异常问题" in prompt for prompt in io.prompts) == 3


def test_console_prints_progress_and_sql_before_approval_prompt(tmp_path: Path) -> None:
    io = ScriptedIO(
        "OLD 到 NEW，删除 SKU-A",
        "yes",
        "reject",
        "/exit",
    )
    console = make_console(tmp_path, io, FakeParser([complete_draft()]), ["SIM-SQL"])

    console.run()

    output = "\n".join(io.output)
    assert "[NODE] normalize_request" in output
    assert "[NODE] build_sql_preview" in output
    assert "参数化 SQL" in output
    assert "SQL 参数" in output
    assert "完整展开 SQL" in output
    assert "[SIMULATION ONLY]" in output
    assert "DELETE FROM sta_shipments_plan_product" in output
    assert output.index("[NODE] normalize_request") < output.index("等待审批")
    assert "最终状态：CANCELLED" in output


def test_console_prints_detailed_simulated_results_after_approval(tmp_path: Path) -> None:
    io = ScriptedIO(
        "OLD 到 NEW，删除 SKU-A",
        "yes",
        "approve",
        "/exit",
    )
    console = make_console(tmp_path, io, FakeParser([complete_draft()]), ["SIM-RESULT"])

    console.run()

    output = "\n".join(io.output)
    assert "最终状态：COMPLETED" in output
    assert "模拟事务结果" in output
    assert "最终商品映射" in output
    assert "最终箱子状态" in output
    assert "已发布消息" in output
    assert '"inbound_plan_id": "SIM-NEW-PLAN-SIM-RESULT"' in output
    assert '"topic": "sta_upload_packing"' in output


def test_console_asks_only_for_missing_fields_before_confirmation(tmp_path: Path) -> None:
    io = ScriptedIO(
        "旧单 OLD 的 SKU-A 有问题",
        "NEW",
        "yes",
        "reject",
        "/exit",
    )
    parser = FakeParser(
        [
            SimulationIntakeDraft(
                old_sta_name="OLD",
                target_skus=("SKU-A",),
                reason="商品异常",
                repair_mode=RepairMode.REMOVE_SKUS,
                warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
            )
        ]
    )
    console = make_console(tmp_path, io, parser, ["SIM-MISSING"])

    console.run()

    assert any("新 STA" in prompt for prompt in io.prompts)
    assert not any("旧 STA" in prompt for prompt in io.prompts)
    assert "最终状态：CANCELLED" in "\n".join(io.output)


def test_console_full_migration_does_not_prompt_for_target_sku(tmp_path: Path) -> None:
    io = ScriptedIO(
        "旧 STA 到新 STA，无 SKU 整体迁移，已经拣货完成",
        "yes",
        "reject",
        "/exit",
    )
    parser = FakeParser(
        [
            SimulationIntakeDraft(
                old_sta_name="OLD",
                new_sta_name="NEW",
                target_skus=(),
                reason="创建失败，需要新建任务，已经拣货完成",
                repair_mode=RepairMode.FULL_STA_MIGRATION,
                warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
            )
        ]
    )
    console = make_console(tmp_path, io, parser, ["SIM-FULL"])

    console.run()

    output = "\n".join(io.output)
    assert not any("目标 SKU" in prompt for prompt in io.prompts)
    assert "修复类型：full_sta_migration" in output
    assert "目标 SKU：无（整体迁移）" in output
    assert "删除商品：[]" in output
    assert "迁移商品：[1900]" in output


def test_console_confirms_completed_then_shows_full_migration_approval(
    tmp_path: Path,
) -> None:
    draft = SimulationIntakeDraft(
        old_sta_name="OLD",
        new_sta_name="NEW",
        target_skus=(),
        reason="创建失败，复用仓库作业结果",
        repair_mode=RepairMode.FULL_STA_MIGRATION,
        warehouse_operation_status=WarehouseOperationStatus.UNKNOWN,
    )
    io = ScriptedIO(
        "整体迁移旧 STA 到新 STA",
        "yes",
        "completed",
        "reject",
        "/exit",
    )
    console = make_console(
        tmp_path,
        io,
        FakeParser([draft]),
        ["SIM-MANUAL-CONSOLE"],
    )

    console.run()

    output = "\n".join(io.output)
    assert "等待仓库状态确认" in output
    assert any("completed/not_started/cancel" in prompt for prompt in io.prompts)
    assert "[NODE] validate_request" in output
    assert "等待审批" in output
    assert "修复类型：full_sta_migration" in output
    assert "删除商品：[]" in output
    assert "DELETE FROM" not in output


def test_console_can_cancel_warehouse_confirmation(tmp_path: Path) -> None:
    draft = SimulationIntakeDraft(
        old_sta_name="OLD",
        new_sta_name="NEW",
        target_skus=(),
        reason="创建失败，复用仓库作业结果",
        repair_mode=RepairMode.FULL_STA_MIGRATION,
        warehouse_operation_status=WarehouseOperationStatus.UNKNOWN,
    )
    io = ScriptedIO(
        "整体迁移旧 STA 到新 STA",
        "yes",
        "cancel",
        "/exit",
    )
    console = make_console(
        tmp_path,
        io,
        FakeParser([draft]),
        ["SIM-MANUAL-CANCEL"],
    )

    console.run()

    output = "\n".join(io.output)
    assert "等待仓库状态确认" in output
    assert "最终状态：CANCELLED" in output
    assert "等待审批" not in output


def test_console_does_not_offer_warehouse_choices_for_generic_manual_error() -> None:
    class ManualStopRunner:
        operator = "tester"

        def resume_manual_intervention(self, **kwargs):
            raise AssertionError("generic manual errors must not be auto-resumed")

    io = ScriptedIO()
    console = SimulationConsole(
        parser=FakeParser([]),
        runner=ManualStopRunner(),
        input_fn=io.input,
        output_fn=io.write,
    )
    result = SimulationRunResult(
        thread_id="SIM-GENERIC-MANUAL",
        workflow_stage="manual",
        interrupt_kind="manual_intervention",
        interrupt_payload={
            "kind": "manual_intervention",
            "reason_code": None,
            "question": "数据库快照读取失败",
        },
        state={"error": "数据库快照读取失败"},
    )

    console._interrupt_loop(result)

    assert "案件已停止并等待人工处理：数据库快照读取失败" in io.output
    assert not any("completed/not_started/cancel" in prompt for prompt in io.prompts)


def test_console_asks_for_sku_after_operator_selects_remove_mode(tmp_path: Path) -> None:
    io = ScriptedIO(
        "旧 STA 到新 STA，修复方式请人工确认",
        "remove",
        "SKU-A",
        "yes",
        "reject",
        "/exit",
    )
    parser = FakeParser(
        [
            SimulationIntakeDraft(
                old_sta_name="OLD",
                new_sta_name="NEW",
                target_skus=(),
                reason="商品异常",
                repair_mode=None,
                warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
            )
        ]
    )
    console = make_console(tmp_path, io, parser, ["SIM-REMOVE-PROMPT"])

    console.run()

    assert any("修复类型" in prompt for prompt in io.prompts)
    assert any("目标 SKU" in prompt for prompt in io.prompts)
    assert "最终状态：CANCELLED" in "\n".join(io.output)


def test_console_clears_extracted_skus_when_operator_selects_full_migration(
    tmp_path: Path,
) -> None:
    io = ScriptedIO(
        "旧 STA 到新 STA，整体迁移",
        "full",
        "yes",
        "reject",
        "/exit",
    )
    parser = FakeParser(
        [
            SimulationIntakeDraft(
                old_sta_name="OLD",
                new_sta_name="NEW",
                target_skus=("STA-TEXT-MISREAD-AS-SKU",),
                reason="创建失败，仓库已完成作业",
                repair_mode=None,
                warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
            )
        ]
    )
    console = make_console(tmp_path, io, parser, ["SIM-FULL-CLEAR-SKU"])

    console.run()

    output = "\n".join(io.output)
    assert "输入整理失败" not in output
    assert "目标 SKU：无（整体迁移）" in output
    assert "删除商品：[]" in output


def test_console_processes_two_independent_cases_in_one_process(tmp_path: Path) -> None:
    io = ScriptedIO(
        "case one",
        "yes",
        "reject",
        "case two",
        "yes",
        "reject",
        "/exit",
    )
    parser = FakeParser([complete_draft("OLD-1", "NEW-1"), complete_draft("OLD-2", "NEW-2")])
    console = make_console(tmp_path, io, parser, ["SIM-1", "SIM-2"])

    console.run()

    assert [world.thread_id for world in console.runner.store.list_cases()] == ["SIM-1", "SIM-2"]
    assert parser.issues == ["case one", "case two"]


def test_inspect_command_prints_safe_summary_instead_of_complete_state(tmp_path: Path) -> None:
    io = ScriptedIO("/inspect SIM-SAFE-INSPECT", "/exit")
    console = make_console(tmp_path, io, FakeParser([]), ["UNUSED"])
    console.runner.start(
        case_input=complete_draft().to_confirmed(),
        thread_id="SIM-SAFE-INSPECT",
    )

    console.run()

    output = "\n".join(io.output)
    assert '"interrupt_kind": "approval"' in output
    assert '"repair_plan"' in output
    assert '"sql_preview"' in output
    assert '"state"' not in output
    assert '"world"' not in output
