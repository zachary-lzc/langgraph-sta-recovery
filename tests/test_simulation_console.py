from collections.abc import Iterator
from pathlib import Path

from langgraph.checkpoint.memory import MemorySaver

from langgraph_sta_recovery.simulation.console import SimulationConsole
from langgraph_sta_recovery.simulation.models import SimulationIntakeDraft
from langgraph_sta_recovery.simulation.runner import SimulationRunner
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
            )
        ]
    )
    console = make_console(tmp_path, io, parser, ["SIM-MISSING"])

    console.run()

    assert any("新 STA" in prompt for prompt in io.prompts)
    assert not any("旧 STA" in prompt for prompt in io.prompts)
    assert "最终状态：CANCELLED" in "\n".join(io.output)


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
