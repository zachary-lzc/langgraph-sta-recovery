# 仓库状态人工确认与恢复实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 让 `warehouse_operation_status=unknown` 的 STA 案件在控制台中通过 LangGraph interrupt 完成人工状态确认，并在同一 `thread_id` 上继续整体迁移和 SQL 审批。

**架构：** Graph 继续把 `unknown` 作为安全门，不自动放行；State 和 interrupt 载荷增加稳定原因码，Runner 提供人工恢复接口，Console 根据原因码展示 `completed/not_started/cancel` 交互。确认 `completed` 后沿用现有确定性整体迁移方案，不删除仓库数据，仅更新 STA 映射并重置箱子上传基线。

**技术栈：** Python 3.12、LangGraph、Pydantic 2、Typer、pytest、ruff。

---

## 文件结构

- 修改：`src/langgraph_sta_recovery/schemas.py`，增加稳定的人工介入原因枚举。
- 修改：`src/langgraph_sta_recovery/state.py`，持久化人工介入原因码。
- 修改：`src/langgraph_sta_recovery/nodes/intake.py`，为仓库状态未知设置原因码和明确问题。
- 修改：`src/langgraph_sta_recovery/nodes/approval.py`，在 interrupt 中传递原因码并记录人工确认审计详情。
- 修改：`src/langgraph_sta_recovery/simulation/runner.py`，增加同线程人工恢复入口。
- 修改：`src/langgraph_sta_recovery/simulation/console.py`，增加仓库状态确认循环并继续渲染实时 Node 和 SQL。
- 修改：`tests/test_graph_approval.py`，覆盖原因码、恢复状态和审计。
- 修改：`tests/test_simulation_runner.py`，覆盖 completed/not_started 两类恢复结果。
- 修改：`tests/test_simulation_console.py`，覆盖完整交互和非仓库人工异常隔离。
- 修改：`README.md`，说明 `unknown` 案件的人工恢复交互。

### 任务 1：为仓库状态人工介入建立稳定 Graph 契约

**文件：**
- 修改：`src/langgraph_sta_recovery/schemas.py`
- 修改：`src/langgraph_sta_recovery/state.py`
- 修改：`src/langgraph_sta_recovery/nodes/intake.py`
- 修改：`src/langgraph_sta_recovery/nodes/approval.py`
- 测试：`tests/test_graph_approval.py`

- [x] **步骤 1：编写原因码和恢复审计的失败测试**

在 `tests/test_graph_approval.py` 增加：

```python
def test_unknown_warehouse_status_interrupt_has_stable_reason_code(
    fakes, valid_input, config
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
    fakes, valid_input, config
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
            }
        ),
        config=config,
    )

    assert paused["__interrupt__"][0].value["kind"] == "approval"
    assert paused["warehouse_operation_status"] == "completed"
    event = next(
        item for item in paused["audit_events"]
        if item["event"] == "manual_retry_requested"
    )
    assert event["details"] == {
        "action": "retry_after_correction",
        "operator": valid_input["submitted_by"],
        "previous_warehouse_operation_status": "unknown",
        "confirmed_warehouse_operation_status": "completed",
    }
```

- [x] **步骤 2：运行测试并确认正确失败**

运行：

```bash
.venv/bin/pytest -q \
  tests/test_graph_approval.py::test_unknown_warehouse_status_interrupt_has_stable_reason_code \
  tests/test_graph_approval.py::test_manual_completed_confirmation_is_audited_and_reaches_approval
```

预期：第一个测试因 interrupt 不含 `reason_code` 失败，第二个测试因审计详情为空失败。

- [x] **步骤 3：增加原因枚举和 State 字段**

在 `schemas.py` 增加：

```python
class ManualReasonCode(StrEnum):
    WAREHOUSE_STATUS_CONFIRMATION_REQUIRED = (
        "warehouse_operation_status_confirmation_required"
    )
```

在 `StaRecoveryState` 增加：

```python
manual_reason_code: str | None
```

- [x] **步骤 4：让请求校验写入明确原因和问题**

`validate_request()` 在状态为 `unknown` 时返回：

```python
manual_reason_code = ManualReasonCode.WAREHOUSE_STATUS_CONFIRMATION_REQUIRED.value
pending_question = (
    "仓库作业状态尚未确认。请确认仓库是否已经完成作业，"
    "以便复用现有拣货和装箱数据。"
)
```

合法请求或其他错误路径返回 `manual_reason_code=None`；不得把 `unknown` 自动改成 `completed`。

- [x] **步骤 5：扩展 interrupt 和审计详情**

`request_manual_intervention()` 的载荷增加：

```python
"reason_code": state.get("manual_reason_code"),
```

恢复时记录：

```python
"details": {
    "action": "retry_after_correction",
    "operator": state.get("submitted_by"),
    "previous_warehouse_operation_status": state.get("warehouse_operation_status"),
    "confirmed_warehouse_operation_status": confirmed_status,
}
```

并清空 `manual_reason_code`、`pending_question` 和 `error` 后回到 `validate_request`。

- [x] **步骤 6：运行 Graph 测试验证通过**

运行：`.venv/bin/pytest -q tests/test_graph_approval.py`

预期：全部通过。

- [x] **步骤 7：提交 Graph 契约**

```bash
git add src/langgraph_sta_recovery/schemas.py \
  src/langgraph_sta_recovery/state.py \
  src/langgraph_sta_recovery/nodes/intake.py \
  src/langgraph_sta_recovery/nodes/approval.py \
  tests/test_graph_approval.py
git commit -m "feat: identify warehouse status confirmation interrupts"
```

### 任务 2：为 SimulationRunner 增加人工恢复入口

**文件：**
- 修改：`src/langgraph_sta_recovery/simulation/runner.py`
- 测试：`tests/test_simulation_runner.py`

- [x] **步骤 1：编写 completed 恢复的失败测试**

在 `tests/test_simulation_runner.py` 增加辅助输入和测试：

```python
def unknown_full_case() -> ConfirmedSimulationInput:
    return ConfirmedSimulationInput(
        old_sta_name="OLD",
        new_sta_name="NEW",
        target_skus=(),
        reason="创建失败，复用仓库作业结果",
        repair_mode=RepairMode.FULL_STA_MIGRATION,
        warehouse_operation_status=WarehouseOperationStatus.UNKNOWN,
    )


def test_runner_resumes_unknown_full_migration_after_completed_confirmation(
    tmp_path: Path,
) -> None:
    runner = make_runner(tmp_path)
    started = runner.start(case_input=unknown_full_case(), thread_id="SIM-MANUAL-COMPLETED")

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
```

- [x] **步骤 2：运行测试并确认失败**

运行：`.venv/bin/pytest -q tests/test_simulation_runner.py::test_runner_resumes_unknown_full_migration_after_completed_confirmation`

预期：FAIL，`SimulationRunner` 尚无 `resume_manual_intervention`。

- [x] **步骤 3：实现最小人工恢复入口**

在 `SimulationRunner` 增加：

```python
def resume_manual_intervention(
    self,
    *,
    thread_id: str,
    action: str,
    warehouse_operation_status: WarehouseOperationStatus | None = None,
    progress_callback: Callable[[GraphProgressEvent], None] | None = None,
) -> SimulationRunResult:
    payload: dict[str, Any] = {"action": action}
    if warehouse_operation_status is not None:
        payload["warehouse_operation_status"] = warehouse_operation_status.value
    result = self._invoke_streaming(
        self._graph(thread_id),
        Command(resume=payload),
        config=self._config(thread_id),
        progress_callback=progress_callback,
    )
    return self._auto_drive(
        thread_id,
        result,
        progress_callback=progress_callback,
    )
```

从 `schemas` 导入 `WarehouseOperationStatus`。

- [x] **步骤 4：编写 not_started 恢复测试**

```python
def test_runner_cancels_unknown_case_after_not_started_confirmation(
    tmp_path: Path,
) -> None:
    runner = make_runner(tmp_path)
    runner.start(case_input=unknown_full_case(), thread_id="SIM-MANUAL-NOT-STARTED")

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
```

- [x] **步骤 5：运行 Runner 测试验证通过**

运行：`.venv/bin/pytest -q tests/test_simulation_runner.py`

预期：全部通过。

- [x] **步骤 6：提交 Runner 恢复功能**

```bash
git add src/langgraph_sta_recovery/simulation/runner.py tests/test_simulation_runner.py
git commit -m "feat: resume manual warehouse confirmations"
```

### 任务 3：在控制台完成仓库状态确认闭环

**文件：**
- 修改：`src/langgraph_sta_recovery/simulation/console.py`
- 测试：`tests/test_simulation_console.py`

- [x] **步骤 1：编写 completed 交互的失败测试**

在 `tests/test_simulation_console.py` 增加：

```python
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
    console = make_console(tmp_path, io, FakeParser([draft]), ["SIM-MANUAL-CONSOLE"])

    console.run()

    output = "\n".join(io.output)
    assert "等待仓库状态确认" in output
    assert any("completed/not_started/cancel" in prompt for prompt in io.prompts)
    assert "[NODE] validate_request" in output
    assert "等待审批" in output
    assert "修复类型：full_sta_migration" in output
    assert "删除商品：[]" in output
    assert "DELETE FROM" not in output
```

- [x] **步骤 2：运行测试并确认失败**

运行：`.venv/bin/pytest -q tests/test_simulation_console.py::test_console_confirms_completed_then_shows_full_migration_approval`

预期：FAIL，控制台尚未提供仓库状态确认提示。

- [x] **步骤 3：实现统一 interrupt 循环**

把 `_approval_loop()` 扩展为 `_interrupt_loop()`：

```python
def _interrupt_loop(self, result: SimulationRunResult) -> None:
    while result.interrupt_kind is not None:
        if result.interrupt_kind == "approval":
            result = self._resume_approval_from_prompt(result)
            self._render_result(result)
            continue
        payload = result.interrupt_payload or {}
        if payload.get("reason_code") == (
            "warehouse_operation_status_confirmation_required"
        ):
            result = self._resume_warehouse_confirmation_from_prompt(result)
            self._render_result(result)
            continue
        question = payload.get("question") or result.state.get("error")
        self.output_fn(f"案件已停止并等待人工处理：{question}")
        return
```

仓库确认输入映射：

```python
completed -> retry_after_correction + WarehouseOperationStatus.COMPLETED
not_started -> retry_after_correction + WarehouseOperationStatus.NOT_STARTED
cancel -> terminate + None
```

无效输入必须在当前提示中重试。

- [x] **步骤 4：为人工确认 interrupt 增加专用展示**

`_render_result()` 在稳定原因码存在时输出：

```text
[SIMULATION] 等待仓库状态确认
案件：<thread_id>
问题：<question>
```

不得把尚未结束的 `manual` 阶段显示成“最终状态”。

- [x] **步骤 5：增加 cancel 和通用人工异常测试**

```python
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
    console = make_console(tmp_path, io, FakeParser([draft]), ["SIM-MANUAL-CANCEL"])

    console.run()

    output = "\n".join(io.output)
    assert "等待仓库状态确认" in output
    assert "最终状态：CANCELLED" in output
    assert "等待审批" not in output


def test_console_does_not_offer_warehouse_choices_for_generic_manual_error(
    tmp_path: Path,
) -> None:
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
```

- [x] **步骤 6：运行 Console 测试验证通过**

运行：`.venv/bin/pytest -q tests/test_simulation_console.py`

预期：全部通过。

- [x] **步骤 7：提交控制台交互**

```bash
git add src/langgraph_sta_recovery/simulation/console.py tests/test_simulation_console.py
git commit -m "feat: confirm warehouse status in simulation console"
```

### 任务 4：文档与完整回归

**文件：**
- 修改：`README.md`
- 修改：`docs/superpowers/plans/2026-08-08-warehouse-status-manual-resume.md`

- [x] **步骤 1：更新 README**

在模拟控制台章节加入交互示例：

```text
[INTERRUPT] request_manual_intervention  流程暂停：manual_intervention
[SIMULATION] 等待仓库状态确认
确认仓库状态 [completed/not_started/cancel]：completed
[NODE] validate_request                 输入校验完成
...
[INTERRUPT] request_approval            流程暂停：approval
```

并说明只有人工选择 `completed` 后才会复用原拣货和装箱数据；整体迁移仍不删除任何仓库记录。

- [x] **步骤 2：运行定向回归**

运行：

```bash
.venv/bin/pytest -q \
  tests/test_graph_approval.py \
  tests/test_simulation_runner.py \
  tests/test_simulation_console.py \
  tests/test_planning.py \
  tests/test_sql_preview.py
```

预期：全部通过。

- [x] **步骤 3：运行完整质量检查**

运行：

```bash
.venv/bin/pytest -q
.venv/bin/ruff check .
git diff --check
git status --short
```

预期：测试和 Ruff 全部通过，无空白错误；`.env` 不在变更中。

- [x] **步骤 4：人工检查模拟控制台启动**

运行：`.venv/bin/sta-recovery demo console`

确认 Banner 和输入提示正常显示后输入 `/exit`，预期正常退出且不连接 MySQL、领星或 Pulsar。

- [x] **步骤 5：提交文档和计划状态**

```bash
git add README.md docs/superpowers/plans/2026-08-08-warehouse-status-manual-resume.md
git commit -m "docs: explain warehouse status confirmation"
```

### 任务 5：处理完成前代码审查反馈

**文件：**
- 修改：`src/langgraph_sta_recovery/simulation/runner.py`
- 修改：`src/langgraph_sta_recovery/nodes/approval.py`
- 修改：`src/langgraph_sta_recovery/cli.py`
- 修改：`tests/test_simulation_runner.py`
- 修改：`tests/test_graph_approval.py`
- 修改：`tests/test_runtime_and_cli.py`

- [x] **步骤 1：拒绝不存在案件或错误 interrupt 的人工恢复**

恢复前验证模拟案件、checkpoint、`manual_intervention` 类型和仓库确认原因码，防止创建幽灵 checkpoint 或把审批 interrupt 当成人工确认恢复。

- [x] **步骤 2：在 Graph 层绑定仓库状态和原因码**

仓库确认原因下的重试必须提供 `completed/not_started`；其他 manual 原因不得携带 `warehouse_operation_status`。

- [x] **步骤 3：记录本次恢复操作人**

Runner 使用当前 `operator`，真实 CLI 使用必填的 `--resumed-by`，Graph 审计不再沿用初始 `submitted_by`。

- [x] **步骤 4：清理终止案件的人工提示状态**

`terminate` 后清空 `manual_reason_code`、`pending_question` 和 `error`，人工决定保留在审计事件中。

- [x] **步骤 5：运行审查回归**

运行 Graph、Runner、Console 和 CLI 定向测试，预期全部通过；随后重新运行全量测试、Ruff 和 `git diff --check`。

- [x] **步骤 6：真实 CLI 在打开外部资源前验证 checkpoint**

`sta-recovery resume` 先打开本地 SQLite checkpointer 并验证 `thread_id`；不存在时返回参数错误，不创建幽灵 checkpoint，也不打开 MySQL、领星或 Pulsar 资源。
