# 实时 Node 进度与 SQL 审批视图实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 在 STA 模拟控制台中实时打印 LangGraph Node 进度，并在审批前展示与修复计划完全一致的参数化 SQL、参数表和完整展开 SQL。

**架构：** 新建独立的确定性 SQL Preview Builder，只读取已校验的 `RemovalRepairPlan`，不调用 LLM，也不接触数据库连接。Graph 在计划生成后构建 Preview 并在审批前校验；SimulationRunner 使用 `graph.stream(..., stream_mode="updates")` 发布安全的 Node 进度事件，Console 负责即时渲染。

**技术栈：** Python 3.12、Pydantic 2、LangGraph、Typer、pytest、ruff。

---

## 文件结构

- 创建：`src/langgraph_sta_recovery/sql_preview.py`，负责确定性生成参数化 SQL、参数、完整 SQL 和业务逻辑摘要。
- 修改：`src/langgraph_sta_recovery/schemas.py`，定义不可变 `SqlPreview` 与影响 ID 模型。
- 修改：`src/langgraph_sta_recovery/state.py`，在 Graph State 中持久化 `sql_preview`。
- 修改：`src/langgraph_sta_recovery/nodes/planning.py`，新增 Preview Node，并校验 Preview 与 RepairPlan 一致。
- 修改：`src/langgraph_sta_recovery/graph.py`，把 Preview Node 插入计划与解释之间。
- 修改：`src/langgraph_sta_recovery/nodes/approval.py`，把 Preview 放入 approval interrupt。
- 修改：`src/langgraph_sta_recovery/simulation/models.py`，定义安全的 `GraphProgressEvent`。
- 修改：`src/langgraph_sta_recovery/simulation/runner.py`，以流式方式调用 Graph 并发布 Node 事件。
- 修改：`src/langgraph_sta_recovery/simulation/console.py`，实时打印进度并渲染 SQL 审批区域。
- 修改：`README.md`，说明实时输出与 SQL 仅为模拟审批预览。
- 创建：`tests/test_sql_preview.py`，覆盖 SQL 内容、模式分支和转义。
- 修改：`tests/test_graph_approval.py`，覆盖 Preview 的 Graph 生命周期。
- 修改：`tests/test_simulation_runner.py`，覆盖 Node 事件顺序与回调异常隔离。
- 修改：`tests/test_simulation_console.py`，覆盖审批前的实时输出和两种 SQL 展示。

### 任务 0：建立已验证的功能基线

**文件：**
- 提交：上一轮 `full_sta_migration` 的现有源码、测试、README 和实现计划。
- 排除：本计划文件和本功能尚未创建的代码。

- [x] **步骤 1：确认现有测试仍通过**

运行：`.venv/bin/pytest -q`

预期：`96 passed`。

- [x] **步骤 2：确认静态检查与差异检查通过**

运行：`.venv/bin/ruff check .` 和 `git diff --check`

预期：均无错误。

- [x] **步骤 3：提交上一轮功能基线**

```bash
git add README.md src tests docs/superpowers/plans/2026-08-06-full-sta-migration.md
git commit -m "feat: support full STA migration recovery"
```

预期：只提交上一轮整体迁移相关改动，不包含 `.env`。

### 任务 1：定义 SQL Preview 契约与确定性 Builder

**文件：**
- 创建：`src/langgraph_sta_recovery/sql_preview.py`
- 修改：`src/langgraph_sta_recovery/schemas.py`
- 创建：`tests/test_sql_preview.py`

- [x] **步骤 1：编写 `remove_skus` 的失败测试**

```python
def test_remove_skus_preview_matches_plan(sample_removal_plan):
    preview = build_sql_preview(sample_removal_plan)

    assert preview.proposal_version == sample_removal_plan.proposal_version
    assert preview.snapshot_hash == sample_removal_plan.snapshot_hash
    assert preview.affected_ids.delete_product_ids == (101,)
    assert "DELETE FROM sta_picking_detail" in preview.parameterized_sql
    assert "DELETE FROM sta_shipments_plan_product" in preview.parameterized_sql
    assert "DELETE FROM sta_picking_box" in preview.parameterized_sql
    assert "COMMIT;" in preview.expanded_sql
```

- [x] **步骤 2：运行测试验证失败**

运行：`.venv/bin/pytest -q tests/test_sql_preview.py::test_remove_skus_preview_matches_plan`

预期：FAIL，原因是 `build_sql_preview` 或 `SqlPreview` 尚不存在。

- [x] **步骤 3：定义值对象**

在 `schemas.py` 中加入：

```python
class SqlAffectedIds(FrozenModel):
    delete_product_ids: tuple[int, ...]
    delete_detail_ids: tuple[int, ...]
    delete_empty_box_ids: tuple[int, ...]
    retained_product_ids: tuple[int, ...]
    reset_box_ids: tuple[int, ...]


class SqlPreview(FrozenModel):
    mode: Literal["simulation_preview"] = "simulation_preview"
    proposal_version: int
    snapshot_hash: str
    affected_ids: SqlAffectedIds
    logic_summary: tuple[str, ...]
    parameterized_sql: str
    parameters: dict[str, Any]
    expanded_sql: str
    statement_count: int
    warnings: tuple[str, ...]
```

- [x] **步骤 4：实现最小 Builder**

在 `sql_preview.py` 中实现：

```python
def build_sql_preview(plan: RemovalRepairPlan) -> SqlPreview:
    statements = _build_statements(plan)
    parameters = _build_parameters(plan)
    return SqlPreview(
        proposal_version=plan.proposal_version,
        snapshot_hash=plan.snapshot_hash,
        affected_ids=SqlAffectedIds(...),
        logic_summary=_logic_summary(plan),
        parameterized_sql="\n\n".join(item.parameterized for item in statements),
        parameters=parameters,
        expanded_sql="\n\n".join(item.expanded for item in statements),
        statement_count=len(statements),
        warnings=("[SIMULATION ONLY] SQL preview was not executed.",),
    )
```

语句顺序固定为事务开始、锁定、更新波次、迁移商品、条件删除、重置箱子、验证查询和提交。

- [x] **步骤 5：运行测试验证通过**

运行：`.venv/bin/pytest -q tests/test_sql_preview.py::test_remove_skus_preview_matches_plan`

预期：PASS。

- [x] **步骤 6：提交本任务**

```bash
git add src/langgraph_sta_recovery/schemas.py src/langgraph_sta_recovery/sql_preview.py tests/test_sql_preview.py
git commit -m "feat: generate deterministic SQL approval previews"
```

### 任务 2：覆盖整体迁移、空集合与 MySQL 字面量安全

**文件：**
- 修改：`src/langgraph_sta_recovery/sql_preview.py`
- 修改：`tests/test_sql_preview.py`

- [x] **步骤 1：编写 3 个失败测试**

```python
def test_full_migration_preview_never_contains_delete(full_migration_plan):
    preview = build_sql_preview(full_migration_plan)
    assert "DELETE FROM" not in preview.parameterized_sql
    assert "DELETE FROM" not in preview.expanded_sql


def test_preview_never_generates_empty_in_clause(full_migration_plan):
    preview = build_sql_preview(full_migration_plan)
    assert "IN ()" not in preview.expanded_sql


def test_preview_escapes_mysql_string_literals(sample_removal_plan):
    changed = sample_removal_plan.model_copy(
        update={"new_sta": sample_removal_plan.new_sta.model_copy(
            update={"inbound_plan_name": "O'Reilly\\STA"}
        )}
    )
    preview = build_sql_preview(changed)
    assert "O''Reilly\\\\STA" in preview.expanded_sql
```

- [x] **步骤 2：运行测试验证失败**

运行：`.venv/bin/pytest -q tests/test_sql_preview.py`

预期：至少一个断言失败，证明条件语句或转义尚未完整实现。

- [x] **步骤 3：实现条件语句和字面量渲染**

```python
def mysql_literal(value: str | int | tuple[int, ...]) -> str:
    if isinstance(value, str):
        escaped = value.replace("\\", "\\\\").replace("'", "''")
        return f"'{escaped}'"
    if isinstance(value, int):
        return str(value)
    return ", ".join(str(item) for item in value)
```

仅当 ID 元组非空时生成对应的 `IN (...)` 语句。`full_sta_migration` 的逻辑摘要必须明确不删除任何仓库记录。

- [x] **步骤 4：运行测试验证通过**

运行：`.venv/bin/pytest -q tests/test_sql_preview.py`

预期：PASS。

- [x] **步骤 5：提交本任务**

```bash
git add src/langgraph_sta_recovery/sql_preview.py tests/test_sql_preview.py
git commit -m "test: cover safe SQL preview rendering"
```

### 任务 3：把 SQL Preview 接入 Graph 审批生命周期

**文件：**
- 修改：`src/langgraph_sta_recovery/state.py`
- 修改：`src/langgraph_sta_recovery/nodes/planning.py`
- 修改：`src/langgraph_sta_recovery/graph.py`
- 修改：`src/langgraph_sta_recovery/nodes/approval.py`
- 修改：`tests/test_graph_approval.py`

- [x] **步骤 1：编写审批载荷失败测试**

```python
def test_approval_contains_sql_preview_matching_plan(fakes, valid_input, config):
    paused = build_graph(services=fakes.services).invoke(valid_input, config=config)
    payload = paused["__interrupt__"][0].value

    assert payload["sql_preview"]["snapshot_hash"] == payload["snapshot_hash"]
    assert payload["sql_preview"]["proposal_version"] == payload["proposal_version"]
    assert payload["sql_preview"]["affected_ids"]["delete_product_ids"] == [101]
```

- [x] **步骤 2：运行测试验证失败**

运行：`.venv/bin/pytest -q tests/test_graph_approval.py::test_approval_contains_sql_preview_matching_plan`

预期：FAIL，审批载荷中不存在 `sql_preview`。

- [x] **步骤 3：增加 State、Node 和 Edge**

```python
def build_sql_preview_node(
    state: StaRecoveryState,
) -> Command[Literal["explain_repair_plan", "request_manual_intervention"]]:
    try:
        preview = build_sql_preview(RemovalRepairPlan.model_validate(state["repair_plan"]))
    except (TypeError, ValueError) as exc:
        return Command(update={"error": str(exc)}, goto="request_manual_intervention")
    return Command(
        update={"sql_preview": preview.model_dump(mode="json")},
        goto="explain_repair_plan",
    )
```

Graph 顺序改为：

```text
build_removal_plan -> build_sql_preview -> explain_repair_plan -> validate_repair_plan
```

- [x] **步骤 4：在计划校验器中校验 Preview**

校验 `proposal_version`、`snapshot_hash` 和 5 组影响 ID 与 `RemovalRepairPlan` 完全一致。任一不一致均进入人工处理。

- [x] **步骤 5：把 Preview 放入 interrupt**

```python
"sql_preview": state["sql_preview"],
```

- [x] **步骤 6：运行 Graph 测试验证通过**

运行：`.venv/bin/pytest -q tests/test_graph_approval.py tests/test_planning.py`

预期：PASS。

- [x] **步骤 7：提交本任务**

```bash
git add src/langgraph_sta_recovery/state.py src/langgraph_sta_recovery/nodes/planning.py src/langgraph_sta_recovery/graph.py src/langgraph_sta_recovery/nodes/approval.py tests/test_graph_approval.py
git commit -m "feat: attach SQL preview to approval interrupts"
```

### 任务 4：流式发布安全的 Node 进度事件

**文件：**
- 修改：`src/langgraph_sta_recovery/simulation/models.py`
- 修改：`src/langgraph_sta_recovery/simulation/runner.py`
- 修改：`tests/test_simulation_runner.py`

- [x] **步骤 1：编写 Node 顺序失败测试**

```python
def test_runner_streams_node_progress_before_approval(tmp_path):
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
    assert events[-1].node_name == "request_approval"
```

- [x] **步骤 2：运行测试验证失败**

运行：`.venv/bin/pytest -q tests/test_simulation_runner.py::test_runner_streams_node_progress_before_approval`

预期：FAIL，`start` 不接受 `progress_callback`。

- [x] **步骤 3：定义安全事件并实现 `_invoke_streaming`**

```python
class GraphProgressEvent(BaseModel):
    node_name: str
    stage: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)


def _invoke_streaming(graph, graph_input, *, config, callback):
    interrupt_value = None
    for chunk in graph.stream(graph_input, config=config, stream_mode="updates"):
        for node_name, update in chunk.items():
            if node_name == "__interrupt__":
                interrupt_value = update
                continue
            _publish_progress(callback, node_name, update)
    result = dict(graph.get_state(config).values)
    if interrupt_value:
        result["__interrupt__"] = interrupt_value
    return result
```

`_publish_progress` 只提取阶段、计数、版本、状态和错误，不复制完整 State。

- [x] **步骤 4：隔离回调异常**

新增测试让 callback 抛出 `RuntimeError`，断言 Graph 仍到达 approval；Runner 把异常文本加入 `progress_errors`，不得中断业务流程。

- [x] **步骤 5：让 start、resume 和自动恢复都复用流式调用**

所有 Graph `invoke` 调用替换为 `_invoke_streaming`，保持 checkpoint、interrupt 和 `SimulationRunResult` 契约不变。

- [x] **步骤 6：运行 Runner 测试验证通过**

运行：`.venv/bin/pytest -q tests/test_simulation_runner.py`

预期：PASS。

- [x] **步骤 7：提交本任务**

```bash
git add src/langgraph_sta_recovery/simulation/models.py src/langgraph_sta_recovery/simulation/runner.py tests/test_simulation_runner.py
git commit -m "feat: stream LangGraph node progress"
```

### 任务 5：在控制台实时展示进度和 SQL 审批视图

**文件：**
- 修改：`src/langgraph_sta_recovery/simulation/console.py`
- 修改：`tests/test_simulation_console.py`

- [x] **步骤 1：编写控制台失败测试**

```python
def test_console_prints_progress_and_sql_before_approval_prompt(tmp_path):
    io = ScriptedIO("case", "yes", "reject", "/exit")
    console = make_console(tmp_path, io, FakeParser([complete_draft()]), ["SIM-SQL"])

    console.run()

    output = "\n".join(io.output)
    assert "[NODE] normalize_request" in output
    assert "参数化 SQL" in output
    assert "SQL 参数" in output
    assert "完整展开 SQL" in output
    assert "[SIMULATION ONLY]" in output
    assert output.index("[NODE] normalize_request") < output.index("等待审批")
```

- [x] **步骤 2：运行测试验证失败**

运行：`.venv/bin/pytest -q tests/test_simulation_console.py::test_console_prints_progress_and_sql_before_approval_prompt`

预期：FAIL，控制台尚未渲染进度和 SQL。

- [x] **步骤 3：实现 Console 进度回调**

```python
def _render_progress(self, event: GraphProgressEvent) -> None:
    details = f" {json.dumps(event.details, ensure_ascii=False)}" if event.details else ""
    self.output_fn(f"[NODE] {event.node_name:<32} {event.message}{details}")
```

在 `runner.start` 和 `runner.resume_approval` 时传入该回调。

- [x] **步骤 4：扩展审批区域**

按逻辑摘要、影响 ID、参数化 SQL、JSON 参数和完整展开 SQL的顺序渲染 `payload["sql_preview"]`。

- [x] **步骤 5：运行 Console 测试验证通过**

运行：`.venv/bin/pytest -q tests/test_simulation_console.py`

预期：PASS。

- [x] **步骤 6：提交本任务**

```bash
git add src/langgraph_sta_recovery/simulation/console.py tests/test_simulation_console.py
git commit -m "feat: show realtime progress and SQL approval"
```

### 任务 6：文档与完整回归

**文件：**
- 修改：`README.md`

- [x] **步骤 1：更新 README**

说明：

- `[NODE]` 是 Graph 的实时 Node 完成事件。
- SQL 同时显示参数化和完整展开版本。
- SQL Preview 由规则代码生成，不经过智谱。
- `[SIMULATION ONLY]` 文本永远不会交给数据库执行。

- [x] **步骤 2：运行完整测试**

运行：`.venv/bin/pytest -q`

预期：全部通过。

- [x] **步骤 3：运行质量与安全检查**

运行：`.venv/bin/ruff check .`、`git diff --check` 和 `git status --short`。

预期：无静态错误、无空白错误、`.env` 不在变更中。

- [x] **步骤 4：启动模拟控制台并运行确定性端到端演练**

运行：`.venv/bin/sta-recovery demo console`，确认 Banner 和交互提示后输入 `/exit`；再运行 `.venv/bin/pytest -q tests/test_simulation_console.py::test_console_prints_progress_and_sql_before_approval_prompt tests/test_simulation_console.py::test_console_prints_detailed_simulated_results_after_approval`。

预期：控制台可正常启动；确定性 `remove_skus + completed` 演练中 Node 按顺序实时出现，审批前显示两种 SQL，批准后显示最终模拟结果。

- [x] **步骤 5：提交文档和计划状态**

```bash
git add README.md docs/superpowers/plans/2026-08-07-realtime-sql-approval.md
git commit -m "docs: explain SQL approval preview"
```
