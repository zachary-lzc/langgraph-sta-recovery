# STA 异常恢复交互式模拟控制台实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 增加一个只启动一次、持续接收自然语言异常、保留真实人工审批并自动模拟后续恢复流程的本地控制台。

**架构：** 继续使用现有 `build_graph()`，通过 `RecoveryServices` 注入持久化的模拟查询、领星、修复和消息适配器；真实智谱只负责输入结构化与方案解释。控制台在批准后扮演调度器，推进本地模拟世界并按相同 `thread_id` 恢复 Graph。

**技术栈：** Python 3.11、LangGraph、Pydantic、pydantic-settings、LangChain OpenAI-compatible `ChatOpenAI`、Typer、SQLite Checkpointer、pytest。

---

## 文件结构

- 创建 `src/langgraph_sta_recovery/simulation/__init__.py`：导出模拟子系统的公共入口。
- 创建 `src/langgraph_sta_recovery/simulation/models.py`：候选输入、确认案件、行为脚本、可持久化模拟世界和事件模型。
- 创建 `src/langgraph_sta_recovery/simulation/config.py`：只读取智谱和本地模拟路径的设置。
- 创建 `src/langgraph_sta_recovery/simulation/intake.py`：真实智谱自然语言结构化边界。
- 创建 `src/langgraph_sta_recovery/simulation/store.py`：案件 JSON 的原子保存、恢复和列表。
- 创建 `src/langgraph_sta_recovery/simulation/factory.py`：从确认输入生成合成商品、明细、箱子和状态脚本。
- 创建 `src/langgraph_sta_recovery/simulation/adapters.py`：实现现有四个业务端口的持久化模拟适配器。
- 创建 `src/langgraph_sta_recovery/simulation/runner.py`：启动 Graph、恢复审批并自动驱动等待 interrupt。
- 创建 `src/langgraph_sta_recovery/simulation/console.py`：长驻 REPL、命令解析和人类可读输出。
- 修改 `src/langgraph_sta_recovery/model.py`：抽取可复用的智谱 ChatOpenAI 构造函数。
- 修改 `src/langgraph_sta_recovery/cli.py`：注册 `demo console` 命令。
- 创建 `tests/test_simulation_store_and_factory.py`：模拟世界生成与持久化测试。
- 创建 `tests/test_simulation_adapters.py`：模拟事务、进度和幂等测试。
- 创建 `tests/test_simulation_runner.py`：真实 Graph 的模拟端到端测试。
- 创建 `tests/test_simulation_console.py`：单进程连续案件和控制台命令测试。
- 创建 `tests/test_simulation_safety.py`：生产适配器隔离和配置安全测试。
- 修改 `tests/test_runtime_and_cli.py`：CLI 注册测试。
- 修改 `README.md`：增加演练启动、交互示例和安全说明。

### 任务 1：定义模拟设置、输入和世界模型

**文件：**
- 创建：`src/langgraph_sta_recovery/simulation/__init__.py`
- 创建：`src/langgraph_sta_recovery/simulation/models.py`
- 创建：`src/langgraph_sta_recovery/simulation/config.py`
- 测试：`tests/test_simulation_store_and_factory.py`

- [ ] **步骤 1：编写设置与模型失败测试**

```python
def test_simulation_settings_need_no_production_configuration(tmp_path):
    settings = SimulationSettings(
        _env_file=None,
        zhipu_api_key="test-key",
        zhipu_base_url="https://example.com/v1/",
        zhipu_chat_model="glm-test",
        simulation_root=tmp_path,
    )
    assert not hasattr(settings, "mysql_url")
    assert settings.checkpoint_path == tmp_path / "checkpoints.sqlite"


def test_confirmed_case_requires_different_sta_names():
    with pytest.raises(ValidationError):
        ConfirmedSimulationInput(
            old_sta_name="SAME",
            new_sta_name="SAME",
            target_skus=("SKU-A",),
            reason="remove invalid sku",
        )
```

- [ ] **步骤 2：运行测试验证因模块不存在而失败**

运行：`.venv/bin/pytest tests/test_simulation_store_and_factory.py -q`

预期：FAIL，`ModuleNotFoundError: langgraph_sta_recovery.simulation`。

- [ ] **步骤 3：实现最小模型和专用设置**

```python
class SimulationSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    zhipu_api_key: SecretStr
    zhipu_base_url: AnyHttpUrl
    zhipu_chat_model: str
    simulation_root: Path = Path(".data/simulation")
    simulation_operator: str = "simulation-operator"

    @property
    def checkpoint_path(self) -> Path:
        return self.simulation_root / "checkpoints.sqlite"


class ConfirmedSimulationInput(BaseModel):
    old_sta_name: str
    new_sta_name: str
    target_skus: tuple[str, ...]
    reason: str
    profile: SimulationProfile = SimulationProfile.SUCCESS

    @model_validator(mode="after")
    def validate_business_keys(self):
        if self.old_sta_name == self.new_sta_name:
            raise ValueError("old and new STA names must differ")
        if not self.target_skus:
            raise ValueError("at least one target SKU is required")
        return self
```

`SimulationWorld` 必须包含领域快照列表、当前上传/配送状态、shipment 集合、发布事件、幂等执行结果、查询计数和原始数据副本；所有可变集合使用 `Field(default_factory=...)`。

- [ ] **步骤 4：运行模型测试验证通过**

运行：`.venv/bin/pytest tests/test_simulation_store_and_factory.py -q`

预期：PASS。

- [ ] **步骤 5：提交模型边界**

```bash
git add src/langgraph_sta_recovery/simulation tests/test_simulation_store_and_factory.py
git commit -m "feat: define STA simulation models"
```

### 任务 2：实现案件存储与合成场景工厂

**文件：**
- 创建：`src/langgraph_sta_recovery/simulation/store.py`
- 创建：`src/langgraph_sta_recovery/simulation/factory.py`
- 修改：`tests/test_simulation_store_and_factory.py`

- [ ] **步骤 1：编写原子持久化和场景生成失败测试**

```python
def test_factory_generates_target_retained_and_empty_box(tmp_path):
    world = build_simulation_world(
        thread_id="SIM-1",
        case=ConfirmedSimulationInput(
            old_sta_name="OLD",
            new_sta_name="NEW",
            target_skus=("SKU-A",),
            reason="remove",
        ),
    )
    assert {p.sku for p in world.products} == {"SKU-A", "SIM-RETAINED-SKU"}
    assert len(world.picking_details) == 2
    assert len(world.boxes) == 2

    store = SimulationCaseStore(tmp_path)
    store.save(world)
    assert store.load("SIM-1") == world
    assert [item.thread_id for item in store.list_cases()] == ["SIM-1"]
```

- [ ] **步骤 2：运行测试验证缺少工厂和存储实现**

运行：`.venv/bin/pytest tests/test_simulation_store_and_factory.py -q`

预期：FAIL，无法导入 `build_simulation_world` 或 `SimulationCaseStore`。

- [ ] **步骤 3：实现确定性场景工厂和原子 JSON 存储**

```python
def save(self, world: SimulationWorld) -> None:
    target = self.case_path(world.thread_id)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(".json.tmp")
    temporary.write_text(world.model_dump_json(indent=2), encoding="utf-8")
    temporary.replace(target)
```

工厂为每个目标 SKU 生成商品、明细和独立箱子，再生成一个保留商品及保留箱子；所有业务 ID 确定性分配，方便最终数据差异阅读。

- [ ] **步骤 4：运行存储和工厂测试**

运行：`.venv/bin/pytest tests/test_simulation_store_and_factory.py -q`

预期：PASS。

- [ ] **步骤 5：提交本地模拟世界**

```bash
git add src/langgraph_sta_recovery/simulation/store.py src/langgraph_sta_recovery/simulation/factory.py tests/test_simulation_store_and_factory.py
git commit -m "feat: persist synthetic STA scenarios"
```

### 任务 3：实现持久化模拟业务适配器

**文件：**
- 创建：`src/langgraph_sta_recovery/simulation/adapters.py`
- 创建：`tests/test_simulation_adapters.py`

- [ ] **步骤 1：编写快照、事务和消息失败测试**

```python
def test_simulated_repair_changes_world_and_is_idempotent(simulation_case):
    services = build_simulation_services(simulation_case.store, "SIM-1", FakeExplainer())
    snapshot = services.queries.load_repair_snapshot(
        tenant_id="simulation",
        inbound_plan_id="SIM-OLD-ID",
        target_skus=("SKU-A",),
    )
    plan = build_plan(snapshot)
    first = services.repair.execute_remove_skus(
        tenant_id="simulation",
        plan=plan,
        approved_snapshot_hash=plan.snapshot_hash,
        idempotency_key="SIM-1:1:repair",
    )
    second = services.repair.execute_remove_skus(
        tenant_id="simulation",
        plan=plan,
        approved_snapshot_hash=plan.snapshot_hash,
        idempotency_key="SIM-1:1:repair",
    )
    world = simulation_case.store.load("SIM-1")
    assert first == second
    assert "SKU-A" not in {item.sku for item in world.products}
    assert services.repair.verify_repair(tenant_id="simulation", plan=plan) == ()
```

同时断言：空箱删除、保留商品迁移、保留箱映射清空、重复消息幂等。

- [ ] **步骤 2：运行适配器测试确认失败**

运行：`.venv/bin/pytest tests/test_simulation_adapters.py -q`

预期：FAIL，模拟适配器尚未定义。

- [ ] **步骤 3：实现四个端口和服务工厂**

```python
def build_simulation_services(
    store: SimulationCaseStore,
    thread_id: str,
    explainer: PlanExplainer,
) -> RecoveryServices:
    return RecoveryServices(
        queries=SimulatedQueryPort(store, thread_id),
        lingxing=SimulatedLingxingPort(store, thread_id),
        repair=SimulatedRepairRepository(store, thread_id),
        publisher=SimulatedEventPublisher(store, thread_id),
        explainer=explainer,
    )
```

所有读取和修改都必须通过 `store.load()` / `store.save()`，确保 Graph 暂停和进程重启后仍能恢复相同模拟世界。

- [ ] **步骤 4：运行适配器测试验证通过**

运行：`.venv/bin/pytest tests/test_simulation_adapters.py -q`

预期：PASS。

- [ ] **步骤 5：提交模拟适配器**

```bash
git add src/langgraph_sta_recovery/simulation/adapters.py tests/test_simulation_adapters.py
git commit -m "feat: simulate STA integration ports"
```

### 任务 4：实现真实 Graph 的模拟运行器与自动恢复

**文件：**
- 创建：`src/langgraph_sta_recovery/simulation/runner.py`
- 创建：`tests/test_simulation_runner.py`

- [ ] **步骤 1：编写审批和自动完成失败测试**

```python
def test_runner_pauses_for_real_approval_then_completes(tmp_path, fake_explainer):
    runner = make_runner(tmp_path, fake_explainer)
    started = runner.start(confirmed_case())
    assert started.interrupt_kind == "approval"
    assert runner.store.load(started.thread_id).repair_executions == {}

    completed = runner.resume_approval(
        thread_id=started.thread_id,
        action="approve",
        approved_by="tester",
    )
    assert completed.workflow_stage == "completed"
    assert completed.interrupt_kind is None
    assert runner.store.load(started.thread_id).published_messages
```

补充拒绝零写入、审批后快照变化重新审批、上传重试、旧 shipment 不误判和配送超限转人工测试。

- [ ] **步骤 2：运行运行器测试确认失败**

运行：`.venv/bin/pytest tests/test_simulation_runner.py -q`

预期：FAIL，`SimulationRunner` 尚未定义。

- [ ] **步骤 3：实现 `SimulationWorldAdvancer` 和 `SimulationRunner`**

```python
def _auto_drive(self, graph, thread_id: str, result: dict) -> SimulationRunResult:
    for _ in range(self.max_auto_steps):
        kind = interrupt_kind(result)
        if kind not in {"upload_wait", "delivery_wait"}:
            return self._summarize(thread_id, result)
        self.advancer.advance(thread_id, kind)
        result = graph.invoke(
            Command(resume={"action": "check"}),
            config={"configurable": {"thread_id": thread_id}},
        )
    raise SimulationLoopLimitError(thread_id)
```

`advance()` 根据发布次数和行为脚本更新失败、处理中、shipment 映射及重量完成状态；不得直接修改 LangGraph State。

- [ ] **步骤 4：运行运行器与现有 Graph 回归测试**

运行：`.venv/bin/pytest tests/test_simulation_runner.py tests/test_graph_approval.py tests/test_graph_recovery.py -q`

预期：PASS。

- [ ] **步骤 5：提交自动演练运行器**

```bash
git add src/langgraph_sta_recovery/simulation/runner.py tests/test_simulation_runner.py
git commit -m "feat: auto-drive simulated STA recovery"
```

### 任务 5：接入智谱自然语言整理

**文件：**
- 创建：`src/langgraph_sta_recovery/simulation/intake.py`
- 修改：`src/langgraph_sta_recovery/model.py`
- 创建：`tests/test_simulation_intake.py`

- [ ] **步骤 1：编写结构化解析边界失败测试**

```python
def test_issue_parser_returns_candidate_without_inventing_missing_fields():
    parser = ZhipuIssueParser(
        StubStructuredModel(
            {
                "old_sta_name": "OLD",
                "new_sta_name": None,
                "target_skus": ["SKU-A"],
                "reason": "remove",
                "profile": "success",
            }
        )
    )
    draft = parser.parse("旧单 OLD 的 SKU-A 有问题")
    assert draft.new_sta_name is None
    assert draft.missing_fields() == ("new_sta_name",)
```

- [ ] **步骤 2：运行测试确认解析器不存在**

运行：`.venv/bin/pytest tests/test_simulation_intake.py -q`

预期：FAIL。

- [ ] **步骤 3：抽取共享智谱模型构造器并实现解析器**

```python
def build_zhipu_chat_model(*, api_key: str, base_url: str, model: str) -> ChatOpenAI:
    return ChatOpenAI(
        api_key=api_key,
        base_url=base_url,
        model=model,
        temperature=0,
    )


class ZhipuIssueParser:
    def __init__(self, llm):
        self._structured = llm.with_structured_output(SimulationIntakeDraft)

    def parse(self, text: str) -> SimulationIntakeDraft:
        return self._structured.invoke(INPUT_EXTRACTION_PROMPT.format(issue=text))
```

提示词明确要求缺失字段返回 `null`，不得推测 STA、SKU 或数量。

- [ ] **步骤 4：运行输入解析和现有模型测试**

运行：`.venv/bin/pytest tests/test_simulation_intake.py tests/test_planning.py -q`

预期：PASS。

- [ ] **步骤 5：提交智谱输入边界**

```bash
git add src/langgraph_sta_recovery/simulation/intake.py src/langgraph_sta_recovery/model.py tests/test_simulation_intake.py
git commit -m "feat: structure simulated issues with Zhipu"
```

### 任务 6：实现长驻控制台和 CLI 命令

**文件：**
- 创建：`src/langgraph_sta_recovery/simulation/console.py`
- 修改：`src/langgraph_sta_recovery/cli.py`
- 创建：`tests/test_simulation_console.py`
- 修改：`tests/test_runtime_and_cli.py`

- [ ] **步骤 1：编写连续案件与 CLI 注册失败测试**

```python
def test_console_handles_case_then_returns_to_prompt(scripted_console):
    scripted_console.feed(
        "OLD 到 NEW，删除 SKU-A",
        "yes",
        "approve",
        "/list",
        "/exit",
    )
    scripted_console.run()
    assert "[SIMULATION]" in scripted_console.output
    assert "最终状态：COMPLETED" in scripted_console.output
    assert scripted_console.prompt_count("请输入异常问题") == 2


def test_cli_help_registers_demo_console():
    result = CliRunner().invoke(app, ["demo", "--help"])
    assert result.exit_code == 0
    assert "console" in result.stdout
```

- [ ] **步骤 2：运行控制台测试确认失败**

运行：`.venv/bin/pytest tests/test_simulation_console.py tests/test_runtime_and_cli.py -q`

预期：FAIL，`demo` 命令和控制台尚不存在。

- [ ] **步骤 3：实现可注入 I/O 的 REPL 和 Typer 子命令**

```python
demo_app = typer.Typer(help="Production-isolated local simulation tools.")
app.add_typer(demo_app, name="demo")


@demo_app.command("console")
def demo_console() -> None:
    settings = load_simulation_settings()
    run_simulation_console(settings)
```

`SimulationConsole` 通过构造参数接收 `input_fn`、`output_fn`、parser 和 runner；`/list`、`/inspect`、`/help` 不调用智谱。

- [ ] **步骤 4：运行控制台和 CLI 测试**

运行：`.venv/bin/pytest tests/test_simulation_console.py tests/test_runtime_and_cli.py -q`

预期：PASS。

- [ ] **步骤 5：提交长驻控制台**

```bash
git add src/langgraph_sta_recovery/simulation/console.py src/langgraph_sta_recovery/cli.py tests/test_simulation_console.py tests/test_runtime_and_cli.py
git commit -m "feat: add interactive STA simulation console"
```

### 任务 7：验证生产隔离、文档和真实启动

**文件：**
- 创建：`tests/test_simulation_safety.py`
- 修改：`README.md`

- [ ] **步骤 1：编写生产适配器隔离失败测试**

```python
def test_simulation_never_constructs_production_adapters(monkeypatch, simulation_console):
    def forbidden(*args, **kwargs):
        raise AssertionError("production adapter constructed")

    monkeypatch.setattr("langgraph_sta_recovery.runtime.open_runtime_resources", forbidden)
    monkeypatch.setattr("langgraph_sta_recovery.adapters.mysql.SqlAlchemyStaRepository", forbidden)
    monkeypatch.setattr("langgraph_sta_recovery.adapters.lingxing.LingxingGatewayClient", forbidden)
    monkeypatch.setattr("langgraph_sta_recovery.adapters.pulsar.PulsarEventPublisher", forbidden)
    simulation_console.run_one_approved_case()
```

- [ ] **步骤 2：运行安全测试并修复任何意外依赖**

运行：`.venv/bin/pytest tests/test_simulation_safety.py -q`

预期：PASS，完整模拟不调用生产构造入口。

- [ ] **步骤 3：更新 README**

增加：

```bash
uv run sta-recovery demo console
```

说明自然语言确认、审批、自动恢复、`/list`、`/inspect`、本地文件位置，以及“真实智谱是唯一网络调用”的安全边界。

- [ ] **步骤 4：执行完整验证**

运行：

```bash
.venv/bin/pytest -q
.venv/bin/ruff check .
.venv/bin/ruff format --check .
```

预期：全部测试通过，Ruff 无错误，所有文件已格式化。

- [ ] **步骤 5：执行真实智谱启动烟雾测试**

运行：`.venv/bin/sta-recovery demo console`

预期：显示 `[SIMULATION]` 提示符并等待输入；启动阶段不连接 MySQL、领星或 Pulsar。保留 PTY 会话，等待用户提供第一个模拟问题。

- [ ] **步骤 6：提交安全与文档**

```bash
git add tests/test_simulation_safety.py README.md
git commit -m "docs: explain safe STA simulation workflow"
```

