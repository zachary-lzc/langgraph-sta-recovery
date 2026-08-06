# STA 异常恢复 V1 实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 构建一个使用真实 MySQL、领星网关和 Pulsar 适配器的 LangGraph STA 异常恢复 V1；自动测试只使用 Fake Port，绝不访问真实业务系统。

**架构：** Graph 只依赖查询、事务、领星和消息发布 Port；运行时由 `.env` 创建真实 Adapter，测试时显式注入 Fake Adapter。数据库写入受 `ALLOW_DATABASE_WRITES`、人工审批、方案版本和快照哈希四重保护，上传与配送通过 checkpoint + interrupt 暂停，并使用相同 `thread_id` 恢复。

**技术栈：** Python 3.11+、uv、LangGraph、LangChain OpenAI、Pydantic、SQLAlchemy、PyMySQL、HTTPX、Pulsar Client、SQLite Checkpointer、Typer、pytest、Ruff。

---

## 文件结构

```text
langgraph-sta-recovery/
├── .env.example                         # 无密钥配置模板
├── .gitignore                           # 排除 .env、checkpoint、缓存和 IDE 文件
├── README.md                            # 安全启动、审批和恢复操作说明
├── pyproject.toml                       # uv 项目与依赖
├── uv.lock                              # 锁定依赖
├── docs/设计文档.md                     # 唯一总体设计文档
├── docs/superpowers/plans/
│   └── 2026-08-06-sta-recovery-v1.md    # 本实现计划
├── sql/
│   └── 001_recovery_execution.sql       # 幂等执行记录表
├── src/langgraph_sta_recovery/
│   ├── __init__.py
│   ├── config.py                        # 仅在运行时加载 .env
│   ├── schemas.py                       # 不可变业务值对象和枚举
│   ├── state.py                         # LangGraph State 与 reducer
│   ├── ports.py                         # Graph 依赖的 Protocol
│   ├── services.py                      # 运行时依赖容器
│   ├── model.py                         # 智谱/OpenAI 兼容模型工厂
│   ├── snapshot.py                      # 快照规范化和 SHA-256
│   ├── adapters/
│   │   ├── mysql.py                     # 真实查询与修复事务
│   │   ├── lingxing.py                  # 真实领星内部网关查询
│   │   └── pulsar.py                    # 真实 Topic 发布
│   ├── nodes/
│   │   ├── intake.py                    # 输入、上下文和证据
│   │   ├── planning.py                  # 方案、解释和验证
│   │   ├── approval.py                  # interrupt 审批与人工处理
│   │   ├── repair.py                    # 快照复验、事务和后验验证
│   │   ├── recovery.py                  # 上传/配送触发、等待和评估
│   │   └── terminal.py                  # 完成与取消
│   ├── graph.py                         # StateGraph 组装
│   └── cli.py                           # start、resume、inspect、db-init
└── tests/
    ├── conftest.py                      # Fake Ports；不加载 .env
    ├── test_config.py
    ├── test_state_and_snapshot.py
    ├── test_planning.py
    ├── test_mysql_repository.py
    ├── test_lingxing_adapter.py
    ├── test_pulsar_payload.py
    ├── test_graph_approval.py
    └── test_graph_recovery.py
```

### 任务 1：初始化 uv 项目和密钥边界

**文件：**
- 创建：`README.md`
- 创建：`.gitignore`
- 创建：`.env.example`
- 创建：`pyproject.toml`
- 创建：`src/langgraph_sta_recovery/__init__.py`
- 创建：`src/langgraph_sta_recovery/config.py`
- 创建：`tests/test_config.py`
- 移动：`../docs/STA异常恢复LangGraph设计文档.md` → `docs/设计文档.md`

- [ ] **步骤 1：创建独立 Git 仓库并完成 README 首次提交**

README 首行：

```markdown
# langgraph-sta-recovery
```

运行：

```bash
git init
git add README.md
git commit -m "first commit"
git branch -M main
git remote add origin git@github.com:zachary-lzc/langgraph-sta-recovery.git
```

- [ ] **步骤 2：创建 uv 配置和依赖声明**

`pyproject.toml` 必须声明：

```toml
[project]
name = "langgraph-sta-recovery"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
  "httpx[socks]>=0.28",
  "langchain-openai>=0.3",
  "langgraph>=1.0",
  "langgraph-checkpoint-sqlite>=2.0",
  "pulsar-client>=3.5",
  "pydantic>=2.10",
  "pydantic-settings>=2.7",
  "pymysql>=1.1",
  "rich>=13.9",
  "sqlalchemy>=2.0",
  "typer>=0.15",
]

[dependency-groups]
dev = ["pytest>=8.3", "pytest-cov>=6.0", "ruff>=0.9"]
```

- [ ] **步骤 3：先写配置失败测试**

```python
def test_runtime_settings_require_real_integration_values():
    with pytest.raises(ValidationError):
        RuntimeSettings(_env_file=None)


def test_secret_values_are_not_in_repr(valid_settings):
    assert "test-secret" not in repr(valid_settings)
```

运行：`uv run pytest tests/test_config.py -q`

预期：FAIL，因为 `RuntimeSettings` 尚不存在。

- [ ] **步骤 4：实现最小配置对象**

配置至少包括：

```python
class RuntimeSettings(BaseSettings):
    mysql_url: SecretStr
    lingxing_base_url: AnyHttpUrl
    lingxing_forwarded_for: str | None = None
    pulsar_service_url: str
    pulsar_auth_token: SecretStr | None = None
    zhipu_api_key: SecretStr
    zhipu_base_url: AnyHttpUrl
    zhipu_chat_model: str
    checkpoint_db_path: Path = Path(".data/checkpoints.sqlite")
    allow_database_writes: bool = False
```

`.env.example` 只放占位符；`.gitignore` 必须包含 `.env`、`.data/`、`.venv/`、`__pycache__/` 和 `.idea/`。

- [ ] **步骤 5：同步依赖并验证配置测试**

运行：`uv sync --dev && uv run pytest tests/test_config.py -q`

预期：PASS。

- [ ] **步骤 6：提交项目骨架**

```bash
git add .env.example .gitignore pyproject.toml uv.lock docs src tests
git commit -m "chore: initialize uv project and secure configuration"
```

### 任务 2：实现业务 Schema、State、快照和 Port

**文件：**
- 创建：`src/langgraph_sta_recovery/schemas.py`
- 创建：`src/langgraph_sta_recovery/state.py`
- 创建：`src/langgraph_sta_recovery/snapshot.py`
- 创建：`src/langgraph_sta_recovery/ports.py`
- 创建：`src/langgraph_sta_recovery/services.py`
- 创建：`tests/test_state_and_snapshot.py`

- [ ] **步骤 1：先写 reducer 和快照失败测试**

```python
def test_append_items_does_not_mutate_inputs():
    left = [{"event": "a"}]
    right = [{"event": "b"}]
    assert append_items(left, right) == [*left, *right]
    assert left == [{"event": "a"}]


def test_snapshot_hash_is_stable_when_rows_arrive_in_different_order(snapshot):
    reversed_snapshot = snapshot.model_copy(update={"products": tuple(reversed(snapshot.products))})
    assert calculate_snapshot_hash(snapshot) == calculate_snapshot_hash(reversed_snapshot)
```

运行：`uv run pytest tests/test_state_and_snapshot.py -q`

预期：FAIL，因为 State 和快照函数尚不存在。

- [ ] **步骤 2：实现 Pydantic 值对象和状态枚举**

至少定义：

```python
class ApprovalStatus(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    REVISION_REQUIRED = "revision_required"


class WorkflowStage(StrEnum):
    INTAKE = "intake"
    APPROVAL = "approval"
    REPAIR = "repair"
    UPLOAD_WAIT = "upload_wait"
    DELIVERY_WAIT = "delivery_wait"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
```

以及 `OldStaContext`、`NewStaContext`、`ProductSnapshot`、`PickingDetailSnapshot`、`BoxSnapshot`、`RepairSnapshot`、`RemovalRepairPlan`、`RepairExecutionResult`、`UploadProgress`、`BoxMatchingProgress`、`DeliveryProgress`、`PublishedMessage`。

- [ ] **步骤 3：实现 State 与 reducer**

```python
class StaRecoveryState(TypedDict, total=False):
    exception_id: str
    tenant_id: str
    old_sta_name: str
    new_sta_name: str
    target_skus: list[str]
    old_sta: dict[str, Any]
    new_sta: dict[str, Any]
    snapshot: dict[str, Any]
    snapshot_hash: str
    repair_plan: dict[str, Any]
    proposal_version: int
    approval_status: str
    repair_status: str
    upload_status: str
    matching_status: str
    delivery_status: str
    workflow_stage: str
    next_check_at: str | None
    audit_events: Annotated[list[dict[str, Any]], append_items]
    error: str | None
```

- [ ] **步骤 4：实现 Port 和依赖容器**

Protocol 必须覆盖设计文档中的 `StaRecoveryQueryPort`、`LingxingStaQueryPort`、`StaRepairRepository`、`StaRecoveryEventPublisher`；`RecoveryServices` 通过构造函数接收这些实现和方案解释器。

- [ ] **步骤 5：运行测试并提交**

运行：`uv run pytest tests/test_state_and_snapshot.py -q`

预期：PASS。

```bash
git add src/langgraph_sta_recovery tests/test_state_and_snapshot.py
git commit -m "feat: define STA recovery state and ports"
```

### 任务 3：实现真实 MySQL 查询和修复事务

**文件：**
- 创建：`sql/001_recovery_execution.sql`
- 创建：`src/langgraph_sta_recovery/adapters/__init__.py`
- 创建：`src/langgraph_sta_recovery/adapters/mysql.py`
- 创建：`tests/test_mysql_repository.py`

- [ ] **步骤 1：先写 SQL Adapter 失败测试**

测试使用 SQLAlchemy SQLite 临时数据库，创建与四张业务表兼容的最小字段集合，不读取 `.env`：

```python
def test_load_snapshot_collects_all_target_details(sqlite_repository):
    snapshot = sqlite_repository.load_repair_snapshot(
        tenant_id="test",
        inbound_plan_id="old-id",
        target_skus=("SKU-A", "SKU-B"),
    )
    assert {p.sku for p in snapshot.target_products} == {"SKU-A", "SKU-B"}
    assert sum(d.total_number for d in snapshot.target_details) == 5


def test_execute_remove_skus_is_atomic_and_idempotent(sqlite_repository, approved_plan):
    first = sqlite_repository.execute_remove_skus(
        tenant_id="test",
        plan=approved_plan,
        approved_snapshot_hash=approved_plan.snapshot_hash,
        idempotency_key="EX-1:1:repair",
    )
    second = sqlite_repository.execute_remove_skus(
        tenant_id="test",
        plan=approved_plan,
        approved_snapshot_hash=approved_plan.snapshot_hash,
        idempotency_key="EX-1:1:repair",
    )
    assert first == second
```

运行：`uv run pytest tests/test_mysql_repository.py -q`

预期：FAIL，因为 MySQL Adapter 尚不存在。

- [ ] **步骤 2：实现只读查询**

使用 SQLAlchemy `text()` 和参数绑定，禁止拼接用户输入。查询必须覆盖：

```text
load_old_sta_context
load_repair_snapshot
load_upload_progress
load_box_matching_progress
load_delivery_progress
```

业务库由 `MYSQL_URL` 选择，`tenant_id` 仅用于审计，不能动态拼接数据库名。

- [ ] **步骤 3：实现幂等表迁移**

```sql
CREATE TABLE IF NOT EXISTS langgraph_sta_recovery_execution (
    idempotency_key VARCHAR(191) PRIMARY KEY,
    exception_id VARCHAR(64) NOT NULL,
    proposal_version INT NOT NULL,
    snapshot_hash CHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    result_json JSON NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
```

- [ ] **步骤 4：实现受保护事务**

执行顺序必须与设计文档一致：锁定并重算快照、迁移波次、迁移保留商品、删除目标明细、删除目标商品、删除空箱、重置保留箱 `update_weight_flag=0`、写幂等记录、提交。任何异常由 SQLAlchemy transaction 回滚。

入口必须检查：

```python
if not self.allow_database_writes:
    raise DatabaseWritesDisabled("Set ALLOW_DATABASE_WRITES=true after review")
```

- [ ] **步骤 5：运行测试并提交**

运行：`uv run pytest tests/test_mysql_repository.py -q`

预期：PASS，并验证关闭写权限时数据库无变化。

```bash
git add sql src/langgraph_sta_recovery/adapters tests/test_mysql_repository.py
git commit -m "feat: add guarded MySQL recovery repository"
```

### 任务 4：实现真实领星查询与 Pulsar 发布

**文件：**
- 创建：`src/langgraph_sta_recovery/adapters/lingxing.py`
- 创建：`src/langgraph_sta_recovery/adapters/pulsar.py`
- 创建：`tests/test_lingxing_adapter.py`
- 创建：`tests/test_pulsar_payload.py`

- [ ] **步骤 1：先写领星响应解析失败测试**

```python
def test_find_new_sta_requires_one_exact_name(httpx_mock):
    httpx_mock.add_response(
        json={
            "isSuccess": True,
            "data": {
                "records": [{"inboundPlanId": "new-id", "planName": "NEW-STA", "status": "WORKING"}]
            },
        }
    )
    result = client.find_new_sta_by_exact_name(sid=1001, inbound_plan_name="NEW-STA")
    assert result.inbound_plan_id == "new-id"


def test_find_new_sta_rejects_multiple_exact_matches(httpx_mock):
    httpx_mock.add_response(
        json={
            "isSuccess": True,
            "data": {
                "records": [
                    {"inboundPlanId": "new-id-1", "planName": "NEW-STA", "status": "WORKING"},
                    {"inboundPlanId": "new-id-2", "planName": "NEW-STA", "status": "WORKING"},
                ]
            },
        }
    )
    with pytest.raises(AmbiguousNewStaError):
        client.find_new_sta_by_exact_name(sid=1001, inbound_plan_name="NEW-STA")
```

运行：`uv run pytest tests/test_lingxing_adapter.py -q`

预期：FAIL，因为领星 Adapter 尚不存在。

- [ ] **步骤 2：实现领星网关接口**

实现并严格解析当前 Java Feign 契约：

```text
POST /lingxing/amzStaServer/openapi/inbound-plan/page
POST /lingxing/amzStaServer/openapi/inbound-plan/detail
POST /lingxing/amzStaServer/openapi/inbound-plan/listInboundPlanGroupPacking
POST /lingxing/amzStaServer/openapi/task-plan/operate
```

`find_new_sta_by_exact_name` 用 `sid + planName` 查询后再次做完整字符串相等过滤；包装组为零个或多个都阻断自动修复，当前版本只接受一个包装组。

- [ ] **步骤 3：先写 Pulsar payload 失败测试**

```python
def test_upload_message_is_wave_number():
    assert build_upload_message("WP-1") == "WP-1"


def test_delivery_message_matches_java_dto():
    assert build_delivery_message("WP-1", "new-id") == {
        "taskId": None,
        "inboundPlanId": "new-id",
        "sid": None,
        "inboundPlanName": None,
        "packingGroupId": None,
        "wavePickingNo": "WP-1",
        "retryCount": 0,
        "businessType": 0,
        "shipmentIds": None,
    }
```

运行：`uv run pytest tests/test_pulsar_payload.py -q`

预期：FAIL，因为消息构造函数尚不存在。

- [ ] **步骤 4：实现 Pulsar Publisher**

运行时使用 `PULSAR_SERVICE_URL` 和可选 `PULSAR_AUTH_TOKEN`；上传 Topic 使用字符串 Schema，配送 Topic 使用与 Java `ShipmentTaskStatusCheckDTO` 字段一致的 JSON Schema。Producer 创建与关闭集中在 Adapter 生命周期中。

- [ ] **步骤 5：运行测试并提交**

运行：`uv run pytest tests/test_lingxing_adapter.py tests/test_pulsar_payload.py -q`

预期：PASS；HTTP 和 Pulsar 均为测试替身，没有真实网络调用。

```bash
git add src/langgraph_sta_recovery/adapters tests/test_lingxing_adapter.py tests/test_pulsar_payload.py
git commit -m "feat: connect Lingxing queries and Pulsar events"
```

### 任务 5：实现规划、审批、事务和补偿 Graph

**文件：**
- 创建：`src/langgraph_sta_recovery/model.py`
- 创建：`src/langgraph_sta_recovery/nodes/__init__.py`
- 创建：`src/langgraph_sta_recovery/nodes/intake.py`
- 创建：`src/langgraph_sta_recovery/nodes/planning.py`
- 创建：`src/langgraph_sta_recovery/nodes/approval.py`
- 创建：`src/langgraph_sta_recovery/nodes/repair.py`
- 创建：`src/langgraph_sta_recovery/nodes/recovery.py`
- 创建：`src/langgraph_sta_recovery/nodes/terminal.py`
- 创建：`src/langgraph_sta_recovery/graph.py`
- 创建：`tests/test_planning.py`
- 创建：`tests/test_graph_approval.py`
- 创建：`tests/test_graph_recovery.py`

- [ ] **步骤 1：先写确定性方案失败测试**

```python
def test_plan_removes_all_target_rows_and_resets_surviving_boxes(snapshot):
    plan = build_removal_plan(snapshot, new_sta)
    assert plan.delete_product_ids == (101, 102)
    assert plan.delete_detail_ids == (201, 202, 203)
    assert plan.reset_box_ids == (301, 302)
```

运行：`uv run pytest tests/test_planning.py -q`

预期：FAIL，因为方案节点尚不存在。

- [ ] **步骤 2：实现 intake、planning 和解释器**

AI 仅生成 `plan_explanation`，不能改变 `RemovalRepairPlan`。真实模型使用：

```python
ChatOpenAI(
    api_key=settings.zhipu_api_key.get_secret_value(),
    base_url=str(settings.zhipu_base_url),
    model=settings.zhipu_chat_model,
    temperature=0,
)
```

测试注入 `FakePlanExplainer`。

- [ ] **步骤 3：先写审批暂停与恢复失败测试**

```python
def test_graph_pauses_before_database_write(graph, fake_services):
    result = graph.invoke(valid_input, config={"configurable": {"thread_id": "EX-1"}})
    assert result["__interrupt__"]
    assert fake_services.repair.calls == []


def test_rejected_plan_never_writes(graph, fake_services):
    graph.invoke(valid_input, config=config)
    final = graph.invoke(Command(resume={"decision": "reject"}), config=config)
    assert final["workflow_stage"] == "cancelled"
    assert fake_services.repair.calls == []
```

运行：`uv run pytest tests/test_graph_approval.py -q`

预期：FAIL，因为 Graph 尚不存在。

- [ ] **步骤 4：实现 approval、repair 和固定安全顺序**

批准后必须依次执行：

```text
request_approval interrupt
→ refresh_and_compare_snapshot
→ execute_repair_transaction
→ verify_repair_result
```

审批版本与当前方案版本不一致时必须阻断。

- [ ] **步骤 5：先写双层补偿失败测试**

```python
def test_upload_wait_resumes_with_same_thread_and_triggers_delivery(graph, fakes):
    approve_repair(graph)
    assert current_interrupt(graph).value["kind"] == "upload_wait"
    fakes.query.upload_complete = True
    fakes.query.all_boxes_match_new_shipments = True
    graph.invoke(Command(resume={"action": "check"}), config=config)
    assert current_interrupt(graph).value["kind"] == "delivery_wait"


def test_old_non_empty_fba_mapping_does_not_count_as_new_match(graph, fakes):
    approve_repair(graph)
    fakes.query.box_shipment_ids = {301: "OLD-SHIPMENT"}
    fakes.query.new_shipment_ids = frozenset({"NEW-SHIPMENT"})
    graph.invoke(Command(resume={"action": "check"}), config=config)
    snapshot = graph.get_state(config)
    assert snapshot.values["matching_status"] != "matched"
    assert fakes.publisher.delivery_messages == []
```

运行：`uv run pytest tests/test_graph_recovery.py -q`

预期：FAIL，因为恢复 Node 尚不存在。

- [ ] **步骤 6：实现上传/配送等待、Command 路由和有界重试**

`trigger_upload_recovery` 和 `trigger_delivery_recovery` 是唯一发布节点。等待节点使用 `interrupt()` 返回 `kind`、`next_check_at` 和 `attempts`；恢复后查询真实状态。匹配成功必须校验 shipment 集合，配送成功必须校验本轮重置后的 `update_weight_flag == 1`。

- [ ] **步骤 7：运行 Graph 测试并提交**

运行：

```bash
uv run pytest tests/test_planning.py tests/test_graph_approval.py tests/test_graph_recovery.py -q
```

预期：PASS。

```bash
git add src/langgraph_sta_recovery tests
git commit -m "feat: assemble resumable STA recovery graph"
```

### 任务 6：实现安全 CLI、操作文档和完整验证

**文件：**
- 创建：`src/langgraph_sta_recovery/cli.py`
- 修改：`pyproject.toml`
- 修改：`README.md`
- 创建：`tests/test_cli.py`

- [ ] **步骤 1：先写 CLI 安全失败测试**

```python
def test_start_requires_explicit_environment_configuration(runner):
    result = runner.invoke(app, ["start", "--old-sta", "OLD", "--new-sta", "NEW", "--sku", "SKU-A"])
    assert result.exit_code != 0
    assert "MYSQL_URL" in result.output


def test_approve_requires_live_write_confirmation(runner, configured_env):
    result = runner.invoke(app, ["resume", "EX-1", "--decision", "approve"])
    assert result.exit_code != 0
    assert "--confirm-live-write" in result.output
```

运行：`uv run pytest tests/test_cli.py -q`

预期：FAIL，因为 CLI 尚不存在。

- [ ] **步骤 2：实现 CLI**

命令：

```text
sta-recovery db-init --confirm-schema-write
sta-recovery start --exception-id EX-20260806-001 --old-sta OLD-STA --new-sta NEW-STA --sku SKU-A
sta-recovery inspect EXCEPTION_ID
sta-recovery resume EXCEPTION_ID --decision approve --confirm-live-write
sta-recovery resume EXCEPTION_ID --decision reject
sta-recovery resume EXCEPTION_ID --action check
```

Checkpoint 使用 `.env` 中 `CHECKPOINT_DB_PATH`。CLI 日志不能打印连接 URL、令牌或 API Key。

- [ ] **步骤 3：完善 README**

README 必须明确：

- `cp .env.example .env` 后由用户填写真实配置。
- 测试不会加载 `.env`，也不会连接真实系统。
- 第一次只运行 `start` 审查方案，不批准写库。
- 批准前备份数据库并设置 `ALLOW_DATABASE_WRITES=true`。
- `db-init`、`approve` 均需要额外显式确认参数。
- `.env` 永远不提交。

- [ ] **步骤 4：运行完整测试与静态检查**

运行：

```bash
uv run pytest -q
uv run ruff check .
uv run ruff format --check .
```

预期：全部退出码为 0。

- [ ] **步骤 5：扫描密钥和敏感文件**

运行：

```bash
git status --short
git ls-files | rg '(^|/)\.env$|checkpoints\.sqlite|\.data/'
rg -n 'sk-[A-Za-z0-9]|mysql\+pymysql://[^<]|pulsar_auth_token\s*=\s*[^<]' --glob '!uv.lock' .
```

预期：Git 不跟踪 `.env`、checkpoint 或真实密钥；扫描只允许 `.env.example` 中的明显占位符。

- [ ] **步骤 6：提交并推送 main**

```bash
git add README.md pyproject.toml src tests
git commit -m "docs: add safe local operation guide"
git push -u origin main
```

推送前再次运行完整测试和密钥扫描。远程必须严格等于：

```text
git@github.com:zachary-lzc/langgraph-sta-recovery.git
```

## 计划自检结果

- 规格覆盖：State、Reducer、Node、Edge、Conditional Edge、Command、interrupt、checkpointer、循环、重试、真实查询、事务、Pulsar 和人工审批均有对应任务。
- 密钥边界：运行时只从 `.env` 加载；测试显式禁用 `.env`；`.gitignore` 和推送前扫描双重防护。
- 数据安全：测试只使用 Fake/临时 SQLite；真实写库默认关闭；审批恢复还需要 CLI 显式确认。
- 类型一致性：`RepairSnapshot`、`RemovalRepairPlan`、`RecoveryServices` 和四个 Port 的名称在各任务中保持一致。
- 范围控制：V1 不实现 Web UI、自动调度服务、SKU 部分减量或替换；CLI 通过 interrupt/resume 展示完整核心流程。
