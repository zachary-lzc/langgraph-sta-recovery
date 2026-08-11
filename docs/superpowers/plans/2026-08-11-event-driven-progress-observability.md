# STA 恢复事件驱动进度观测实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 将 Java 配送链的真实步骤以幂等进度事件送入 LangGraph，使飞书能够按 shipment 展示进度、关键里程碑自动恢复同一 `thread_id`，且终态“检查进度”不再返回 409。

**架构：** Python 在现有业务消息 properties 中写入恢复关联标识；Java 从消息 properties 读取并向下游透传，在每个外部调用边界把事实写入 MySQL Outbox，由独立 Relay 发布 `sta_recovery_progress`。Python 后台 Consumer 先幂等落库，再在同一线程锁内校验 checkpoint 和业务表后恢复 Graph；完整事件留在事件表，LangGraph State 只保存有界摘要。飞书仍只调用 Python HTTP API，从安全摘要渲染 shipment 明细。

**技术栈：** Python 3.11、LangGraph 1.x、FastAPI、Pydantic 2、SQLAlchemy 2、Pulsar Client；Java 8、Spring Boot、MyBatis/JdbcTemplate、Apache Pulsar；飞书卡片 v2、JUnit 5、pytest。

---

## 代码库与实施顺序

| 代号 | 代码库 | 当前分支 | 职责 |
|---|---|---|---|
| `PY` | `/Users/lizhichao/Documents/langchain/langgraph-sta-recovery` | `codex/full-sta-migration` | 事件合同、事件表、Consumer、LangGraph 自动恢复、HTTP 安全摘要 |
| `SCM` | `/Users/lizhichao/code_project/scm/jongio-admin-cloud` | 实施前确认当前业务分支 | correlation 透传、进度 Outbox、真实步骤埋点、Relay |
| `FS` | `/Users/lizhichao/code_project/yipeng` | `develop/lzc` | 飞书 shipment 进度卡片 |

任务必须按 1→8 执行。每个任务开始与提交前都运行 `git status --short` 和 `git diff --name-only`，保留用户已有修改，只暂存该任务“文件”清单中的路径。每个任务完成后在对应代码库单独提交，禁止把三个仓库混成一个提交。

## 文件结构

### Python（PY）

- 创建 `src/langgraph_sta_recovery/progress/__init__.py`：导出进度领域类型。
- 创建 `src/langgraph_sta_recovery/progress/models.py`：事件版本、阶段、状态、确定性 ID 和安全校验。
- 创建 `src/langgraph_sta_recovery/progress/store.py`：追加事件、MySQL 8 窗口聚合、shipment 箱数摘要。
- 创建 `src/langgraph_sta_recovery/progress/coordinator.py`：事件落库后的 checkpoint 门禁与自动恢复决策。
- 创建 `src/langgraph_sta_recovery/progress/consumer.py`：Pulsar 后台消费生命周期。
- 创建 `sql/002_recovery_progress_event.sql`：Python 事件表 DDL。
- 修改 `src/langgraph_sta_recovery/config.py`：Progress Topic、subscription、DLQ 配置。
- 修改 `src/langgraph_sta_recovery/adapters/pulsar.py`：现有命令加入三项 correlation properties。
- 修改 `src/langgraph_sta_recovery/ports.py`、`nodes/recovery.py`：把 `thread_id` 和方案版本传到发布端。
- 修改 `src/langgraph_sta_recovery/runtime.py`：在 per-thread lock 内原子记录进度与条件恢复。
- 修改 `src/langgraph_sta_recovery/state.py`：只增加三个有界摘要字段。
- 修改 `src/langgraph_sta_recovery/conversation/service.py`、`conversation/render.py`：幂等检查与进度摘要合并。
- 修改 `src/langgraph_sta_recovery/api.py`、`cli.py`：装配 ProgressStore、Consumer，并初始化新表。
- 创建 `tests/test_progress_models.py`、`test_progress_store.py`、`test_progress_coordinator.py`、`test_progress_consumer.py`。
- 修改 `tests/test_pulsar_payload.py`、`test_conversation_service.py`、`test_runtime_and_cli.py`、`test_api.py`。

### 供应链 Java（SCM）

- 创建 `jongio-storage/jongio-storage-server/src/main/resources/sqls/sta_recovery_progress_outbox.sql`：Java Outbox DDL。
- 修改 `jongio-storage/jongio-storage-entity/src/main/java/com/github/jongio/storage/enumeration/PulsarTopicEnum.java`：新增 Progress Topic。
- 创建 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryCorrelation.java`：读取/校验/透传 properties。
- 创建 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressEvent.java`：与 Python 一致的 Java 8 POJO。
- 创建 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressRecorder.java`：确定性事件 ID、脱敏、幂等写 Outbox。
- 创建 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressOutboxRepository.java`：`INSERT IGNORE`、租约领取、发送结果更新。
- 创建 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressOutboxRecord.java`：Relay 领取记录的不可变数据载体。
- 创建 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressOutboxRelay.java`：独立定时发布，失败只重试 Outbox。
- 创建 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressConfiguration.java`：仅启用 Progress Outbox 调度。
- 创建 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/recovery/CorrelatedPulsarSender.java` 与 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/recovery/DefaultCorrelatedPulsarSender.java`：弥补现有 `PulsarTemplate` 不支持 properties 的缺口。
- 修改 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/products/ConfirmStaDeliveryServiceService.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/products/LxUpdateShipmentPackingService.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/products/LxUpdateShipmentPackingV2Service.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/products/StaCreateNoticeService.java`：增加不破坏旧调用方的 correlation overload。
- 修改 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/StaUploadPackingPulsarListener.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/handler/UploadPackingTaskHandler.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/StaShipmentCreatePulsarListener.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/handler/CreateShipmentTaskHandler.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/StaShipmentStatusCheckPulsarListener.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/handler/ConfirmShipmentResultQueryHandler.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/StaMatchBoxPulsarListener.java`：上传/创建/匹配链路的 properties 透传和里程碑。
- 修改 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/UploadStaDeliveryPulsarListener.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/ConfirmStaDeliveryPulsarListener.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/UpdateShipmentPackingPulsarListenerV2.java`、`jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/handler/UpdateShipmentInfoTaskHandler.java`：配送四阶段事实埋点和 properties 透传。
- 修改 `jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/UpdateShipmentPackingPulsarListener.java`：保留箱规失败重试路径上的 correlation。
- 修改 `jongio-storage/jongio-storage-biz/pom.xml`：补测试依赖。
- 创建 `jongio-storage/jongio-storage-biz/src/test/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryCorrelationTest.java`。
- 创建 `jongio-storage/jongio-storage-biz/src/test/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressEventTest.java`。
- 创建 `jongio-storage/jongio-storage-biz/src/test/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressRecorderTest.java`。
- 创建 `jongio-storage/jongio-storage-biz/src/test/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressOutboxRelayTest.java`。
- 创建 `jongio-storage/jongio-storage-biz/src/test/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressFlowTest.java`。

### 飞书 Java（FS）

- 修改 `yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java`：按 shipment 渲染安全进度，最多 20 条。
- 修改 `yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuServiceTest.java`：完成、处理中、失败、截断和无按钮测试。

---

### 任务 1：建立 Python 进度事件合同与 DDL

**文件：**
- 创建：`PY/src/langgraph_sta_recovery/progress/__init__.py`
- 创建：`PY/src/langgraph_sta_recovery/progress/models.py`
- 创建：`PY/sql/002_recovery_progress_event.sql`
- 创建：`PY/tests/test_progress_models.py`
- 修改：`PY/src/langgraph_sta_recovery/cli.py`
- 修改：`PY/tests/test_runtime_and_cli.py`

- [ ] **步骤 1：编写事件合同失败测试**

```python
def test_progress_event_requires_shipment_for_shipment_stage() -> None:
    with pytest.raises(ValidationError, match="shipment_id"):
        ProgressEvent.model_validate(valid_event(stage="delivery_date", shipment_id=None))


def test_progress_event_rejects_secret_detail() -> None:
    with pytest.raises(ValidationError, match="sensitive"):
        ProgressEvent.model_validate(valid_event(detail_summary="Authorization: Bearer secret"))


def test_event_id_is_cross_language_stable() -> None:
    event = ProgressEvent.model_validate(valid_event(event_id=EXPECTED_EVENT_ID))
    assert event.event_id == EXPECTED_EVENT_ID
```

固定测试向量使用：

```python
EXPECTED_EVENT_ID = hashlib.sha256(
    b"EX-1:1:delivery:1|delivery_date|sh-1|1|succeeded"
).hexdigest()
```

- [ ] **步骤 2：运行测试并确认因模块不存在而失败**

运行：`cd /Users/lizhichao/Documents/langchain/langgraph-sta-recovery && uv run pytest tests/test_progress_models.py -q`

预期：FAIL，包含 `ModuleNotFoundError: langgraph_sta_recovery.progress`。

- [ ] **步骤 3：实现最小事件模型**

`models.py` 必须包含以下实际合同：

```python
from datetime import datetime
from enum import StrEnum
from hashlib import sha256
from typing import Literal

from pydantic import BaseModel, Field, field_validator, model_validator


class ProgressStage(StrEnum):
    PACKING_UPLOAD = "packing_upload"
    SHIPMENT_MATCHING = "shipment_matching"
    TRANSPORT_LIST = "transport_list"
    DELIVERY_DATE = "delivery_date"
    DELIVERY_CONFIRMATION = "delivery_confirmation"
    PACKING_WEIGHT_UPDATE = "packing_weight_update"
    PACKING_WEIGHT_COMPLETED = "packing_weight_completed"


class ProgressEventStatus(StrEnum):
    STARTED = "started"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


SHIPMENT_STAGES = frozenset(ProgressStage) - {ProgressStage.PACKING_UPLOAD}


def deterministic_event_id(
    idempotency_key: str,
    stage: ProgressStage,
    shipment_id: str | None,
    attempt: int,
    status: ProgressEventStatus,
) -> str:
    source = "|".join((idempotency_key, stage.value, shipment_id or "", str(attempt), status.value))
    return sha256(source.encode("utf-8")).hexdigest()


class ProgressEvent(BaseModel):
    schema_version: Literal[1]
    event_id: str = Field(min_length=64, max_length=64)
    thread_id: str = Field(min_length=1, max_length=64)
    idempotency_key: str = Field(min_length=1, max_length=191)
    proposal_version: int = Field(ge=1)
    wave_picking_no: str = Field(min_length=1, max_length=64)
    inbound_plan_id: str = Field(min_length=1, max_length=64)
    shipment_id: str | None = Field(default=None, max_length=64)
    stage: ProgressStage
    status: ProgressEventStatus
    attempt: int = Field(ge=1)
    detail_code: str | None = Field(default=None, max_length=64)
    detail_summary: str | None = Field(default=None, max_length=500)
    occurred_at: datetime

    @field_validator("detail_summary")
    @classmethod
    def reject_sensitive_detail(cls, value: str | None) -> str | None:
        lowered = (value or "").lower()
        forbidden = ("authorization", "token", "password", "secret", "mysql://", "pulsar://")
        if any(item in lowered for item in forbidden):
            raise ValueError("detail_summary contains sensitive content")
        return value

    @model_validator(mode="after")
    def validate_identity(self) -> "ProgressEvent":
        if self.stage in SHIPMENT_STAGES and not self.shipment_id:
            raise ValueError("shipment_id is required for shipment stage")
        expected = deterministic_event_id(
            self.idempotency_key, self.stage, self.shipment_id, self.attempt, self.status
        )
        if self.event_id != expected:
            raise ValueError("event_id does not match event fields")
        return self
```

- [ ] **步骤 4：创建事件表 DDL，并让 `db-init` 顺序执行 001 与 002**

`sql/002_recovery_progress_event.sql`：

```sql
CREATE TABLE IF NOT EXISTS langgraph_sta_recovery_progress_event (
    event_id VARCHAR(191) NOT NULL,
    thread_id VARCHAR(64) NOT NULL,
    idempotency_key VARCHAR(191) NOT NULL,
    proposal_version INT NOT NULL,
    wave_picking_no VARCHAR(64) NOT NULL,
    inbound_plan_id VARCHAR(64) NOT NULL,
    shipment_id VARCHAR(64) NULL,
    stage VARCHAR(48) NOT NULL,
    status VARCHAR(24) NOT NULL,
    attempt INT NOT NULL,
    detail_code VARCHAR(64) NULL,
    detail_summary VARCHAR(500) NULL,
    occurred_at DATETIME(3) NOT NULL,
    received_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (event_id),
    KEY idx_progress_thread_version_time (thread_id, proposal_version, occurred_at),
    KEY idx_progress_thread_shipment_stage (thread_id, shipment_id, stage, attempt)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;
```

`db-init` 使用显式列表 `("001_recovery_execution.sql", "002_recovery_progress_event.sql")`，任一文件失败则命令失败，输出只列已创建的表名，不输出连接信息。

- [ ] **步骤 5：运行模型、CLI 与全量 Python 测试**

运行：

```bash
uv run pytest tests/test_progress_models.py tests/test_runtime_and_cli.py -q
uv run pytest -q
uv run ruff check .
```

预期：新测试 PASS；全量测试不少于当前 189 项且全部 PASS；Ruff 无错误。

- [ ] **步骤 6：提交 Python 事件合同**

```bash
git add src/langgraph_sta_recovery/progress sql/002_recovery_progress_event.sql src/langgraph_sta_recovery/cli.py tests/test_progress_models.py tests/test_runtime_and_cli.py
git commit -m "feat: define STA recovery progress events"
```

---

### 任务 2：实现进度事件追加与 shipment 聚合查询

**文件：**
- 创建：`PY/src/langgraph_sta_recovery/progress/store.py`
- 创建：`PY/tests/test_progress_store.py`

- [ ] **步骤 1：编写重复、乱序和箱数聚合失败测试**

```python
def test_append_is_idempotent(progress_store, event) -> None:
    assert progress_store.append(event) is True
    assert progress_store.append(event) is False
    assert progress_store.event_count(event.thread_id, event.proposal_version) == 1


def test_higher_attempt_started_supersedes_old_failed(progress_store) -> None:
    progress_store.append(event(stage="delivery_date", status="failed", attempt=1))
    progress_store.append(event(stage="delivery_date", status="started", attempt=2))
    item = progress_store.summary("EX-1", 1, "WP-1").shipments[0]
    assert item.current_stage == "delivery_date"
    assert item.status == "started"
    assert item.attempt == 2


def test_summary_counts_only_valid_boxes(progress_store, connection) -> None:
    seed_boxes(connection, shipment_id="sh-1", flags=[1, 0], serial_numbers=[1, 2])
    seed_boxes(connection, shipment_id="sh-1", flags=[1], serial_numbers=[0])
    item = progress_store.summary("EX-1", 1, "WP-1").shipments[0]
    assert (item.completed_boxes, item.expected_boxes) == (1, 2)
```

测试使用独立 SQLite engine 时只验证幂等写入和 Python 聚合；MySQL 8 窗口 SQL 通过编译/字符串合同测试验证，不能连接本地 `.env`。

- [ ] **步骤 2：运行测试确认缺少 `ProgressStore`**

运行：`uv run pytest tests/test_progress_store.py -q`

预期：FAIL，`ImportError: cannot import name 'ProgressStore'`。

- [ ] **步骤 3：实现 `ProgressStore` 的明确接口**

```python
class ProgressStore:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def append(self, event: ProgressEvent) -> bool:
        insert_verb = "INSERT OR IGNORE" if self._engine.dialect.name == "sqlite" else "INSERT IGNORE"
        statement = text(f"""
            {insert_verb} INTO langgraph_sta_recovery_progress_event (
                event_id, thread_id, idempotency_key, proposal_version,
                wave_picking_no, inbound_plan_id, shipment_id, stage,
                status, attempt, detail_code, detail_summary, occurred_at
            ) VALUES (
                :event_id, :thread_id, :idempotency_key, :proposal_version,
                :wave_picking_no, :inbound_plan_id, :shipment_id, :stage,
                :status, :attempt, :detail_code, :detail_summary, :occurred_at
            )
        """)
        with self._engine.begin() as connection:
            result = connection.execute(statement, event.model_dump(mode="json"))
        return result.rowcount == 1

    def summary(
        self, thread_id: str, proposal_version: int, wave_picking_no: str
    ) -> ProgressSummary:
        rows = self._load_latest_stage_rows(thread_id, proposal_version)
        box_counts = self._load_box_counts(wave_picking_no)
        return aggregate_progress(rows, box_counts)
```

MySQL 查询必须使用：

```sql
ROW_NUMBER() OVER (
  PARTITION BY shipment_id, stage
  ORDER BY attempt DESC,
           CASE status WHEN 'succeeded' THEN 3 WHEN 'failed' THEN 2 ELSE 1 END DESC,
           occurred_at DESC,
           received_at DESC
) AS row_number
```

外层只选择 `row_number = 1`。shipment 当前阶段按固定 `STAGE_ORDER` 选择最大阶段，不按消息到达顺序选择，避免乱序倒退。

- [ ] **步骤 4：增加安全输出模型和 20 条上限**

```python
class ShipmentProgress(BaseModel):
    shipment_id: str
    current_stage: ProgressStage
    status: ProgressEventStatus
    completed_boxes: int = 0
    expected_boxes: int = 0
    attempt: int = 1
    detail_summary: str | None = None


class ProgressSummary(BaseModel):
    event_count: int
    last_event_at: datetime | None
    shipments: tuple[ShipmentProgress, ...]
    truncated_count: int = 0
```

`aggregate_progress()` 必须按 `shipment_id` 稳定排序，输出前 20 条，`truncated_count` 保存剩余数量；不能返回原始 payload、异常堆栈或 SQL。

- [ ] **步骤 5：运行聚合测试与全量 Python 测试**

运行：

```bash
uv run pytest tests/test_progress_store.py -q
uv run pytest -q
uv run ruff check .
```

预期：全部 PASS，Ruff 无错误。

- [ ] **步骤 6：提交进度存储**

```bash
git add src/langgraph_sta_recovery/progress/store.py tests/test_progress_store.py
git commit -m "feat: persist and aggregate STA progress"
```

---

### 任务 3：让现有 Python 业务命令携带 correlation

**文件：**
- 修改：`PY/src/langgraph_sta_recovery/ports.py`
- 修改：`PY/src/langgraph_sta_recovery/adapters/pulsar.py`
- 修改：`PY/src/langgraph_sta_recovery/nodes/recovery.py`
- 修改：`PY/tests/test_pulsar_payload.py`
- 修改：`PY/tests/test_graph_recovery.py`

- [ ] **步骤 1：先写 properties 精确合同测试**

```python
publisher.publish_upload_delivery(
    wave_picking_no="WP-1",
    inbound_plan_id="wf-new",
    thread_id="EX-1",
    proposal_version=2,
    idempotency_key="EX-1:2:delivery:1",
)
assert producer.sent[0].properties == {
    "idempotency_key": "EX-1:2:delivery:1",
    "recovery_thread_id": "EX-1",
    "recovery_idempotency_key": "EX-1:2:delivery:1",
    "recovery_proposal_version": "2",
}
```

- [ ] **步骤 2：运行测试确认旧签名失败**

运行：`uv run pytest tests/test_pulsar_payload.py tests/test_graph_recovery.py -q`

预期：FAIL，发布方法不接受 `thread_id`/`proposal_version`。

- [ ] **步骤 3：修改 Port、Adapter 和 Node**

两种发布方法统一增加关键字参数：

```python
def publish_upload_delivery(
    self,
    *,
    wave_picking_no: str,
    inbound_plan_id: str,
    thread_id: str,
    proposal_version: int,
    idempotency_key: str,
) -> PublishedMessage:
    properties = {
        "idempotency_key": idempotency_key,
        "recovery_thread_id": thread_id,
        "recovery_idempotency_key": idempotency_key,
        "recovery_proposal_version": str(proposal_version),
    }
    message_id = self._delivery_producer.send(payload, properties=properties)
    return PublishedMessage(
        topic=self._delivery_topic,
        message_id=str(message_id),
        idempotency_key=idempotency_key,
    )
```

`trigger_upload_recovery()` 和 `trigger_delivery_recovery()` 从 State 传入 `exception_id` 与 `proposal_version`。不得把凭据或 operator 放进 properties。

- [ ] **步骤 4：运行目标与全量测试**

运行：

```bash
uv run pytest tests/test_pulsar_payload.py tests/test_graph_recovery.py -q
uv run pytest -q
uv run ruff check .
```

预期：全部 PASS。

- [ ] **步骤 5：提交 correlation 发布端**

```bash
git add src/langgraph_sta_recovery/ports.py src/langgraph_sta_recovery/adapters/pulsar.py src/langgraph_sta_recovery/nodes/recovery.py tests/test_pulsar_payload.py tests/test_graph_recovery.py
git commit -m "feat: correlate STA recovery messages"
```

---

### 任务 4：实现 Java correlation、Outbox 与独立 Relay

**文件：**
- 创建/修改：本计划“供应链 Java（SCM）”部分列出的 `pulsar/recovery` 文件、Outbox SQL、`PulsarTopicEnum.java`、`pom.xml`
- 测试：`SCM/jongio-storage/jongio-storage-biz/src/test/java/com/github/jongio/storage/pulsar/recovery/`

- [ ] **步骤 1：为 correlation 和跨语言 event ID 编写失败测试**

```java
@Test
void readsOnlyCompleteRecoveryCorrelation() {
    Map<String, String> properties = new HashMap<>();
    properties.put("recovery_thread_id", "EX-1");
    properties.put("recovery_idempotency_key", "EX-1:1:delivery:1");
    properties.put("recovery_proposal_version", "1");
    StaRecoveryCorrelation value = StaRecoveryCorrelation.from(properties).get();
    assertEquals("EX-1", value.getThreadId());
    assertEquals(1, value.getProposalVersion());
}

@Test
void eventIdMatchesPythonVector() {
    assertEquals(EXPECTED_EVENT_ID, StaRecoveryProgressEvent.eventId(
            "EX-1:1:delivery:1", "delivery_date", "sh-1", 1, "succeeded"));
}
```

- [ ] **步骤 2：给 storage-biz 增加测试依赖并确认测试先失败**

在 `pom.xml` 增加 `spring-boot-starter-test`，scope 为 `test`。运行：

```bash
mvn -pl jongio-storage/jongio-storage-biz -am \
  -DskipTests=false -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=StaRecoveryCorrelationTest,StaRecoveryProgressEventTest test
```

预期：FAIL，类尚不存在。

- [ ] **步骤 3：实现 correlation 与 Java 8 事件 POJO**

```java
public final class StaRecoveryCorrelation {
    public static final String THREAD_ID = "recovery_thread_id";
    public static final String IDEMPOTENCY_KEY = "recovery_idempotency_key";
    public static final String PROPOSAL_VERSION = "recovery_proposal_version";

    public static Optional<StaRecoveryCorrelation> from(Map<String, String> properties) {
        String threadId = trim(properties.get(THREAD_ID));
        String key = trim(properties.get(IDEMPOTENCY_KEY));
        String version = trim(properties.get(PROPOSAL_VERSION));
        if (threadId.isEmpty() || key.isEmpty() || version.isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(new StaRecoveryCorrelation(threadId, key, Integer.parseInt(version)));
        } catch (NumberFormatException ignored) {
            return Optional.empty();
        }
    }

    public Map<String, String> asProperties() {
        Map<String, String> values = new HashMap<>();
        values.put(THREAD_ID, threadId);
        values.put(IDEMPOTENCY_KEY, idempotencyKey);
        values.put(PROPOSAL_VERSION, String.valueOf(proposalVersion));
        return values;
    }
}
```

事件 ID 使用 UTF-8、`|` 分隔和 SHA-256 小写十六进制，字段顺序必须与任务 1 完全一致。
`StaRecoveryProgressEvent` 的 JSON 字段全部使用 Fastjson2 `@JSONField(name = "snake_case")`，`occurred_at` 输出带时区的 ISO-8601 字符串；禁止依赖 Java camelCase 的默认序列化结果。

- [ ] **步骤 4：编写 Outbox 幂等、租约与失败重试测试**

```java
@Test
void duplicateEventCreatesOneOutboxRow() {
    recorder.record(correlation, event("delivery_date", "sh-1", 1, "started"));
    recorder.record(correlation, event("delivery_date", "sh-1", 1, "started"));
    verify(repository, times(2)).insertIgnore(any());
}

@Test
void brokerFailureKeepsBusinessOutboxPending() {
    when(repository.claimBatch(50)).thenReturn(Collections.singletonList(row));
    doThrow(new RuntimeException("broker unavailable")).when(publisher).publish(row.getPayload());
    relay.runOnce();
    verify(repository).markRetry(eq(row.getEventId()), anyString(), any());
    verify(repository, never()).markSent(anyString());
}
```

Repository 集成合同用 SQL 断言 `INSERT IGNORE` 和 `FOR UPDATE SKIP LOCKED`；Relay 单元测试不得连接真实数据库或 broker。

- [ ] **步骤 5：创建 Outbox DDL 与最小实现**

```sql
CREATE TABLE IF NOT EXISTS sta_recovery_progress_outbox (
    event_id VARCHAR(191) NOT NULL,
    payload_json JSON NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'pending',
    attempt_count INT NOT NULL DEFAULT 0,
    next_attempt_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    lease_until DATETIME(3) NULL,
    last_error VARCHAR(500) NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    sent_at DATETIME(3) NULL,
    PRIMARY KEY (event_id),
    KEY idx_sta_progress_outbox_claim (status, next_attempt_at, lease_until)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;
```

Recorder 的公开方法固定为：

```java
public void record(
        StaRecoveryCorrelation correlation,
        String wavePickingNo,
        String inboundPlanId,
        String shipmentId,
        String stage,
        String status,
        int attempt,
        String detailCode,
        String safeDetailSummary)
```

没有 correlation 时 Listener 不调用 Recorder。Recorder 写库异常只记录脱敏告警，不向上抛出导致外部业务调用重放；broker 失败由 Outbox Relay 独立重试。

- [ ] **步骤 6：实现支持 properties 的低层 Sender 和 Relay**

现有 `PulsarTemplate` 不支持 properties，新实现必须调用：

```java
TypedMessageBuilder<T> message = producer.newMessage()
        .properties(properties)
        .value(value);
if (delay > 0) {
    message.deliverAfter(delay, unit);
}
return message.send();
```

Producer 按完整 Topic + Schema 缓存并在 `@PreDestroy` 关闭。Relay 通过 `@Scheduled(fixedDelayString = "${sta.recovery.progress.outbox.fixed-delay-ms:1000}")` 调用 `runOnce()`；每次最多 50 条，指数退避上限 5 分钟，超过 20 次标记 `dead`。新增配置类只为这一 Relay 启用 scheduling。
`DefaultCorrelatedPulsarSender` 使用现有 `MultiPulsarClient`、`MultiPulsarProperties` 和 `TopicUtil.generateTopic(...)` 生成与 `PulsarTemplate` 相同的完整 Topic，不能自行硬编码 tenant、namespace 或 broker 地址。

- [ ] **步骤 7：运行 Java 目标测试与模块编译**

运行：

```bash
mvn -pl jongio-storage/jongio-storage-biz -am \
  -DskipTests=false -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest='StaRecovery*Test' test
mvn -pl jongio-storage/jongio-storage-server -am -DskipTests package
```

预期：目标测试 PASS，storage-server 打包成功。

- [ ] **步骤 8：提交 Java 基础设施**

```bash
git add jongio-storage/jongio-storage-entity/src/main/java/com/github/jongio/storage/enumeration/PulsarTopicEnum.java jongio-storage/jongio-storage-biz/pom.xml jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/recovery jongio-storage/jongio-storage-biz/src/test/java/com/github/jongio/storage/pulsar/recovery jongio-storage/jongio-storage-server/src/main/resources/sqls/sta_recovery_progress_outbox.sql
git commit -m "feat: add STA recovery progress outbox"
```

---

### 任务 5：在 Java 真实业务边界埋点并透传 correlation

**文件：**
- 修改：任务 4 文件结构中列出的 4 个 Producer/Service 和 8 个 Listener/Handler
- 创建：`SCM/jongio-storage/jongio-storage-biz/src/test/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressFlowTest.java`

- [ ] **步骤 1：写无 correlation、透传和终态失败测试**

```java
@Test
void ordinaryBusinessMessageDoesNotEmitRecoveryProgress() {
    listener.handle(messageWithoutProperties());
    verifyNoInteractions(progressRecorder);
}

@Test
void downstreamMessageCopiesAllRecoveryProperties() {
    listener.handle(messageWithRecoveryProperties());
    verify(confirmService).sendConfirmStaDeliveryService(any(), eq(CORRELATION));
}

@Test
void transientFailureDoesNotRecordFinalFailed() {
    listener.handle(messageWithRedeliveryCount(0));
    verify(progressRecorder, never()).record(
            any(), anyString(), anyString(), any(), anyString(), eq("failed"),
            anyInt(), any(), any());
}
```

- [ ] **步骤 2：运行测试确认 Listener 尚未接入 Recorder**

运行：

```bash
mvn -pl jongio-storage/jongio-storage-biz -am \
  -DskipTests=false -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=StaRecoveryProgressFlowTest test
```

预期：FAIL，未调用 Recorder 或 Producer 无 correlation overload。

- [ ] **步骤 3：为旧 Producer 增加兼容 overload**

旧签名保持不变并委托空 properties；恢复路径调用新签名：

```java
public MessageId sendConfirmStaDeliveryService(
        StaDeliveryServiceConfirmDTO dto,
        StaRecoveryCorrelation correlation) throws Exception {
    return correlatedSender.send(
            PulsarTopicEnum.CONFIRM_STA_DELIVERY_SERVICE.getTopic(),
            dto,
            Schema.JSON(StaDeliveryServiceConfirmDTO.class),
            correlation.asProperties(),
            0,
            TimeUnit.SECONDS);
}
```

`sendUpdatePacking`、`updateShipmentPacking`、`sendPulsarStaCreate`、`sendCheckStatusStaCreate`、`sendMatchStaBoxWithSchema` 和状态检查重投同样保留/复制三项 properties。普通历史消息继续走原签名，行为不变。

- [ ] **步骤 4：埋点上传与匹配阶段**

执行规则：

```java
Optional<StaRecoveryCorrelation> correlation = StaRecoveryCorrelation.from(msg.getProperties());
int attempt = msg.getRedeliveryCount() + 1;
correlation.ifPresent(value -> recorder.record(
        value, wavePickingNo, inboundPlanId, null,
        "packing_upload", "started", attempt, null, null));
```

- `StaUploadPackingPulsarListener`：调用 `setPackingInformation` 前写 `packing_upload/started`。
- `UploadPackingTaskHandler`：任务明确 success 后写 `packing_upload/succeeded`，最终 failure 写 `failed`。
- `UploadPackingTaskHandler → StaShipmentCreatePulsarListener → CreateShipmentTaskHandler → StaShipmentStatusCheckPulsarListener → ConfirmShipmentResultQueryHandler`：每次产生下一条消息都复制原三项 properties；`process` 状态重投也必须复制。
- `StaMatchBoxPulsarListener`：每个匹配到的 shipment 写 `shipment_matching/succeeded`；无 shipment 或未匹配只写安全 code，不泄漏响应体。
- 状态检查和重投必须复制 properties，否则后续 Handler 不允许猜测 thread。

- [ ] **步骤 5：埋点配送与箱规阶段**

- `UploadStaDeliveryPulsarListener`：每个 shipment 在生成运输列表前写 `transport_list/started`；生成配送日期调用前后写 `delivery_date/started|succeeded`。
- `ConfirmStaDeliveryPulsarListener`：取得非空运输列表后写 `transport_list/succeeded`；调用 `setDeliveryService` 前为每个 shipment 写 `delivery_confirmation/started`，明确成功后写 `succeeded`，只有达到最终重试上限才写 `failed`。
- `UpdateShipmentPackingPulsarListenerV2`：每个 shipment 调用更新箱规前写 `packing_weight_update/started`，取得 taskId 后写 `succeeded`，明确不可重试失败才写 `failed`。
- `UpdateShipmentInfoTaskHandler`：数据库把该 shipment 的箱子 `update_weight_flag` 更新为 1 后写 `packing_weight_completed/succeeded`；最终失败写 `failed`。
- `UpdateShipmentInfoTaskHandler → LxUpdateShipmentPackingService → UpdateShipmentPackingPulsarListener` 的现有失败重试路径必须复制 correlation，再次产生的状态检查消息继续携带相同三项 properties。

每个 `failed` 只允许 `detail_code` 和最多 500 字的脱敏摘要，不能写原始 headers、Token 或堆栈。

- [ ] **步骤 6：运行 Java 测试和打包**

运行：

```bash
mvn -pl jongio-storage/jongio-storage-biz -am \
  -DskipTests=false -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest='StaRecovery*Test' test
mvn -pl jongio-storage/jongio-storage-server -am -DskipTests package
```

预期：全部 PASS；旧的无 properties 调用仍能编译。

- [ ] **步骤 7：提交业务埋点**

```bash
git add jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/products/ConfirmStaDeliveryServiceService.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/products/LxUpdateShipmentPackingService.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/products/LxUpdateShipmentPackingV2Service.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/products/StaCreateNoticeService.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/StaUploadPackingPulsarListener.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/handler/UploadPackingTaskHandler.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/StaShipmentCreatePulsarListener.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/handler/CreateShipmentTaskHandler.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/StaShipmentStatusCheckPulsarListener.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/handler/ConfirmShipmentResultQueryHandler.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/StaMatchBoxPulsarListener.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/UploadStaDeliveryPulsarListener.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/ConfirmStaDeliveryPulsarListener.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/UpdateShipmentPackingPulsarListenerV2.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/handler/UpdateShipmentInfoTaskHandler.java jongio-storage/jongio-storage-biz/src/main/java/com/github/jongio/storage/pulsar/listeners/UpdateShipmentPackingPulsarListener.java jongio-storage/jongio-storage-biz/src/test/java/com/github/jongio/storage/pulsar/recovery/StaRecoveryProgressFlowTest.java
git commit -m "feat: report STA recovery business progress"
```

---

### 任务 6：实现 Python Consumer、State 摘要与安全自动恢复

**文件：**
- 创建：`PY/src/langgraph_sta_recovery/progress/coordinator.py`
- 创建：`PY/src/langgraph_sta_recovery/progress/consumer.py`
- 创建：`PY/tests/test_progress_coordinator.py`
- 创建：`PY/tests/test_progress_consumer.py`
- 修改：`PY/src/langgraph_sta_recovery/config.py`
- 修改：`PY/src/langgraph_sta_recovery/runtime.py`
- 修改：`PY/src/langgraph_sta_recovery/state.py`
- 修改：`PY/src/langgraph_sta_recovery/api.py`
- 修改：`PY/tests/test_config.py`
- 修改：`PY/tests/test_runtime_and_cli.py`

- [ ] **步骤 1：写不存在/终态/错误 interrupt/正确 wait 的失败测试**

```python
def test_orphan_event_does_not_create_checkpoint(coordinator, runtime, event) -> None:
    result = coordinator.ingest(event.model_copy(update={"thread_id": "MISSING"}))
    assert result.disposition == "orphan"
    assert runtime.started == []


def test_terminal_thread_is_never_resumed(coordinator, runtime, event) -> None:
    runtime.state = {"workflow_stage": "completed", "exception_id": "EX-1"}
    assert coordinator.ingest(event).disposition == "stored_terminal"
    assert runtime.resumes == []


def test_delivery_milestone_resumes_only_delivery_wait(coordinator, runtime, completed_event) -> None:
    runtime.state = delivery_wait_state()
    queries.delivery_progress = succeeded_delivery_progress()
    coordinator.ingest(completed_event)
    assert runtime.resumes == [("EX-1", {"action": "check"})]
```

- [ ] **步骤 2：运行测试确认缺少 Coordinator/Consumer**

运行：`uv run pytest tests/test_progress_coordinator.py tests/test_progress_consumer.py -q`

预期：FAIL，模块不存在。

- [ ] **步骤 3：在 Runtime 中增加同一锁内的条件恢复**

```python
def record_progress_and_maybe_resume(
    self,
    thread_id: str,
    *,
    state_update: dict[str, Any],
    allowed_interrupt: str | None,
    resume_payload: dict[str, Any] | None,
) -> ProgressRuntimeResult:
    with self._thread_lock(thread_id):
        if not self.exists(thread_id):
            return ProgressRuntimeResult("missing", None)
        snapshot = self._graph.get_state(self._config(thread_id))
        stage = str(snapshot.values.get("workflow_stage") or "")
        if stage in {"completed", "cancelled"}:
            return ProgressRuntimeResult("terminal", dict(snapshot.values))
        self._graph.update_state(self._config(thread_id), state_update)
        current = self._graph.get_state(self._config(thread_id))
        kind = first_interrupt_kind(current)
        if resume_payload is None or kind != allowed_interrupt:
            return ProgressRuntimeResult("stored", dict(current.values))
        result = self._graph.invoke(
            Command(resume=resume_payload), config=self._config(thread_id)
        )
        return ProgressRuntimeResult("resumed", result)
```

此方法必须与人工 `resume()` 共用 `_thread_lock(thread_id)`；不得在缺失 checkpoint 时调用 `invoke()`。

- [ ] **步骤 4：实现 Coordinator 的确定性门禁**

```python
def ingest(self, event: ProgressEvent) -> ProgressIngestResult:
    inserted = self._store.append(event)
    if not inserted:
        return ProgressIngestResult("duplicate")
    if not self._runtime.exists(event.thread_id):
        return ProgressIngestResult("orphan")
    state = self._runtime.inspect(event.thread_id)
    if event.proposal_version != state.get("proposal_version"):
        return ProgressIngestResult("stale_proposal")
    resume_kind = self._resume_kind(event, state)
    should_resume = (
        self._auto_resume_enabled
        and self._business_milestone_confirmed(event, state)
    )
    summary = self._store.summary(
        event.thread_id, event.proposal_version, event.wave_picking_no
    )
    runtime_result = self._runtime.record_progress_and_maybe_resume(
        event.thread_id,
        state_update={
            "progress_event_count": summary.event_count,
            "last_progress_event_at": summary.last_event_at.isoformat(),
            "progress_summary_version": event.proposal_version,
        },
        allowed_interrupt=resume_kind if should_resume else None,
        resume_payload={"action": "check"} if should_resume else None,
    )
    return ProgressIngestResult(runtime_result.disposition)
```

`upload_wait` 只接受 `packing_upload/succeeded` 或 `shipment_matching/succeeded`；`delivery_wait` 只接受 `packing_weight_completed/succeeded`，并在恢复前调用现有 `load_delivery_progress()` 确认全部预期箱子均为 1。审批、通用人工中断和错误方案版本只落事件，不恢复。

State 只追加以下字段，不保存完整事件数组：

```python
progress_event_count: int
last_progress_event_at: str | None
progress_summary_version: int
```

- [ ] **步骤 5：实现 Pulsar Consumer 生命周期**

配置新增：

```python
pulsar_progress_topic: str = "sta_recovery_progress"
pulsar_progress_subscription: str = "langgraph-sta-recovery-progress-v1"
pulsar_progress_dlq_topic: str = "sta_recovery_progress_dlq"
pulsar_progress_consumer_enabled: bool = False
progress_auto_resume_enabled: bool = False
```

Consumer 规则：

```python
def _handle_message(self, consumer, message) -> None:
    try:
        event = ProgressEvent.model_validate_json(message.data())
        self._coordinator.ingest(event)
    except (ValidationError, UnicodeDecodeError):
        consumer.negative_acknowledge(message)
        return
    except Exception:
        consumer.negative_acknowledge(message)
        return
    consumer.acknowledge(message)
```

订阅配置 `ConsumerDeadLetterPolicy(max_redeliver_count=5, dead_letter_topic=settings.pulsar_progress_dlq_topic)`。仅当 `pulsar_progress_consumer_enabled=true` 时启动；`progress_auto_resume_enabled=false` 时仍落库但不恢复 Graph，用于灰度观察。`start()` 创建 daemon thread，`close()` 设置 stop event、关闭 consumer 并 join；FastAPI `AsyncExitStack` 注册 close。测试注入 fake consumer，禁止连接真实 broker。

- [ ] **步骤 6：运行消费者、Runtime 和全量测试**

运行：

```bash
uv run pytest tests/test_progress_coordinator.py tests/test_progress_consumer.py tests/test_runtime_and_cli.py tests/test_config.py -q
uv run pytest -q
uv run ruff check .
```

预期：全部 PASS；不存在 thread 不产生 phantom checkpoint；终态不恢复。

- [ ] **步骤 7：提交自动恢复**

```bash
git add src/langgraph_sta_recovery/progress src/langgraph_sta_recovery/config.py src/langgraph_sta_recovery/runtime.py src/langgraph_sta_recovery/state.py src/langgraph_sta_recovery/api.py tests/test_progress_coordinator.py tests/test_progress_consumer.py tests/test_runtime_and_cli.py tests/test_config.py
git commit -m "feat: auto-resume STA recovery from progress"
```

---

### 任务 7：让检查进度幂等，并在飞书展示 shipment 明细

**文件：**
- 修改：`PY/src/langgraph_sta_recovery/conversation/service.py`
- 修改：`PY/src/langgraph_sta_recovery/conversation/render.py`
- 修改：`PY/src/langgraph_sta_recovery/api.py`
- 修改：`PY/tests/test_conversation_service.py`
- 修改：`PY/tests/test_api.py`
- 修改：`FS/yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java`
- 修改：`FS/yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuServiceTest.java`

- [ ] **步骤 1：写 Python 终态 check 与安全摘要失败测试**

```python
def test_check_completed_case_returns_200_without_resume(service, runtime) -> None:
    runtime.states["EX-1"] = completed_result()
    response = service.handle_action("EX-1", action("evt-check", "check"))
    assert response.stage == "completed"
    assert response.actions == []
    assert runtime.resumes == []


def test_inspect_merges_safe_shipment_progress(service, progress_reader) -> None:
    response = service.inspect("EX-1")
    assert response.summary["shipment_progress"][0] == {
        "shipment_id": "sh-1",
        "current_stage": "delivery_date",
        "status": "started",
        "completed_boxes": 0,
        "expected_boxes": 2,
        "attempt": 1,
        "detail_summary": None,
    }
```

- [ ] **步骤 2：运行测试确认当前 terminal check 返回冲突**

运行：`uv run pytest tests/test_conversation_service.py tests/test_api.py -q`

预期：FAIL，当前实现对终态 `check` 抛 `ConversationConflictError`。

- [ ] **步骤 3：实现幂等 check 与查询装饰**

`check` 分支固定为：

```python
if action.action == "check":
    if kind in {"upload_wait", "delivery_wait"}:
        result = self._runtime.resume(thread_id, {"action": "check"})
    elif current.get("workflow_stage") in _TERMINAL_STAGES or kind == "manual_intervention":
        result = current
    else:
        raise ConversationConflictError("check action does not match current state")
    return self._render_with_progress(result, event_id=action.event_id)
```

`inspect()` 和所有 Graph 结果都通过 `_render_with_progress()`；ProgressStore 不可用时保留原 Graph 响应并记录安全告警，不把数据库异常返回给飞书。审批绑定错误仍返回 409。

- [ ] **步骤 4：运行 Python 目标与全量测试**

运行：

```bash
uv run pytest tests/test_conversation_service.py tests/test_api.py -q
uv run pytest -q
uv run ruff check .
```

预期：终态 check 返回 200、无按钮；审批冲突仍为 409。

- [ ] **步骤 5：写飞书 shipment 卡片失败测试**

```java
@Test
void rendersShipmentProgressAndRemovesCheckButtonWhenCompleted() {
    StaRecoveryResponse response = completedProgressResponse();
    String card = service.buildCard(response);
    assertTrue(card.contains("整体进度：5/5 shipment"));
    assertTrue(card.contains("sh-1"));
    assertTrue(card.contains("箱规更新完成（2/2 箱）"));
    assertFalse(card.contains("\"operation\":\"check\""));
}

@Test
void rendersAtMostTwentyShipments() {
    StaRecoveryResponse response = progressResponseWithShipments(25);
    String card = service.buildCard(response);
    assertTrue(card.contains("另有 5 个 shipment"));
    assertFalse(card.contains("sh-21"));
}
```

- [ ] **步骤 6：实现固定枚举中文文案，禁止让 LLM 生成状态**

```java
private String stageLabel(String stage, String status, int completed, int expected) {
    if ("packing_weight_completed".equals(stage) && "succeeded".equals(status)) {
        return "✅ 箱规更新完成（" + completed + "/" + expected + " 箱）";
    }
    if ("delivery_confirmation".equals(stage) && "succeeded".equals(status)) {
        return "✅ 配送确认完成，等待箱规更新";
    }
    if ("delivery_date".equals(stage)) {
        return "🔄 正在生成配送日期";
    }
    if ("transport_list".equals(stage)) {
        return "🔄 正在生成运输列表";
    }
    return "⏳ 等待处理";
}
```

只读取白名单字段；`detail_summary` 仅在 `failed` 时展示，并经过换行压缩和 200 字截断。卡片总大小仍受现有 `CARD_MAX_BYTES` 保护。

- [ ] **步骤 7：运行飞书测试与模块编译**

运行：

```bash
mvn -pl yipeng-feishu-app -am \
  -DskipTests=false -Dtest=StaRecoveryFeishuServiceTest test
```

预期：全部 PASS。

- [ ] **步骤 8：分别提交 Python 与飞书修改**

Python：

```bash
git add src/langgraph_sta_recovery/conversation src/langgraph_sta_recovery/api.py tests/test_conversation_service.py tests/test_api.py
git commit -m "fix: make STA progress checks idempotent"
```

飞书：

```bash
git add yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuServiceTest.java
git commit -m "feat: show shipment STA recovery progress"
```

---

### 任务 8：完成隔离联调、真实发布前门禁与文档

**文件：**
- 创建：`PY/tests/fixtures/progress_events.jsonl`
- 创建：`PY/tests/test_progress_end_to_end.py`
- 修改：`PY/README.md`
- 修改：`PY/.env.example`
- 修改：`PY/docs/superpowers/specs/2026-08-11-event-driven-progress-observability-design.md`（仅把状态改为“已实现，待真实验收”并链接提交）

- [ ] **步骤 1：创建 5 shipment/10 箱虚构事件夹具**

夹具按真实顺序包含每个 shipment 的 `transport_list`、`delivery_date`、`delivery_confirmation`、`packing_weight_update`、`packing_weight_completed`，并额外包含：

- 一个重复 `event_id`；
- 一个先到达的旧 attempt failed；
- 一个新 attempt succeeded；
- 一个未知 thread 事件；
- 一个未知 schema version 事件。

所有名称使用 `EX-TEST-*`、`WP-TEST-*`、`sh-test-*`，不得出现真实 STA、IP、Token 或连接串。

- [ ] **步骤 2：编写进程内端到端失败测试**

```python
def test_five_shipment_flow_completes_and_terminal_check_is_idempotent(harness) -> None:
    harness.seed_delivery_wait(expected_shipments=5, expected_boxes=10)
    harness.consume_fixture("tests/fixtures/progress_events.jsonl")
    state = harness.runtime.inspect("EX-TEST-1")
    assert state["workflow_stage"] == "completed"
    response = harness.service.handle_action("EX-TEST-1", check_action("evt-check"))
    assert response.stage == "completed"
    assert response.actions == []
    assert len(response.summary["shipment_progress"]) == 5
```

- [ ] **步骤 3：运行三仓库全部验证**

Python：

```bash
uv run pytest -q
uv run ruff check .
git diff --check
```

SCM：

```bash
mvn -pl jongio-storage/jongio-storage-biz,jongio-storage/jongio-storage-server -am \
  -DskipTests=false -Dsurefire.failIfNoSpecifiedTests=false test
git diff --check
```

飞书：

```bash
mvn -pl yipeng-feishu-app -am -DskipTests=false test
git diff --check
```

预期：全部测试通过、三个仓库均无空白错误。

- [ ] **步骤 4：记录真实发布前的人工门禁**

README 必须列出且默认关闭：

1. 人工执行并核对两张新表 DDL；
2. 创建 `sta_recovery_progress` Topic、subscription、retry 和 DLQ；
3. Java 仅先开 Outbox 记录，确认 payload 无敏感信息；
4. Python Consumer 先以不自动恢复模式观察事件；
5. 核对 5 shipment/10 箱后再启用自动恢复；
6. 真实写库仍受 `ALLOW_DATABASE_WRITES` 与 thread allowlist 双门控制；
7. 回滚时先停 Python Consumer，再停 Java Relay；业务 Topic 和原 DTO 不回滚。

- [ ] **步骤 5：执行隔离 smoke test，不连接真实环境**

运行：

```bash
uv run pytest tests/test_progress_end_to_end.py -q
uv run sta-recovery --help
```

预期：虚构案件从 `delivery_wait` 到 `completed`；帮助命令不读取 `.env`。

- [ ] **步骤 6：提交验收夹具和运行文档**

```bash
git add tests/fixtures/progress_events.jsonl tests/test_progress_end_to_end.py README.md .env.example docs/superpowers/specs/2026-08-11-event-driven-progress-observability-design.md
git commit -m "test: verify event-driven STA progress"
```

---

## 完成定义

- Python 重复事件只写一行，乱序/重试不会让卡片倒退；
- Java Progress broker 故障不会重放已经成功的领星/Amazon 调用；
- 没有 correlation 的历史消息行为不变且不归入恢复案件；
- 不存在的 thread 不创建 phantom checkpoint；
- terminal、approval、manual 状态不会被错误进度事件恢复；
- `delivery_wait` 只有在业务表确认所有预期箱子 `update_weight_flag=1` 后完成；
- 飞书按 shipment 展示最多 20 条，并且完成后旧“检查进度”返回 200、无按钮；
- 两张新表、Topic、DLQ、关闭顺序和真实发布门禁均有文档；
- 三个仓库测试、静态检查、模块编译和 `git diff --check` 全部通过。
