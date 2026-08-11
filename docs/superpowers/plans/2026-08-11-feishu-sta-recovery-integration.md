# 飞书 STA 异常恢复联调实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 让 `sta-recovery` 飞书自建应用通过现有 Java 回调网关调用常驻 LangGraph HTTP 服务，完成自然语言 intake、仓库状态追问、真实只读方案生成、SQL 查看和安全门下的审批交互。

**架构：** `yipeng-feishu-app` 继续负责飞书回调、事件幂等和卡片渲染；`langgraph-sta-recovery` 新增渠道无关的对话服务与 FastAPI。Java 通过内部 HTTP 合同调用 Python，Python 使用 SQLite 保存飞书会话到 LangGraph `thread_id` 的映射，并使用现有 checkpoint 恢复 Graph。

**技术栈：** Python 3.11、FastAPI、Pydantic 2、LangGraph、SQLite、pytest；Java 8、Spring Boot 2.7、RestTemplate、Fastjson2、JUnit 5、Mockito、飞书卡片 2.0。

---

## 仓库与文件结构

### Python 仓库

根目录：`/Users/lizhichao/Documents/langchain/langgraph-sta-recovery`

- 创建 `src/langgraph_sta_recovery/conversation/models.py`：HTTP 与对话层 Pydantic 合同。
- 创建 `src/langgraph_sta_recovery/conversation/store.py`：SQLite 会话映射和事件响应幂等。
- 创建 `src/langgraph_sta_recovery/conversation/intake.py`：生产自然语言字段提取与确定性归一化。
- 创建 `src/langgraph_sta_recovery/conversation/service.py`：start/resume/inspect 的应用服务。
- 创建 `src/langgraph_sta_recovery/conversation/render.py`：Graph State/interrupt 到安全响应的转换。
- 创建 `src/langgraph_sta_recovery/api.py`：FastAPI app、生命周期和端点。
- 修改 `src/langgraph_sta_recovery/config.py`：对话数据库与服务监听配置。
- 修改 `src/langgraph_sta_recovery/cli.py`：增加 `serve` 命令。
- 修改 `pyproject.toml`：增加 FastAPI 与 Uvicorn。
- 创建 `tests/test_conversation_models.py`。
- 创建 `tests/test_conversation_store.py`。
- 创建 `tests/test_conversation_intake.py`。
- 创建 `tests/test_conversation_service.py`。
- 创建 `tests/test_api.py`。

### Java 仓库

根目录：`/Users/lizhichao/code_project/yipeng`

- 创建 `yipeng-feishu-app/src/main/java/com/kp/framework/gateway/client/StaRecoveryClient.java`：内部 HTTP client。
- 创建 `yipeng-feishu-app/src/main/java/com/kp/framework/gateway/client/dto/StaRecoveryMessageRequest.java`。
- 创建 `yipeng-feishu-app/src/main/java/com/kp/framework/gateway/client/dto/StaRecoveryActionRequest.java`。
- 创建 `yipeng-feishu-app/src/main/java/com/kp/framework/gateway/client/dto/StaRecoveryResponse.java`。
- 创建 `yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java`：消息转发和卡片呈现。
- 创建 `yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/handler/EventStaRecoveryActionHandler.java`：卡片 action 转发。
- 修改 `yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/handler/MessageReceiveHandler.java`：按 `messageMode` 路由。
- 修改 `yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/constants/FeishuHandlerKeys.java`：新增 STA action key。
- 修改 `yipeng-feishu-app/src/main/java/com/kp/framework/gateway/config/FeishuProperties.java`：增加 LangGraph base URL、timeout 与 message mode helper。
- 创建 `yipeng-feishu-app/src/main/resources/cards/sta-recovery/recovery-response.json`：卡片 2.0 模板。
- 创建 `yipeng-feishu-app/src/test/java/com/kp/framework/gateway/client/StaRecoveryClientTest.java`。
- 创建 `yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/handler/MessageReceiveHandlerTest.java`。
- 创建 `yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/handler/EventStaRecoveryActionHandlerTest.java`。

---

### 任务 1：定义 Python 对话合同与配置

**文件：**
- 创建：`src/langgraph_sta_recovery/conversation/__init__.py`
- 创建：`src/langgraph_sta_recovery/conversation/models.py`
- 修改：`src/langgraph_sta_recovery/config.py`
- 修改：`pyproject.toml`
- 测试：`tests/test_conversation_models.py`

- [ ] **步骤 1：编写失败的模型测试**

```python
from pydantic import ValidationError

from langgraph_sta_recovery.conversation.models import ConversationMessage, ConversationResponse


def test_message_requires_feishu_identity() -> None:
    message = ConversationMessage(
        event_id="evt-1",
        channel="feishu",
        app_code="sta-recovery",
        chat_id="chat-1",
        chat_type="p2p",
        message_id="msg-1",
        sender_id="user-1",
        text="旧 STA 已经重新创建",
    )
    assert message.sender_id == "user-1"


def test_response_serializes_actions_without_internal_state() -> None:
    response = ConversationResponse(
        event_id="evt-1",
        thread_id="EX-1",
        stage="manual_intervention",
        interrupt_kind="manual_intervention",
        text="仓库是否完成作业？",
        actions=[{"id": "warehouse_completed", "label": "已完成"}],
    )
    assert "state" not in response.model_dump()


def test_blank_identity_is_rejected() -> None:
    with pytest.raises(ValidationError):
        ConversationMessage(
            event_id="evt-1", channel="feishu", app_code="sta-recovery",
            chat_id="", chat_type="p2p", message_id="msg-1", sender_id="", text="x"
        )
```

- [ ] **步骤 2：运行模型测试确认失败**

运行：`.venv/bin/pytest tests/test_conversation_models.py -q -p no:cacheprovider`

预期：FAIL，模块 `langgraph_sta_recovery.conversation.models` 不存在。

- [ ] **步骤 3：实现最小模型和配置**

在 `models.py` 定义：

```python
class ConversationMessage(BaseModel):
    event_id: str
    channel: Literal["feishu"] = "feishu"
    app_code: str
    chat_id: str
    chat_type: Literal["p2p", "group"]
    message_id: str
    sender_id: str
    text: str

class ConversationAction(BaseModel):
    event_id: str
    action: Literal[
        "warehouse_completed", "warehouse_not_started", "view_sql",
        "approve", "revise", "reject", "terminate"
    ]
    operator: str
    comment: str = ""
    proposal_version: int | None = None
    snapshot_hash: str | None = None

class ResponseAction(BaseModel):
    id: str
    label: str
    style: str = "default"

class ConversationResponse(BaseModel):
    event_id: str
    thread_id: str | None = None
    stage: str
    interrupt_kind: str | None = None
    text: str
    summary: dict[str, Any] = Field(default_factory=dict)
    actions: list[ResponseAction] = Field(default_factory=list)
    blocked: bool = False
```

所有身份与文本字段使用 validator 做 `strip + 非空`。在 `RuntimeSettings` 增加：

```python
conversation_db_path: Path = Path(".data/conversations.sqlite")
api_host: str = "127.0.0.1"
api_port: int = 8091
```

在 `pyproject.toml` 增加 `fastapi>=0.116` 和 `uvicorn>=0.35`。

- [ ] **步骤 4：同步依赖并验证模型测试**

运行：`uv sync --dev`

运行：`.venv/bin/pytest tests/test_conversation_models.py -q -p no:cacheprovider`

预期：3 passed。

- [ ] **步骤 5：提交任务 1**

```bash
git add pyproject.toml uv.lock src/langgraph_sta_recovery/config.py src/langgraph_sta_recovery/conversation tests/test_conversation_models.py
git commit -m "feat: define STA conversation API contracts"
```

---

### 任务 2：实现 SQLite 对话映射和事件幂等

**文件：**
- 创建：`src/langgraph_sta_recovery/conversation/store.py`
- 测试：`tests/test_conversation_store.py`

- [ ] **步骤 1：编写失败的 store 测试**

```python
def test_session_and_response_survive_reopen(tmp_path: Path) -> None:
    path = tmp_path / "conversation.sqlite"
    with ConversationStore(path) as store:
        key = ConversationKey("feishu", "sta-recovery", "chat-1", "user-1")
        store.save_draft(key, {"old_sta_name": "OLD"})
        store.activate_thread(key, "EX-1")
        store.save_event_response("sta-recovery", "evt-1", {"stage": "manual"})
    with ConversationStore(path) as store:
        assert store.get_session(key).active_thread_id == "EX-1"
        assert store.get_event_response("sta-recovery", "evt-1") == {"stage": "manual"}


def test_clear_thread_keeps_event_history(tmp_path: Path) -> None:
    path = tmp_path / "conversation.sqlite"
    key = ConversationKey("feishu", "sta-recovery", "chat-1", "user-1")
    with ConversationStore(path) as store:
        store.activate_thread(key, "EX-1")
        store.save_event_response("sta-recovery", "evt-1", {"stage": "manual"})
        store.clear_active_thread(key)
        assert store.get_session(key).active_thread_id is None
        assert store.get_event_response("sta-recovery", "evt-1") == {"stage": "manual"}
```

- [ ] **步骤 2：运行 store 测试确认失败**

运行：`.venv/bin/pytest tests/test_conversation_store.py -q -p no:cacheprovider`

预期：FAIL，`ConversationStore` 不存在。

- [ ] **步骤 3：实现 SQLite store**

创建两张表：

```sql
CREATE TABLE conversation_session (
  channel TEXT NOT NULL,
  app_code TEXT NOT NULL,
  chat_id TEXT NOT NULL,
  sender_id TEXT NOT NULL,
  active_thread_id TEXT,
  intake_draft_json TEXT NOT NULL DEFAULT '{}',
  updated_at TEXT NOT NULL,
  PRIMARY KEY(channel, app_code, chat_id, sender_id)
);

CREATE TABLE conversation_event_response (
  app_code TEXT NOT NULL,
  event_id TEXT NOT NULL,
  response_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  PRIMARY KEY(app_code, event_id)
);
```

`ConversationStore` 使用 `sqlite3.connect(resolved_path, check_same_thread=False)` 和 `threading.RLock`；所有 JSON 使用 UTF-8、`ensure_ascii=False`；只保存安全响应，不保存密钥或完整外部响应。

- [ ] **步骤 4：运行 store 测试确认通过**

运行：`.venv/bin/pytest tests/test_conversation_store.py -q -p no:cacheprovider`

预期：2 passed。

- [ ] **步骤 5：提交任务 2**

```bash
git add src/langgraph_sta_recovery/conversation/store.py tests/test_conversation_store.py
git commit -m "feat: persist STA conversation sessions"
```

---

### 任务 3：实现生产自然语言 intake

**文件：**
- 创建：`src/langgraph_sta_recovery/conversation/intake.py`
- 测试：`tests/test_conversation_intake.py`

- [ ] **步骤 1：编写失败的 intake 测试**

```python
def test_parser_repairs_sta_names_and_full_migration() -> None:
    llm = FakeJsonLlm({
        "old_sta_name": "RP260806001-IriUS-0806海运慢-645",
        "new_sta_name": "RP260806001-IriUS-0811海运慢-645",
        "target_skus": [],
        "reason": "货件数量不一致，已经取消重新创建",
        "repair_mode": "full_sta_migration",
        "warehouse_operation_status": "unknown",
    })
    draft = ProductionIssueParser(llm).parse(USER_TEXT)
    assert draft.repair_mode is RepairMode.FULL_STA_MIGRATION
    assert draft.target_skus == ()


@pytest.mark.parametrize("answer", ["差不多了", "应该好了", "可以了"])
def test_ambiguous_warehouse_answer_is_not_completed(answer: str) -> None:
    assert classify_warehouse_answer(answer) is None


def test_explicit_warehouse_answers_are_constrained() -> None:
    assert classify_warehouse_answer("已完成") is WarehouseOperationStatus.COMPLETED
    assert classify_warehouse_answer("现场还没操作") is WarehouseOperationStatus.NOT_STARTED
```

- [ ] **步骤 2：运行 intake 测试确认失败**

运行：`.venv/bin/pytest tests/test_conversation_intake.py -q -p no:cacheprovider`

预期：FAIL，生产 intake 模块不存在。

- [ ] **步骤 3：实现生产 intake**

定义 `IssueIntakeDraft`，字段固定为：

```python
old_sta_name: str | None
new_sta_name: str | None
target_skus: tuple[str, ...]
reason: str | None
repair_mode: RepairMode | None
warehouse_operation_status: WarehouseOperationStatus
```

模型 prompt 禁止输出 SQL、禁止声称执行、缺失字段返回 null。保留 STA 正则兜底和 SKU 对象兼容归一化。`classify_warehouse_answer()` 只接受明确表达，歧义返回 `None`。

- [ ] **步骤 4：运行 intake 测试确认通过**

运行：`.venv/bin/pytest tests/test_conversation_intake.py tests/test_simulation_intake.py -q -p no:cacheprovider`

预期：生产 intake 测试和原 simulation intake 测试全部通过。

- [ ] **步骤 5：提交任务 3**

```bash
git add src/langgraph_sta_recovery/conversation/intake.py tests/test_conversation_intake.py
git commit -m "feat: parse production STA conversations"
```

---

### 任务 4：实现 Graph 对话应用服务

**文件：**
- 创建：`src/langgraph_sta_recovery/conversation/render.py`
- 创建：`src/langgraph_sta_recovery/conversation/service.py`
- 测试：`tests/test_conversation_service.py`

- [ ] **步骤 1：编写失败的应用服务测试**

使用注入的 `FakeGraphRuntime` 覆盖：

```python
def test_new_message_starts_graph_and_returns_warehouse_question(service, complete_message):
    response = service.handle_message(complete_message)
    assert response.thread_id.startswith("EX-")
    assert response.interrupt_kind == "manual_intervention"
    assert [a.id for a in response.actions] == [
        "warehouse_completed", "warehouse_not_started", "terminate"
    ]


def test_completed_resumes_only_existing_warehouse_interrupt(
    service, runtime, complete_message, answer_message
):
    first = service.handle_message(complete_message)
    second = service.handle_message(answer_message("已完成", event_id="evt-2"))
    assert runtime.resumes == [(first.thread_id, {
        "action": "retry_after_correction",
        "warehouse_operation_status": "completed",
        "operator": "user-1",
    })]


def test_duplicate_event_returns_saved_response_without_second_graph_call(
    service, runtime, complete_message
):
    first = service.handle_message(complete_message)
    second = service.handle_message(complete_message)
    assert second == first
    assert runtime.start_count == 1


def test_missing_thread_action_does_not_create_checkpoint(service, runtime, approve_action):
    with pytest.raises(ConversationNotFoundError):
        service.handle_action("EX-MISSING", approve_action)
    assert runtime.started_threads == []


def test_approve_is_blocked_when_writes_disabled(service, runtime, approve_action):
    response = service.handle_action("EX-1", approve_action)
    assert response.blocked is True
    assert runtime.resume_count == 0
```

- [ ] **步骤 2：运行应用服务测试确认失败**

运行：`.venv/bin/pytest tests/test_conversation_service.py -q -p no:cacheprovider`

预期：FAIL，`RecoveryConversationService` 不存在。

- [ ] **步骤 3：实现 Graph runtime 协议和安全 renderer**

`GraphRuntime` 暴露：

```python
def start(self, thread_id: str, initial_state: dict[str, Any]) -> dict[str, Any]:
    raise NotImplementedError
def resume(self, thread_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    raise NotImplementedError
def inspect(self, thread_id: str) -> dict[str, Any]:
    raise NotImplementedError
def exists(self, thread_id: str) -> bool:
    raise NotImplementedError
```

renderer 只允许以下 summary：repair mode、STA 名称、SKU、商品/明细/箱子计数、proposal version、snapshot hash、plan explanation 和 SQL Preview。它从 interrupt payload 恢复 `manual_intervention`、`approval`、`upload_wait`、`delivery_wait`。

- [ ] **步骤 4：实现 `RecoveryConversationService`**

流程必须按顺序执行：

```text
检查 event response
→ 加载会话
→ 无活动 thread：解析/补全 draft/启动 Graph
→ 有活动 thread：inspect 当前 interrupt/受约束解释短回答/恢复 Graph
→ 安全渲染
→ 保存 response 与 active thread
```

`approve` 在 `allow_database_writes=False` 时直接返回 blocked，不能调用 runtime.resume。`view_sql` 只 inspect，不 resume。

- [ ] **步骤 5：运行应用服务测试确认通过**

运行：`.venv/bin/pytest tests/test_conversation_service.py -q -p no:cacheprovider`

预期：全部通过。

- [ ] **步骤 6：提交任务 4**

```bash
git add src/langgraph_sta_recovery/conversation/render.py src/langgraph_sta_recovery/conversation/service.py tests/test_conversation_service.py
git commit -m "feat: orchestrate STA conversations with LangGraph"
```

---

### 任务 5：提供 FastAPI 常驻服务和 CLI

**文件：**
- 创建：`src/langgraph_sta_recovery/api.py`
- 修改：`src/langgraph_sta_recovery/runtime.py`
- 修改：`src/langgraph_sta_recovery/cli.py`
- 测试：`tests/test_api.py`
- 测试：`tests/test_runtime_and_cli.py`

- [ ] **步骤 1：编写失败的 API 测试**

```python
def test_message_endpoint_returns_conversation_response(fake_service) -> None:
    client = TestClient(create_app(service=fake_service))
    response = client.post("/api/v1/conversations/messages", json=MESSAGE)
    assert response.status_code == 200
    assert response.json()["interrupt_kind"] == "manual_intervention"


def test_missing_case_returns_404_without_internal_details(fake_service) -> None:
    response = client.post("/api/v1/cases/EX-MISSING/actions", json=ACTION)
    assert response.status_code == 404
    assert "checkpoint" not in response.text.lower()


def test_health_does_not_expose_configuration(fake_service) -> None:
    data = client.get("/health").json()
    assert data == {"status": "ok", "checkpoint": "available"}
```

- [ ] **步骤 2：运行 API 测试确认失败**

运行：`.venv/bin/pytest tests/test_api.py -q -p no:cacheprovider`

预期：FAIL，`create_app` 不存在。

- [ ] **步骤 3：实现真实 runtime 生命周期**

新增 `PersistentGraphRuntime`，在进程生命周期内复用 `RuntimeResources`、SQLite checkpointer 和 compiled graph。使用按 `thread_id` 的 `threading.Lock` 串行化 start/resume。关闭时依次关闭 publisher、领星 client、repository engine 和 SQLite connection。

- [ ] **步骤 4：实现 FastAPI endpoints**

实现：

```text
GET  /health
POST /api/v1/conversations/messages
POST /api/v1/cases/{thread_id}/actions
GET  /api/v1/cases/{thread_id}
```

把 `ConversationNotFoundError` 映射为 404、冲突的 interrupt/action 映射为 409、输入错误映射为 422；500 响应不得包含连接串和原始异常堆栈。

- [ ] **步骤 5：增加 CLI serve 命令**

```python
@app.command()
def serve() -> None:
    settings = load_runtime_settings()
    uvicorn.run(
        "langgraph_sta_recovery.api:app",
        host=settings.api_host,
        port=settings.api_port,
        reload=False,
    )
```

- [ ] **步骤 6：运行 API 与全量 Python 测试**

运行：`.venv/bin/pytest tests/test_api.py tests/test_runtime_and_cli.py -q -p no:cacheprovider`

运行：`.venv/bin/pytest -q -p no:cacheprovider`

预期：API 测试通过；原 127 项及新增测试全部通过。

- [ ] **步骤 7：提交任务 5**

```bash
git add src/langgraph_sta_recovery/api.py src/langgraph_sta_recovery/runtime.py src/langgraph_sta_recovery/cli.py tests/test_api.py tests/test_runtime_and_cli.py
git commit -m "feat: serve STA recovery over HTTP"
```

---

### 任务 6：实现 Java LangGraph client 与合同测试

**文件：**
- 创建：`yipeng-feishu-app/src/main/java/com/kp/framework/gateway/client/StaRecoveryClient.java`
- 创建：`yipeng-feishu-app/src/main/java/com/kp/framework/gateway/client/dto/StaRecoveryMessageRequest.java`
- 创建：`yipeng-feishu-app/src/main/java/com/kp/framework/gateway/client/dto/StaRecoveryActionRequest.java`
- 创建：`yipeng-feishu-app/src/main/java/com/kp/framework/gateway/client/dto/StaRecoveryResponse.java`
- 修改：`yipeng-feishu-app/src/main/java/com/kp/framework/gateway/config/FeishuProperties.java`
- 测试：`yipeng-feishu-app/src/test/java/com/kp/framework/gateway/client/StaRecoveryClientTest.java`

- [ ] **步骤 1：编写失败的 client 测试**

使用 `MockRestServiceServer`：

```java
@Test
void sendsMessageContractWithoutSecrets() {
    server.expect(requestTo("http://127.0.0.1:8091/api/v1/conversations/messages"))
        .andExpect(method(HttpMethod.POST))
        .andExpect(jsonPath("$.app_code").value("sta-recovery"))
        .andExpect(jsonPath("$.sender_id").value("ou-user"))
        .andRespond(withSuccess(RESPONSE_JSON, MediaType.APPLICATION_JSON));
    StaRecoveryResponse response = client.sendMessage(request);
    assertEquals("manual_intervention", response.interruptKind);
}
```

- [ ] **步骤 2：运行 client 测试确认失败**

运行：`mvn -pl yipeng-feishu-app -am -Dtest=StaRecoveryClientTest -Dsurefire.failIfNoSpecifiedTests=false test`

预期：FAIL，client 和 DTO 不存在。

- [ ] **步骤 3：实现 DTO、配置和 client**

在 `FeishuProperties` 增加：

```java
public String staRecoveryBaseUrl = "http://127.0.0.1:8091";
public int staRecoveryConnectTimeoutMs = 1000;
public int staRecoveryReadTimeoutMs = 30000;
```

`StaRecoveryClient` 提供：

```java
StaRecoveryResponse sendMessage(StaRecoveryMessageRequest request)
StaRecoveryResponse sendAction(String threadId, StaRecoveryActionRequest request)
StaRecoveryResponse inspect(String threadId)
```

URL 使用 `UriComponentsBuilder` 编码 thread id；异常只记录 HTTP 状态和请求标识，不记录密钥、完整数据库响应或认证头。

- [ ] **步骤 4：运行 client 测试和模块编译**

运行：`mvn -pl yipeng-feishu-app -am -Dtest=StaRecoveryClientTest -Dsurefire.failIfNoSpecifiedTests=false test`

预期：client 测试通过，reactor SUCCESS。

- [ ] **步骤 5：提交任务 6**

```bash
git add yipeng-feishu-app/src/main/java/com/kp/framework/gateway/client yipeng-feishu-app/src/main/java/com/kp/framework/gateway/config/FeishuProperties.java yipeng-feishu-app/src/test/java/com/kp/framework/gateway/client/StaRecoveryClientTest.java
git commit -m "feat: add LangGraph STA recovery client"
```

---

### 任务 7：按 appCode 路由飞书消息并渲染响应

**文件：**
- 创建：`yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java`
- 修改：`yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/handler/MessageReceiveHandler.java`
- 创建：`yipeng-feishu-app/src/main/resources/cards/sta-recovery/recovery-response.json`
- 测试：`yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/handler/MessageReceiveHandlerTest.java`

- [ ] **步骤 1：编写失败的路由测试**

```java
@Test
void staRecoveryModeCallsLangGraphInsteadOfCopaw() {
    appConfig.routing.messageMode = "sta_recovery";
    handler.handle(task, envelope);
    verify(staRecoveryService).handleMessage(task, envelope);
    verifyNoInteractions(copawRuntimeClient);
}

@Test
void chatModeKeepsExistingCopawBehavior() {
    appConfig.routing.messageMode = "chat";
    handler.handle(task, envelope);
    verify(copawRuntimeClient).chat(any());
    verifyNoInteractions(staRecoveryService);
}
```

- [ ] **步骤 2：运行路由测试确认失败**

运行：`mvn -pl yipeng-feishu-app -am -Dtest=MessageReceiveHandlerTest -Dsurefire.failIfNoSpecifiedTests=false test`

预期：FAIL，STA service 和路由分支不存在。

- [ ] **步骤 3：实现消息路由**

在 `MessageReceiveHandler.handle()` 最前面解析：

```java
String mode = feishuProperties.requireApp(task.appCode).routing.messageMode;
if ("sta_recovery".equalsIgnoreCase(mode)) {
    return staRecoveryFeishuService.handleMessage(task, envelope);
}
```

其他模式继续执行原 CoPaw 代码，不改变 session ID 和回复逻辑。

- [ ] **步骤 4：实现飞书响应 service 和 2.0 卡片**

`StaRecoveryFeishuService` 负责：

- 从 event 构造 `StaRecoveryMessageRequest`；
- 调用 client；
- 无 actions 时回复文本；
- 有 actions 时渲染 `recovery-response.json`；
- button value 固定包含 `action=sta_recovery_action`、`operation`、`thread_id`、`proposal_version`、`snapshot_hash`；
- blocked 响应使用橙色提示，不显示为执行成功。

- [ ] **步骤 5：运行路由测试确认通过**

运行：`mvn -pl yipeng-feishu-app -am -Dtest=MessageReceiveHandlerTest -Dsurefire.failIfNoSpecifiedTests=false test`

预期：2 passed，reactor SUCCESS。

- [ ] **步骤 6：提交任务 7**

```bash
git add yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/handler/MessageReceiveHandler.java yipeng-feishu-app/src/main/resources/cards/sta-recovery/recovery-response.json yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/handler/MessageReceiveHandlerTest.java
git commit -m "feat: route Feishu STA conversations to LangGraph"
```

---

### 任务 8：实现卡片动作恢复

**文件：**
- 修改：`yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/constants/FeishuHandlerKeys.java`
- 创建：`yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/handler/EventStaRecoveryActionHandler.java`
- 测试：`yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/handler/EventStaRecoveryActionHandlerTest.java`

- [ ] **步骤 1：编写失败的 action 测试**

```java
@Test
void forwardsAuthenticatedOperatorAndBoundProposal() {
    when(eventParser.cardActionValue(envelope)).thenReturn(actionValue(
        "approve", "EX-1", 1, "hash-1"
    ));
    handler.handle(taskWithSender("ou-approver"), envelope);
    verify(client).sendAction(eq("EX-1"), argThat(request ->
        "approve".equals(request.action)
            && "ou-approver".equals(request.operator)
            && Integer.valueOf(1).equals(request.proposalVersion)
            && "hash-1".equals(request.snapshotHash)
    ));
}

@Test
void rejectsMissingThreadIdWithoutCallingLangGraph() {
    when(eventParser.cardActionValue(envelope)).thenReturn(Collections.emptyMap());
    assertThrows(IllegalArgumentException.class, () -> handler.handle(task, envelope));
    verifyNoInteractions(client);
}
```

- [ ] **步骤 2：运行 action 测试确认失败**

运行：`mvn -pl yipeng-feishu-app -am -Dtest=EventStaRecoveryActionHandlerTest -Dsurefire.failIfNoSpecifiedTests=false test`

预期：FAIL，action handler 不存在。

- [ ] **步骤 3：实现单一 action handler**

注册 bean 名 `event_sta_recovery_action`。只接受 `task.appCode=sta-recovery` 和白名单 operation；`operator` 必须来自 `task.senderOpenId`，不能信任卡片 value；调用 client 后使用 `StaRecoveryFeishuService` 更新原卡片或发送结果消息。

- [ ] **步骤 4：运行 action 与模块测试**

运行：`mvn -pl yipeng-feishu-app -am -Dtest=EventStaRecoveryActionHandlerTest,MessageReceiveHandlerTest,StaRecoveryClientTest -Dsurefire.failIfNoSpecifiedTests=false test`

预期：全部通过，reactor SUCCESS。

- [ ] **步骤 5：提交任务 8**

```bash
git add yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/constants/FeishuHandlerKeys.java yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/handler/EventStaRecoveryActionHandler.java yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/handler/EventStaRecoveryActionHandlerTest.java
git commit -m "feat: resume STA recovery from Feishu cards"
```

---

### 任务 9：配置说明、全量验证与本地启动

**文件：**
- 修改：`README.md`
- 修改：`yipeng-feishu-app/README.md`
- 修改：`.env.example`（仅当文件已存在；否则在 README 列出变量名）

- [ ] **步骤 1：更新无密钥配置说明**

Python 文档只列变量名：

```text
API_HOST=127.0.0.1
API_PORT=8091
CONVERSATION_DB_PATH=.data/conversations.sqlite
ALLOW_DATABASE_WRITES=false
```

Java 文档只列 Nacos 键名：

```yaml
feishu:
  sta-recovery-base-url: http://127.0.0.1:8091
  apps:
    sta-recovery:
      routing:
        message-mode: sta_recovery
```

飞书 app id、secret、verification token 使用外部配置中心真实值，示例不得包含真实凭据。

- [ ] **步骤 2：运行 Python 全量验证**

运行：`.venv/bin/pytest -q -p no:cacheprovider`

运行：`.venv/bin/ruff check .`

运行：`.venv/bin/ruff format --check src/langgraph_sta_recovery/conversation src/langgraph_sta_recovery/api.py tests/test_conversation_*.py tests/test_api.py`

预期：全部通过。

- [ ] **步骤 3：运行 Java 全量验证**

运行：`mvn -pl yipeng-feishu-app -am test -DskipTests=false`

预期：reactor `BUILD SUCCESS`，新增 3 个测试类全部执行。

- [ ] **步骤 4：运行静态安全检查**

运行：

```bash
rg -n "app-secret: [^x]|verification-token: [^x]|API_KEY=.+|password: .+" README.md docs src tests
git diff --check
```

在 Java 根目录运行：

```bash
rg -n "app-secret: [^x]|verification-token: [^x]|password: .+" yipeng-feishu-app
git diff --check
```

预期：无真实凭据命中，diff check 通过。

- [ ] **步骤 5：启动 Python 服务并做本地健康检查**

运行：`.venv/bin/sta-recovery serve`

在另一个终端运行：`curl http://127.0.0.1:8091/health`

预期：`{"status":"ok","checkpoint":"available"}`。

- [ ] **步骤 6：启动 Java 并重放脱敏飞书事件**

Java 外部配置把 `sta-recovery-base-url` 指向 `http://127.0.0.1:8091`，回调使用 `sta-recovery` appCode。重放包含 `event_id`、`chat_id`、`message_id`、`sender.open_id` 和文本的脱敏 fixture。

预期：Java 3 秒内 ACK，异步调用 Python，发送仓库状态追问；重复 event_id 不产生第二次 Graph start。

- [ ] **步骤 7：提交文档和最终修正**

Python 仓库：

```bash
git add README.md .env.example
git commit -m "docs: explain Feishu STA recovery service"
```

如果 `.env.example` 不存在，只暂存 README。

Java 仓库：

```bash
git add yipeng-feishu-app/README.md
git commit -m "docs: explain STA recovery bot routing"
```

---

## 实施顺序与检查点

1. 完成任务 1—5 后先独立启动 Python API，并用 TestClient/HTTP 验证消息和 action 合同。
2. 完成任务 6—8 后运行 Java mock HTTP 合同测试，确认非 STA 应用无回归。
3. 任务 9 才进行双服务联调和公网映射后的真实飞书验证。
4. 任何阶段都不得把 `ALLOW_DATABASE_WRITES` 改为 true。
5. 真实飞书联调只验证到“批准被安全门阻止”。
