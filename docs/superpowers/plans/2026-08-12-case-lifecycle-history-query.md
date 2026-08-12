# STA 案件生命周期与历史查询实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 可靠关闭并解绑 LangGraph STA 案件，同时支持飞书查询全系统任意时间范围的案件统计、记录和 Langfuse Session 链路。

**架构：** LangGraph checkpoint 继续作为案件状态事实来源；`conversations.sqlite` 新增可修复的 `recovery_case` 查询索引和查询审计表。对话服务在所有 start/resume 后投影安全案件字段并统一收尾，消息路由前复核陈旧绑定；确定性时间解析器在 intake 前拦截历史查询。Java 飞书入口仅负责解析通用链接并渲染 URI 按钮。

**技术栈：** Python 3.11、LangGraph、SQLite、FastAPI、Pydantic、Typer、pytest、Java 8、Spring Boot、Fastjson2、JUnit 5、Mockito。

**执行结果（2026-08-12）：** 任务 1–6 已实现并完成自动化与本地只读验收。现有 2 个 checkpoint 已补录到案件索引，再次 dry-run 均为 unchanged；8091 已返回全系统统计、分页记录及 Langfuse Session 链接。Java 飞书入口已通过模块测试，真实群聊卡片需在 Java 服务加载对应提交后进行最终人工验收。

---

## 文件结构

### Python 仓库 `langgraph-sta-recovery`

- 创建 `src/langgraph_sta_recovery/conversation/history.py`：时间范围、历史查询意图、案件摘要、统计与 Langfuse 链路构建。
- 创建 `src/langgraph_sta_recovery/conversation/reconcile.py`：从最新 checkpoint 安全投影并补录案件索引。
- 修改 `src/langgraph_sta_recovery/conversation/store.py`：案件索引、统计、分页、查询审计与按 thread 解绑。
- 修改 `src/langgraph_sta_recovery/conversation/models.py`：安全链接及历史 API DTO。
- 修改 `src/langgraph_sta_recovery/conversation/service.py`：查询优先路由、终态投影、陈旧绑定自愈。
- 修改 `src/langgraph_sta_recovery/conversation/render.py`：终态关闭文案与安全状态摘要。
- 修改 `src/langgraph_sta_recovery/nodes/terminal.py`、`state.py`：`terminal_at`、`terminal_by`。
- 修改 `src/langgraph_sta_recovery/api.py`：案件列表和统计 API。
- 修改 `src/langgraph_sta_recovery/config.py`、`.env.example`：Langfuse Viewer 项目链接配置。
- 修改 `src/langgraph_sta_recovery/cli.py`：`reconcile-case-index` dry-run/apply。
- 创建 `tests/test_case_history.py`、`tests/test_case_reconcile.py`；扩展现有 store/service/models/api/config/CLI 测试。

### Java 仓库 `yipeng-feishu-app`

- 修改 `src/main/java/com/kp/framework/gateway/client/dto/StaRecoveryResponse.java`：链接 DTO。
- 修改 `src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java`：URI 按钮与历史摘要卡片。
- 修改 `src/test/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuServiceTest.java`：链接渲染与回归测试。

---

### 任务 1：案件索引和查询存储

**文件：**
- 修改：`src/langgraph_sta_recovery/conversation/store.py`
- 测试：`tests/test_conversation_store.py`

- [ ] **步骤 1：编写失败的案件索引测试**

```python
def test_case_projection_statistics_and_thread_unbind(tmp_path):
    with ConversationStore(tmp_path / "conversation.sqlite") as store:
        store.upsert_case(case_record("EX-1", stage="completed"))
        store.upsert_case(case_record("EX-2", stage="approval"))
        store.activate_thread(key("user-1"), "EX-1")
        store.activate_thread(key("user-2"), "EX-1")

        stats = store.case_statistics(start_utc, end_utc)
        cleared = store.clear_active_thread_by_thread_id("EX-1")

        assert stats.total == 2
        assert stats.completed == 1
        assert stats.in_progress == 1
        assert cleared == 2
```

同时测试：upsert 保留 `created_at`、终态字段、`created_at DESC/thread_id DESC` 排序、空范围零统计、游标分页、查询审计 `app_code+event_id` 幂等。

- [ ] **步骤 2：运行 store 测试确认正确失败**

运行：`.venv/bin/pytest -q tests/test_conversation_store.py`

预期：FAIL，缺少 `upsert_case`、`case_statistics`、`list_cases`、`clear_active_thread_by_thread_id` 和审计 API。

- [ ] **步骤 3：实现最小存储模型与 SQL**

实现不可变 DTO：

```python
@dataclass(frozen=True)
class RecoveryCaseRecord:
    thread_id: str
    app_code: str
    chat_id: str
    created_by: str
    old_sta_name: str
    new_sta_name: str
    repair_mode: str
    stage: str
    terminal_reason: str | None
    terminal_by: str | None
    created_at: str
    updated_at: str
    terminal_at: str | None
```

在 `_initialize()` 创建规格中的 `recovery_case`、索引及 `recovery_case_query_audit`。所有写入使用现有 `RLock + connection` 事务；列表只返回明确字段，不读取事件响应 JSON。

- [ ] **步骤 4：运行 store 测试确认通过**

运行：`.venv/bin/pytest -q tests/test_conversation_store.py`

预期：全部通过。

- [ ] **步骤 5：提交存储层**

```bash
git add src/langgraph_sta_recovery/conversation/store.py tests/test_conversation_store.py
git commit -m "feat: index STA recovery cases"
```

### 任务 2：时间范围、查询意图和安全链路

**文件：**
- 创建：`src/langgraph_sta_recovery/conversation/history.py`
- 修改：`src/langgraph_sta_recovery/conversation/models.py`
- 修改：`src/langgraph_sta_recovery/config.py`
- 修改：`.env.example`
- 创建：`tests/test_case_history.py`
- 修改：`tests/test_conversation_models.py`
- 修改：`tests/test_config.py`

- [ ] **步骤 1：编写失败的时间和查询测试**

```python
@pytest.mark.parametrize(
    ("text", "start", "end"),
    [
        ("今天处理了多少条", "2026-08-11T16:00:00+00:00", "2026-08-12T16:00:00+00:00"),
        ("本月处理情况", "2026-07-31T16:00:00+00:00", "2026-08-31T16:00:00+00:00"),
        ("2026-07-01 到 2026-08-12 的处理记录", "2026-06-30T16:00:00+00:00", "2026-08-12T16:00:00+00:00"),
    ],
)
def test_parse_history_query_uses_shanghai_natural_days(text, start, end):
    query = parse_history_query(text, now=datetime(2026, 8, 12, 10, tzinfo=SHANGHAI))
    assert query.start_utc.isoformat() == start
    assert query.end_utc.isoformat() == end
```

测试统计/列表/单案意图、最近 1–3650 天、全部历史、非历史消息返回 `None`、模糊时间返回追问、Session URL 编码、Viewer 未配置返回空链接。

- [ ] **步骤 2：运行测试确认正确失败**

运行：`.venv/bin/pytest -q tests/test_case_history.py tests/test_conversation_models.py tests/test_config.py`

预期：FAIL，缺少 history 模块、`ResponseLink` 和 Viewer 配置。

- [ ] **步骤 3：实现纯函数解析器和链接构建器**

```python
class HistoryQueryKind(StrEnum):
    STATISTICS = "statistics"
    LIST = "list"
    CASE = "case"

@dataclass(frozen=True)
class HistoryQuery:
    kind: HistoryQueryKind
    start_utc: datetime | None
    end_utc: datetime | None
    thread_id: str | None = None
    sta_name: str | None = None
```

只使用正则、`datetime`、`zoneinfo.ZoneInfo("Asia/Shanghai")`，不调用 LLM。`ConversationResponse` 增加 `links: list[ResponseLink]`。配置增加可空 `langfuse_project_id` 和 `langfuse_viewer_base_url`。

- [ ] **步骤 4：运行测试确认通过**

运行：`.venv/bin/pytest -q tests/test_case_history.py tests/test_conversation_models.py tests/test_config.py`

预期：全部通过。

- [ ] **步骤 5：提交查询语义**

```bash
git add .env.example src/langgraph_sta_recovery/config.py src/langgraph_sta_recovery/conversation/history.py src/langgraph_sta_recovery/conversation/models.py tests/test_case_history.py tests/test_conversation_models.py tests/test_config.py
git commit -m "feat: parse STA case history queries"
```

### 任务 3：统一案件投影、终态解绑和路由自愈

**文件：**
- 修改：`src/langgraph_sta_recovery/state.py`
- 修改：`src/langgraph_sta_recovery/nodes/terminal.py`
- 修改：`src/langgraph_sta_recovery/conversation/render.py`
- 修改：`src/langgraph_sta_recovery/conversation/service.py`
- 修改：`tests/test_graph_recovery.py`
- 修改：`tests/test_conversation_models.py`
- 修改：`tests/test_conversation_service.py`

- [ ] **步骤 1：编写失败的生命周期测试**

覆盖：

```python
@pytest.mark.parametrize("stage", ["completed", "cancelled"])
def test_card_action_terminal_result_unbinds_all_sessions(...):
    runtime.resume_result = terminal_result(stage)
    store.activate_thread(key("user-1"), "EX-1")
    store.activate_thread(key("user-2"), "EX-1")

    service.handle_action("EX-1", action(...))

    assert store.find_active_sessions("EX-1") == []
```

另测：新消息发现终态绑定后先解绑再创建新案件；checkpoint 缺失时清理陈旧绑定；活动案件中询问历史不会 parse intake、不会 start/resume、不会解绑；每次 start/resume 更新索引；终态响应明确“案件已关闭”。

- [ ] **步骤 2：运行测试确认正确失败**

运行：`.venv/bin/pytest -q tests/test_conversation_service.py tests/test_conversation_models.py tests/test_graph_recovery.py`

预期：FAIL，卡片终态仍残留绑定，历史查询仍进入 `_continue()`，State 缺终态审计字段。

- [ ] **步骤 3：实现统一 `_project_and_finalize`**

```python
def _project_and_finalize(self, *, result, key=None, case_context=None):
    self._store.upsert_case(project_case(result, case_context))
    if result.get("workflow_stage") in _TERMINAL_STAGES:
        self._store.clear_active_thread_by_thread_id(result["exception_id"])
```

所有 `start/resume` 结果都经过此函数。`handle_message()` 在检查 active thread 前先调用 `parse_history_query()`；历史查询返回全系统统计/记录和安全链接，保留当前 active thread。自愈时以 `runtime.inspect()` 为准。

终态 Node 使用 UTC ISO 时间；人工终止的 `terminal_by` 从恢复 payload 通过 State/audit 传递，系统成功为 `system`。

- [ ] **步骤 4：运行目标测试确认通过**

运行：`.venv/bin/pytest -q tests/test_conversation_service.py tests/test_conversation_models.py tests/test_graph_recovery.py`

预期：全部通过。

- [ ] **步骤 5：提交生命周期服务**

```bash
git add src/langgraph_sta_recovery/state.py src/langgraph_sta_recovery/nodes/terminal.py src/langgraph_sta_recovery/conversation/render.py src/langgraph_sta_recovery/conversation/service.py tests/test_graph_recovery.py tests/test_conversation_models.py tests/test_conversation_service.py
git commit -m "fix: close terminal STA conversations"
```

### 任务 4：历史查询 API 和 checkpoint 补录

**文件：**
- 创建：`src/langgraph_sta_recovery/conversation/reconcile.py`
- 修改：`src/langgraph_sta_recovery/api.py`
- 修改：`src/langgraph_sta_recovery/cli.py`
- 创建：`tests/test_case_reconcile.py`
- 修改：`tests/test_api.py`
- 修改：`tests/test_runtime_and_cli.py`

- [ ] **步骤 1：编写失败的 API 与补录测试**

```python
def test_reconcile_dry_run_does_not_write_and_apply_is_idempotent(...):
    report = reconcile_case_index(checkpointer, store, apply=False)
    assert report.created == 1
    assert store.get_case("EX-1") is None

    first = reconcile_case_index(checkpointer, store, apply=True)
    second = reconcile_case_index(checkpointer, store, apply=True)
    assert first.created == 1
    assert second.unchanged == 1
```

API 测试 `/api/v1/cases/statistics`、`/api/v1/cases` 的时间校验、分页、空结果和安全字段；CLI 测试帮助中出现命令，dry-run 不写，apply 写入。

- [ ] **步骤 2：运行测试确认正确失败**

运行：`.venv/bin/pytest -q tests/test_case_reconcile.py tests/test_api.py tests/test_runtime_and_cli.py`

预期：FAIL，缺少 reconciliation、API 与 CLI 命令。

- [ ] **步骤 3：实现最新 checkpoint 去重与只读 API**

`SqliteSaver.list(None)` 可能返回同一 thread 的多个 checkpoint；按首次遇到的最新记录去重，并只读取 `checkpoint["channel_values"]`。无 `exception_id` 或缺少必要案件字段的 checkpoint 计入 skipped，不将内部 metadata 写入案件索引。

API 调用 service/store 的显式查询方法，不暴露 SQLite 或 checkpoint 对象。CLI 默认 dry-run，只有 `--apply` 写入，输出 JSON 数量报告。

- [ ] **步骤 4：运行目标测试确认通过**

运行：`.venv/bin/pytest -q tests/test_case_reconcile.py tests/test_api.py tests/test_runtime_and_cli.py`

预期：全部通过。

- [ ] **步骤 5：提交查询接口与补录**

```bash
git add src/langgraph_sta_recovery/conversation/reconcile.py src/langgraph_sta_recovery/api.py src/langgraph_sta_recovery/cli.py tests/test_case_reconcile.py tests/test_api.py tests/test_runtime_and_cli.py
git commit -m "feat: query and reconcile STA case history"
```

### 任务 5：飞书链路按钮和历史响应呈现

**文件：**
- 修改：`src/main/java/com/kp/framework/gateway/client/dto/StaRecoveryResponse.java`
- 修改：`src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java`
- 修改：`src/test/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuServiceTest.java`

- [ ] **步骤 1：编写失败的 Java 渲染测试**

```java
@Test
void historyLinksRenderAsUriButtonsWithoutRecoveryCallback() {
    StaRecoveryResponse response = historyResponse();

    String card = service.buildCard(response);

    assertThat(card).contains("查看执行链路");
    assertThat(card).contains("http://127.0.0.1:3000/project/project-1/sessions/EX-1");
    assertThat(card).doesNotContain("sta_recovery_action");
}
```

保留现有 action 测试，验证审批按钮仍使用 callback 且包含 `thread_id/proposal_version/snapshot_hash`。

- [ ] **步骤 2：运行 Java 测试确认正确失败**

运行：`mvn -pl yipeng-feishu-app -Dtest=StaRecoveryFeishuServiceTest test`

预期：FAIL，DTO 无 links 且卡片不渲染 URI 按钮。

- [ ] **步骤 3：实现链接 DTO 和 URI button**

```java
public static class ResponseLink {
    public String label;
    public String url;
}
```

链接按钮使用飞书 `behaviors:[{"type":"open_url","default_url":...}]`，不放入业务回调值。对 label/url 做空值过滤；Python 已限制最多 10 条，Java 继续执行 29KB 卡片上限降级。

- [ ] **步骤 4：运行 Java 目标测试确认通过**

运行：`mvn -pl yipeng-feishu-app -Dtest=StaRecoveryFeishuServiceTest,StaRecoveryClientTest,EventStaRecoveryActionHandlerTest,MessageReceiveHandlerTest test`

预期：全部通过。

- [ ] **步骤 5：提交 Java 飞书变更**

```bash
git add yipeng-feishu-app/src/main/java/com/kp/framework/gateway/client/dto/StaRecoveryResponse.java yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuServiceTest.java
git commit -m "feat: render STA recovery trace links"
```

### 任务 6：全量回归、运行配置和本地验收

**文件：**
- 修改：`README.md`
- 修改：`docs/superpowers/plans/2026-08-12-langfuse-observability.md`

- [ ] **步骤 1：运行 Python 全量测试与静态检查**

运行：

```bash
.venv/bin/pytest -q
.venv/bin/ruff check src tests
git diff --check
```

预期：全部测试通过、ruff 零错误、diff-check 零输出。

- [ ] **步骤 2：运行 Java 模块测试**

运行：

```bash
mvn -pl yipeng-feishu-app test
```

预期：BUILD SUCCESS。

- [ ] **步骤 3：补录现有本地 checkpoint**

先运行 dry-run：

```bash
.venv/bin/sta-recovery reconcile-case-index --dry-run
```

确认只读报告后运行：

```bash
.venv/bin/sta-recovery reconcile-case-index --apply
```

不得读取或修改 MySQL 业务表；该命令只操作两个本地 SQLite。

- [ ] **步骤 4：更新忽略的本地运行配置并重启 8091**

设置：

```text
LANGFUSE_PROJECT_ID=sta-recovery-local-project
LANGFUSE_VIEWER_BASE_URL=http://127.0.0.1:3000
```

重新加载现有 launchd 服务，验证 `/health`、`/api/v1/observability`、历史统计 API。

- [ ] **步骤 5：完成不写生产数据的端到端验收**

使用模拟/只读案件验证：

1. 终态案件的新消息创建新 thread；
2. “本月处理了多少条”返回全局状态拆分；
3. “查看本月处理记录”返回最多 10 条和可访问 Session 链接；
4. 查询期间活动 thread 保持不变；
5. Langfuse 不可用时统计仍成功。

- [ ] **步骤 6：更新文档并提交**

```bash
git add README.md docs
git commit -m "docs: document STA case history queries"
```

- [ ] **步骤 7：最终工作树和提交审计**

运行：

```bash
git status --short
git log --oneline -8
```

预期：仅存在明确说明的本地忽略配置，无未提交代码或文档修改。
