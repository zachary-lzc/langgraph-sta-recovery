# STA 案件生命周期与历史查询设计

> 实现状态（2026-08-12）：已完成代码与自动化测试，真实飞书消息展示仍需在 Java 服务加载对应提交后验收。LangGraph checkpoint 是案件事实来源，`recovery_case` 仅作为可重建查询索引。

## 1. 背景与目标

当前飞书会话以 `channel + app_code + chat_id + sender_id` 关联一个
`active_thread_id`。Graph 通过 `workflow_stage=completed/cancelled` 表达终态，但卡片操作
到达终态后尚未统一解除会话绑定，服务在“写入终态 checkpoint”和“清理会话路由”之间退出时
也可能残留旧绑定。结果是新异常消息可能继续进入旧案件。

本次交付同时解决两个相互关联的问题：

1. 以 LangGraph checkpoint 为案件状态事实来源，可靠关闭案件并解除所有会话绑定；
2. 建立可查询的案件索引，支持用户通过飞书查询整个 STA 异常恢复系统在任意时间范围内的
   受理、完成、取消和处理中案件，并获得安全的 Langfuse 执行链路。

本次不把 Langfuse 当作业务数据库，不从 Trace 数量推导案件数量；一次案件可以产生多次
`start/resume` Trace，但业务统计始终按唯一 `thread_id` 计数。

## 2. 设计原则

- **事实唯一**：案件当前状态以最新 LangGraph checkpoint 为准。
- **索引可修复**：`recovery_case` 是查询索引，不得反向覆盖 Graph State。
- **确定性路由**：统计意图和时间范围由规则解析；无法唯一识别时追问，不让 LLM 猜测。
- **查询无副作用**：历史查询不创建 thread、不恢复 Graph、不改变活动案件、不产生 Graph Trace。
- **安全摘要**：历史响应不包含完整 State、SQL、SKU 明细、连接信息或密钥。
- **终态可审计**：结束状态、原因、时间和操作人均持久化。
- **全局口径**：首版查询整个 STA 异常恢复系统，不按群聊、发起人或部门过滤；保留查询人身份供审计。

## 3. 案件状态模型

### 3.1 活动态与终态

以下均为活动态：

- `intake`
- `evidence`
- `planning`
- `approval`
- `repairing`
- `upload_wait`
- `delivery_wait`
- `manual`

以下为终态：

- `completed`：数据库修复、装箱上传、shipment 匹配和配送恢复全部验证成功；
- `cancelled`：人工拒绝或终止，或者仓库尚未开始作业并交回标准业务流程。

`manual`、`approval` 和可重试失败都不是终态。

### 3.2 终态不变量

案件进入终态后必须满足：

- `workflow_stage` 为 `completed` 或 `cancelled`；
- `terminal_reason` 非空；
- `terminal_at` 非空；
- `next_check_at` 和 `waiting_reason` 为空；
- Graph 到达 `END`，不存在可恢复 interrupt；
- 所有指向该 `thread_id` 的 `conversation_session.active_thread_id` 已清空。

State 新增：

```python
terminal_at: str | None
terminal_by: str | None
```

系统自动完成时 `terminal_by="system"`；人工拒绝、取消或终止时保存操作人的飞书 `open_id`。

## 4. 持久化模型

在现有 `conversations.sqlite` 中增加 `recovery_case`：

```sql
CREATE TABLE IF NOT EXISTS recovery_case (
    thread_id TEXT PRIMARY KEY,
    app_code TEXT NOT NULL,
    chat_id TEXT NOT NULL,
    created_by TEXT NOT NULL,
    old_sta_name TEXT NOT NULL,
    new_sta_name TEXT NOT NULL,
    repair_mode TEXT NOT NULL,
    stage TEXT NOT NULL,
    terminal_reason TEXT,
    terminal_by TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    terminal_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_recovery_case_created_at
    ON recovery_case(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_recovery_case_stage_created_at
    ON recovery_case(stage, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_recovery_case_old_sta
    ON recovery_case(old_sta_name);
CREATE INDEX IF NOT EXISTS idx_recovery_case_new_sta
    ON recovery_case(new_sta_name);

CREATE TABLE IF NOT EXISTS recovery_case_query_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL,
    app_code TEXT NOT NULL,
    queried_by TEXT NOT NULL,
    query_kind TEXT NOT NULL,
    range_start TEXT,
    range_end TEXT,
    result_count INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(app_code, event_id)
);
```

数据库时间统一存 UTC ISO-8601。展示和自然语言时间范围使用 `Asia/Shanghai`。

案件首次 `runtime.start()` 成功后写入索引。每次 `start/resume` 返回后，将安全字段投影到索引；
索引更新失败不得回滚已经持久化的 Graph checkpoint，而是记录错误并允许后续协调修复。

## 5. 终态解绑与自愈

### 5.1 正常结束

所有可能推进 Graph 的入口必须调用同一个收尾函数：

```text
Graph start/resume 返回
→ 更新 recovery_case 投影
→ 若 checkpoint 为 completed/cancelled
→ 按 thread_id 清空所有 conversation_session 绑定
→ 返回终态飞书响应
```

`ConversationStore` 增加：

```python
clear_active_thread_by_thread_id(thread_id: str) -> int
```

该方法不依赖原始 `ConversationKey`，因此卡片操作、后台检查和未来调度器都能解绑。

### 5.2 新消息路由前自愈

收到普通消息且存在 `active_thread_id` 时：

1. 检查 checkpoint 是否存在；
2. 读取最新 Graph State；
3. 如果是终态，则更新案件索引、按 `thread_id` 解绑并把本次消息作为新请求处理；
4. 如果 checkpoint 不存在，则清除陈旧绑定并把本次消息作为新请求处理；
5. 只有活动 checkpoint 才允许进入 `_continue()`。

该逻辑处理两个 SQLite 之间无法原子提交的故障窗口。

## 6. 历史数据补录与协调

新增只读命令：

```text
sta-recovery reconcile-case-index --dry-run
sta-recovery reconcile-case-index --apply
```

命令使用 `SqliteSaver.list(None)` 枚举 checkpoint，只保留每个 `thread_id` 的最新 checkpoint，
从 State 中提取安全案件字段并 upsert `recovery_case`。`--dry-run` 只输出新增、更新、跳过和失败数量。

服务启动后执行轻量协调：

- 复核所有非终态索引记录的最新 checkpoint；
- 更新状态发生漂移的记录；
- 为已经进入终态的记录补充终态字段并解除残留会话绑定。

完整历史补录仍由显式 CLI 执行，避免每次启动扫描全部 checkpoint。

## 7. 历史查询合同

### 7.1 支持的时间表达

- 今天、昨天；
- 本周、上周；
- 本月、上月；
- 最近 N 天，其中首版 `N` 范围为 1–3650；
- `YYYY-MM-DD 到 YYYY-MM-DD`；
- 全部历史。

自然日、周和月按 `Asia/Shanghai` 计算，查询前转换为左闭右开 UTC 区间：

```text
[from_utc, to_utc)
```

日期区间的结束日期包含全天，例如“2026-07-01 到 2026-08-12”转换为
`[2026-07-01 00:00 +08:00, 2026-08-13 00:00 +08:00)`。

### 7.2 查询意图

确定性识别以下意图：

- 统计：`今天处理了多少条`、`本月处理情况`；
- 列表：`上个月有哪些案件`、`查看最近 90 天处理记录`；
- 单案：`查看案件 EX-20260812-...`、`查看 RP... 的处理记录`。

“处理了多少条”的定义：

```text
受理总数 = created_at 落在时间范围内的唯一 thread_id 数
已完成   = 上述案件中当前 stage=completed
已取消   = 上述案件中当前 stage=cancelled
处理中   = 上述案件中其他 stage
已结束   = 已完成 + 已取消
```

统计按案件创建时间归属时间范围；例如七月创建、八月完成的案件计入七月受理统计。响应同时提供
当前状态拆分，避免把“八月完成量”与“八月受理案件的当前完成数”混淆。本次不提供按终结时间统计。

### 7.3 分页与限制

- 默认按 `created_at DESC, thread_id DESC` 排序；
- 飞书首条响应最多展示 10 条；
- API 使用游标分页，默认 20、最大 100；
- 全部历史查询必须分页，不拼接超长飞书消息；
- 统计始终基于完整时间范围，不受列表分页影响。

## 8. 路由优先级

普通飞书消息按以下顺序处理：

```text
明确的历史统计/记录查询
→ 明确 thread_id 的卡片操作
→ 飞书回复链（后续能力）
→ 消息中明确 STA 与案件索引匹配（后续能力）
→ 当前唯一活动案件
→ 新案件 intake
```

因此用户处理案件期间询问“本月处理了多少条”只执行只读历史查询，不会恢复当前 Graph，
也不会清空或覆盖活动案件。

无法解析时间范围时返回可执行追问，不创建 Graph：

```text
请说明查询范围，例如“本月”“最近 90 天”或“2026-07-01 到 2026-08-12”。
```

## 9. API 与飞书响应

新增 API：

```text
GET /api/v1/cases?from=&to=&stage=&cursor=&limit=
GET /api/v1/cases/statistics?from=&to=
```

自然语言飞书查询继续使用现有：

```text
POST /api/v1/conversations/messages
```

`ConversationResponse` 增加通用安全链接：

```json
{
  "links": [
    {
      "label": "查看执行链路",
      "url": "http://127.0.0.1:3000/project/PROJECT_ID/sessions/THREAD_ID"
    }
  ]
}
```

统计回复：

```text
STA 异常处理统计
范围：2026-08-01 至 2026-08-12

受理：12
已完成：7
已取消：2
处理中：3
已结束：9
```

记录回复最多展示最近 10 条，每条包含：案件编号、状态、旧/新 STA、创建或结束时间和执行链路。

终态回复必须明确：

```text
该案件已关闭，后续发送的新异常将创建新案件。
```

Java 飞书端扩展 DTO 和卡片渲染，链接使用 URI 类型按钮或 Markdown 链接；不得把内部 API 密钥
放入 URL。超过飞书卡片大小时降级为安全文本和最多 10 条链接。

## 10. Langfuse 链路配置

新增配置：

```text
LANGFUSE_PROJECT_ID=sta-recovery-local-project
LANGFUSE_VIEWER_BASE_URL=http://127.0.0.1:3000
```

链接格式：

```text
{viewer_base_url}/project/{project_id}/sessions/{url_encoded_thread_id}
```

Viewer 未配置时不返回链接。Langfuse 不可用时历史统计和案件查询仍必须正常工作。
本地 `127.0.0.1` 链接仅供本机开发；部署到团队环境时必须配置业务用户可访问的内网地址。

## 11. 权限与安全

- 首版统计整个 STA 异常恢复系统的案件，不按群或人员过滤；
- 每次查询将 `event_id`、查询人、时间范围、查询类型和结果数量写入
  `recovery_case_query_audit`；唯一键与现有事件幂等保持一致；
- 查询响应不返回 SQL Preview、完整 State、SKU 明细、消息正文、密钥和数据库信息；
- 链路 URL 不携带认证信息；访问控制由 Langfuse 自身登录负责；
- 事件 `event_id` 幂等继续生效，同一飞书事件不得重复执行查询或发送不同结果。

## 12. 错误处理

- 案件索引为空：返回零统计或“该范围内没有案件”，不报错；
- 单案不存在：返回“未找到案件”，不创建新案件；
- checkpoint 与索引状态不一致：查询单案时以 checkpoint 修复索引后返回；
- Langfuse 未配置或不可达：省略链接，不影响业务查询；
- 时间范围超过十年：允许查询但强制分页；
- `from >= to`：返回输入错误；
- 索引更新失败：记录错误，Graph 结果仍返回；后续协调任务负责修复。

## 13. 测试与验收

### 13.1 Python

- 自然语言时间范围覆盖今天、昨天、本周、上周、本月、上月、最近 N 天、日期区间、全部；
- 时间区间按上海时区转换且结束日期包含全天；
- 统计按唯一 `thread_id` 和 `created_at` 口径正确拆分；
- 历史查询不调用 parser、`runtime.start()` 或 `runtime.resume()`；
- 有活动案件时查询历史不会改变 `active_thread_id`；
- 普通消息、卡片操作和检查动作到达终态后均按 `thread_id` 解绑；
- 新消息遇到终态或缺失 checkpoint 的陈旧绑定时自动清理并创建新案件；
- CLI dry-run 不写索引，apply 可幂等补录；
- Viewer 未配置时不返回链接，配置后 URL 正确编码；
- API 分页、空结果、非法时间和单案不存在行为明确。

### 13.2 Java 飞书端

- DTO 能解析 `links`；
- 统计和记录文本正确发送；
- 链路按钮为 URI 行为，不进入 `sta_recovery_action` 回调；
- 长响应降级时保留统计和最多 10 条记录链接；
- 现有批准、拒绝、检查和 SQL 卡片无回归。

### 13.3 端到端验收

1. 创建并完成案件 A，确认 Graph 为终态且会话路由已解绑；
2. 同一用户发送新异常，创建案件 B 而不是恢复 A；
3. 用户在 B 活动期间询问“本月处理了多少条”，返回全系统统计且 B 仍保持活动；
4. 查询“查看本月处理记录”，返回最近案件及可访问的 Langfuse Session 链路；
5. 重启 8091 后重复以上查询，结果保持一致；
6. 人工制造终态 checkpoint 与残留 active_thread 的不一致，新消息触发自愈；
7. 对现有 checkpoint 执行 dry-run 和 apply，确认历史记录幂等补录。

## 14. 不在本次范围

- 按部门、角色、群聊或发起人实施权限过滤；
- 同一飞书用户并行活动案件的案件选择卡片；
- 飞书 `root_message_id` 回复链绑定；
- 按终结时间统计完成量；
- 将 Langfuse 数据作为业务审计或恢复来源；
- PostgreSQL checkpointer、多实例分布式锁和生产调度器。
