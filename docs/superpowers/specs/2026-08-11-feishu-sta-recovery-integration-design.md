# 飞书 STA 异常恢复对话接入设计

## 1. 目标

在不改变现有 STA 恢复业务规则的前提下，打通以下最小闭环：

1. 业务人员向“STA 异常恢复助手”发送自然语言异常描述。
2. `yipeng-feishu-app` 接收飞书消息并转发给常驻的 LangGraph HTTP 服务。
3. LangGraph 服务整理输入、启动或恢复同一 `thread_id`，并返回追问、方案或终态摘要。
4. 飞书项目把结构化响应渲染为文本或卡片。
5. 审批按钮恢复同一 LangGraph 案件；本地联调期间数据库写入保持关闭。

第一阶段验证的是对话、真实只读查询、checkpoint 和审批交互，不验证真实数据库修改与 Pulsar 发布。

## 2. 已确认的架构决策

### 2.1 飞书入口

- 使用已经创建的飞书自建应用机器人。
- 应用编码为 `sta-recovery`。
- 事件与卡片回调入口为 `https://feishu.oceanwear.online/api/feishu/sta-recovery`。
- 继续复用 `yipeng-feishu-app`，不创建新的 Java 服务。
- 不使用只能单向通知的群 Webhook 自定义机器人。

### 2.2 职责边界

`yipeng-feishu-app` 是渠道适配器：

- 校验飞书回调；
- 按 `event_id` 幂等落库并异步处理；
- 提取 `app_code`、`chat_id`、`message_id` 和 `sender_open_id`；
- 调用 LangGraph 内部 HTTP API；
- 发送文本、卡片并处理按钮回调。

`langgraph-sta-recovery` 是业务工作流服务：

- 从自然语言提取候选业务字段；
- 保存 intake 草稿和当前活动案件；
- 创建并恢复 LangGraph `thread_id`；
- 执行真实只读 MySQL 与领星查询；
- 生成确定性修复计划和 SQL Preview；
- 返回渠道无关的文本、动作与安全摘要；
- 通过现有写入开关阻止未授权的数据库修复。

大模型只负责输入整理与方案解释，不负责审批，不直接生成可执行修改指令，也不绕过 Graph 调用数据库写接口。

## 3. 第一阶段范围

### 3.1 支持

- 飞书单聊文本消息；
- 一条自然语言中提取旧 STA、新 STA、异常原因、目标 SKU 和修复类型；
- 字段缺失时继续追问；
- `warehouse_operation_status=unknown` 时询问仓库状态；
- 将“已完成”“现场没操作”“取消”等回答绑定到当前待补字段；
- 真实只读数据查询；
- 展示迁移商品数、删除数据数、重置箱子数、方案版本和快照摘要；
- 查看 SQL；
- 批准、修改、拒绝按钮回调；
- SQLite checkpoint 和本地对话索引持久化；
- 相同飞书 `event_id` 重放不重复启动或恢复 Graph。

### 3.2 暂不支持

- 部门可见范围和审批人白名单；
- 群聊中的多用户共同编辑一个案件；
- 一个用户同时并行处理多个未完成案件；
- 图片、文件或语音输入；
- PostgreSQL checkpointer；
- 真正的数据库写入与 Pulsar 发布；
- scheduler 自动唤醒上传和配送等待节点；
- MCP、Skill 或 Agent Server 封装。

第一阶段每个 `app_code + chat_id + sender_open_id` 最多有一个活动案件。终止或完成后，下一条异常描述才能创建新案件。

## 4. 对话语义

### 4.1 新案件

没有活动案件时，自然语言消息进入 intake：

```text
旧 STA 生成的 5 个货件数量不一致，
已经重新创建 RP...0811...
```

模型输出不可信的结构化草稿。系统随后使用 Pydantic 和业务规则归一化：

- 精确提取出现的 STA 名称；
- 没有目标 SKU 且描述为取消后整体重建时，候选模式为 `full_sta_migration`；
- 明确列出 SKU 时，候选模式为 `remove_skus`；
- 没有明确仓库状态时使用 `unknown`；
- 模型没有提供的字段不得猜测。

达到 Graph 的最小输入要求后创建 `exception_id/thread_id` 并调用 Graph。仓库状态允许以 `unknown` 启动，由现有 Graph 在任何外部读取前进入人工中断。

### 4.2 继续对话

存在活动案件时，不把短回答当作新的异常描述。服务先检查 checkpoint 当前中断类型：

- `manual_intervention` 且原因是仓库状态确认：只允许归一化为 `completed`、`not_started` 或 `terminate`；
- `approval`：自然语言只允许作为修改意见，批准和拒绝优先使用卡片按钮；
- `upload_wait`、`delivery_wait`：第一阶段返回“案件正在等待后续检查”，不由自然语言越过等待节点；
- 没有可恢复中断：返回当前案件状态，不创建替代线程。

“已完成”的含义来自 checkpoint 中正在等待的字段，而不是大模型独立猜测。

### 4.3 歧义处理

以下表达不能自动确认仓库完成：

- “差不多了”；
- “应该好了”；
- “可以了”；
- “没问题”。

遇到歧义时继续追问，并列出明确选项。任何无法通过枚举、格式和业务规则验证的模型输出都不得进入 Graph。

## 5. LangGraph HTTP 合同

API 使用内部网络，第一阶段提供四个端点。

### 5.1 健康检查

```http
GET /health
```

只报告进程、配置完整性和 checkpoint 可用性，不返回密钥或数据库连接串。

### 5.2 接收对话消息

```http
POST /api/v1/conversations/messages
Content-Type: application/json
```

请求：

```json
{
  "event_id": "飞书事件 ID",
  "channel": "feishu",
  "app_code": "sta-recovery",
  "chat_id": "飞书会话 ID",
  "chat_type": "p2p",
  "message_id": "飞书消息 ID",
  "sender_id": "飞书 open_id",
  "text": "用户原始文本"
}
```

响应使用统一渲染模型：

```json
{
  "event_id": "飞书事件 ID",
  "thread_id": "EX-...",
  "stage": "manual_intervention",
  "interrupt_kind": "manual_intervention",
  "text": "已识别为整体迁移。仓库是否已经完成作业？",
  "summary": {},
  "actions": [
    {"id": "warehouse_completed", "label": "已完成"},
    {"id": "warehouse_not_started", "label": "尚未开始"},
    {"id": "terminate", "label": "取消"}
  ]
}
```

相同 `event_id` 必须返回第一次处理结果，不得再次调用模型、查询接口或 Graph。

### 5.3 恢复案件

```http
POST /api/v1/cases/{thread_id}/actions
```

请求：

```json
{
  "event_id": "卡片回调事件 ID",
  "action": "approve",
  "operator": "飞书 open_id",
  "comment": "",
  "proposal_version": 1,
  "snapshot_hash": "审批卡片绑定的快照"
}
```

第一阶段动作：

- `warehouse_completed`；
- `warehouse_not_started`；
- `view_sql`；
- `approve`；
- `revise`；
- `reject`；
- `terminate`。

服务必须先验证 thread 存在、当前 interrupt 类型匹配、方案版本匹配和快照匹配。`approve` 继续受 `ALLOW_DATABASE_WRITES` 保护；关闭时返回明确的 blocked 响应，不执行数据库修改或发布消息。

### 5.4 查询案件安全摘要

```http
GET /api/v1/cases/{thread_id}
```

只返回白名单字段、计数、方案说明和 SQL Preview，不返回完整 Graph State、数据库配置、模型密钥或原始外部响应。

## 6. LangGraph 服务内部组件

### 6.1 `ConversationRegistry`

使用独立 SQLite 表保存：

- channel；
- app_code；
- chat_id；
- sender_id；
- active_thread_id；
- intake_draft；
- last_event_id；
- last_response；
- updated_at。

它只负责“飞书会话映射到哪个 Graph thread”，Graph State 仍由 LangGraph checkpointer 保存。不得把完整业务 State 复制到会话表。

### 6.2 `NaturalLanguageIntakeService`

从现有智谱输入整理能力提取通用实现，不依赖 simulation profile。它返回候选草稿，并由确定性规则完成：

- STA 名称校正；
- SKU 字符串归一化；
- repair mode 校验；
- 仓库状态受约束分类；
- 缺失字段计算。

### 6.3 `RecoveryConversationService`

这是 HTTP 层唯一调用的应用服务：

1. 按 `event_id` 检查幂等；
2. 查询活动 thread；
3. 根据 checkpoint 中断决定 intake、start 或 resume；
4. 调用真实 Graph；
5. 将 Graph 结果转换为安全响应；
6. 原子保存活动 thread 与响应。

HTTP controller 不直接拼装 `Command(resume=...)`。

### 6.4 服务生命周期

进程启动时创建并复用：

- `RuntimeSettings`；
- MySQL repository；
- 领星 client；
- Pulsar publisher；
- 智谱模型；
- SQLite checkpointer；
- 编译后的 Graph。

进程退出时统一关闭外部客户端。对同一 `thread_id` 的 start/resume 需要串行化，防止两次飞书回调并发恢复同一 checkpoint。

## 7. Java 飞书网关改动

### 7.1 配置

在外部配置中心增加 `feishu.apps.sta-recovery`，密钥只放 Nacos 或本地忽略文件。路由配置使用：

```yaml
routing:
  message-mode: sta_recovery
```

LangGraph 服务地址单独配置，不在代码中硬编码生产 URL。

### 7.2 消息路由

`MessageReceiveHandler` 根据当前应用的 `routing.messageMode` 分流：

- `chat`：保持现有 CoPaw 行为；
- `sta_recovery`：调用 LangGraph 对话 API。

现有应用行为不得因 STA 接入改变。

### 7.3 卡片动作

STA 卡片统一使用 action `sta_recovery_action`，具体操作放在 value 的 `operation` 字段中。单个 Handler 处理查看 SQL、仓库状态、批准、修改和拒绝，避免为每个按钮创建重复类。

按钮 value 必须携带：

- thread_id；
- operation；
- proposal_version；
- snapshot_hash。

Java 不解释业务动作，只把经过格式校验的字段和回调操作人转发给 LangGraph 服务。

### 7.4 飞书响应

- 普通追问使用文本或轻量卡片；
- 方案使用 2.0 卡片；
- SQL 通过“查看 SQL”动作单独返回，避免审批卡片超过大小限制；
- 外部查询耗时期间先使用现有表情确认，最终结果异步发送；
- LangGraph 不可用时返回可重试提示，原事件任务保留 FAILED 状态供排查。

## 8. 安全门

权限白名单可以后置，但第一阶段仍必须满足：

- 不记录或返回飞书、智谱、MySQL、领星和 Pulsar 密钥；
- 不接受请求体传入数据库连接或模型配置；
- `ALLOW_DATABASE_WRITES=false`；
- approve 被写入开关阻止；
- thread 不存在时恢复失败，不创建空 thread；
- 卡片携带的 proposal version 和 snapshot hash 必须与 checkpoint 一致；
- HTTP 响应只输出白名单状态；
- 现有飞书回调验签的空 token 放行和未使用请求签名问题，在启用真实写入前必须修复。

## 9. 本地开发与联调

公开飞书回调地址不能直接访问开发机的 localhost。因此分两层验证：

1. 本地合同测试：使用固定飞书事件 fixture 调用 Java controller，再由 mock HTTP server 验证转发与卡片渲染。
2. 本地双服务联调：Java 调用本机 LangGraph API，直接向 Java endpoint 重放脱敏事件。
3. 飞书真实联调：部署 Java 改动和可访问的 LangGraph 服务后，再把已创建机器人指向公开 `sta-recovery` 回调。

真实联调先验证消息、追问、只读查询、SQL Preview 和审批阻止，不点击或开启真实数据库写入。

## 10. 测试与验收

### 10.1 Python

- 新消息创建 intake 草稿；
- 完整输入创建唯一 thread；
- 相同 event_id 幂等回放；
- “已完成”只在仓库确认 interrupt 下恢复；
- 歧义回答继续追问；
- 不存在 thread 的 action 返回 404 且不创建 checkpoint；
- approval 响应包含方案版本、快照和 SQL 摘要；
- 写入关闭时 approve 返回 blocked；
- API 不泄漏完整 State 或配置；
- 现有 Graph 测试全部继续通过。

### 10.2 Java

- 非 STA 应用仍调用 CoPaw；
- `sta-recovery` 调用 LangGraph client；
- 请求正确携带 event、chat、message 和 sender 标识；
- 追问响应能发送；
- approval 响应能渲染 2.0 卡片；
- `sta_recovery_action` 正确转发操作人与绑定字段；
- LangGraph 超时或失败不会在飞书回调线程中阻塞 3 秒；
- 不在日志打印密钥和完整 SQL 以外的敏感原始响应。

### 10.3 第一阶段完成标准

使用真实飞书机器人完成以下演示：

1. 用户发送包含新旧 STA 的异常描述；
2. 机器人识别整体迁移并询问仓库状态；
3. 用户回答“已完成”；
4. 系统读取真实数据并返回方案卡片；
5. 用户查看 SQL；
6. 用户点击批准；
7. 系统明确提示本地安全门阻止真实写入；
8. 重复事件不创建第二个案件，也不重复查询或恢复。

