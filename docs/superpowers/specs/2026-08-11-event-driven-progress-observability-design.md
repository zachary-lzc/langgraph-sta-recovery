# STA 恢复事件驱动进度观测设计

日期：2026-08-11
状态：已确认，待实现计划

## 1. 背景与问题

当前 LangGraph 能可靠编排数据库修复、装箱上传、shipment 匹配和配送恢复，但飞书卡片只展示整体状态：

- 上传状态；
- shipment 匹配状态；
- 已匹配箱数与预期箱数；
- 配送状态。

配送后续实际由现有 Java Pulsar 消费链执行，内部包含多个异步步骤：

1. 生成运输列表；
2. 生成配送日期；
3. 确认配送服务；
4. 更新 shipment 箱规；
5. 完成箱规异步任务并更新箱子状态。

这些中间事实没有被持久化，因此 LangGraph 只能从最终数据库字段推断“未完成/已完成”，无法准确回答 5 个 shipment 分别处于哪个步骤。案件完成后，旧飞书卡片仍可能保留“检查进度”按钮；再次点击时当前服务返回 409，因为 terminal State 已没有 interrupt。

## 2. 目标

- 精确展示每个 shipment 的当前步骤和对应箱子完成情况；
- Java 继续负责执行业务步骤，LangGraph 负责接收事实、更新进度和决定流程是否自动恢复；
- 外部步骤达到关键里程碑后自动恢复相同 `thread_id`，无需人工反复点击推进；
- “检查进度”成为幂等查询：等待中可检查，已完成或已取消时也返回最新状态，不再返回 409；
- 使用追加事件保存审计历史，同时避免 LangGraph State 无限增长；
- 保持现有业务 Topic 和 DTO Schema 不变。

## 3. 非目标

- 不重写现有 Java 配送算法；
- 不让大模型判断技术任务是否成功；
- 不把原始异常堆栈、鉴权信息或请求密钥展示到飞书；
- 不要求飞书卡片在每条进度事件到达时主动刷新；首版由用户点击“检查进度”读取最新状态，Graph 的里程碑恢复仍自动进行；
- 不在 LangGraph checkpoint 中保存完整事件历史。

## 4. 总体架构

```text
LangGraph
  └─ 发布现有业务命令，消息属性携带 correlation
       ├─ thread_id
       └─ idempotency_key

现有 Java Pulsar Consumers
  ├─ 执行业务步骤
  ├─ 将 correlation 属性传递到下游消息
  └─ 每个步骤追加 progress outbox 事件

Java Progress Outbox Relay
  └─ 重试发布 sta_recovery_progress JSON 事件

sta_recovery_progress Topic
  └─ Python Progress Consumer
       ├─ 校验并幂等写入 progress_event 表
       ├─ 对里程碑事件恢复对应 LangGraph thread
       └─ 失败时不确认消息，进入 Pulsar 重试/DLQ

飞书“检查进度”
  └─ Python 查询 progress_event + 当前业务表
       └─ 返回整体流程和每个 shipment 的最新状态
```

Java 只上报已经发生的事实，不决定 LangGraph 路由。LangGraph 不读取 Java 日志，也不通过自然语言猜测进度。进度发布使用 Outbox，避免 Progress broker 短暂不可用时让已经成功的外部业务调用被重新执行。

## 5. 关联标识传播

现有 Python 发布消息已经携带 `idempotency_key` Pulsar property。新增以下 properties：

| 属性 | 示例 | 用途 |
|---|---|---|
| `recovery_thread_id` | `EX-20260811-090834-293DBE` | 定位 LangGraph checkpoint |
| `recovery_idempotency_key` | `EX-...:1:delivery:1` | 关联本次恢复动作 |
| `recovery_proposal_version` | `1` | 防止旧方案事件污染新方案 |

Java 每次产生下游业务消息时复制这三个 properties。properties 不改变现有 DTO 或 Pulsar Schema，因此不会再次触发 Java/Python Schema 兼容问题。

没有 correlation properties 的历史业务消息照常执行，但不发布 STA 恢复进度事件，避免把普通业务任务错误归入 LangGraph 案件。

## 6. 进度事件合同

新 Topic：`sta_recovery_progress`。

首版使用 UTF-8 JSON 字符串和应用层校验，不注册跨语言 Avro/JSON Schema。事件结构：

```json
{
  "schema_version": 1,
  "event_id": "deterministic-event-id",
  "thread_id": "EX-20260811-090834-293DBE",
  "idempotency_key": "EX-20260811-090834-293DBE:1:delivery:1",
  "proposal_version": 1,
  "wave_picking_no": "WP...",
  "inbound_plan_id": "wf...",
  "shipment_id": "sh...",
  "stage": "delivery_date",
  "status": "succeeded",
  "attempt": 1,
  "detail_code": null,
  "detail_summary": null,
  "occurred_at": "2026-08-11T18:20:00+08:00"
}
```

约束：

- `event_id` 由 `idempotency_key + stage + shipment_id + attempt + status` 确定性生成；
- `shipment_id` 对整体步骤可为空，对 shipment 步骤必填；
- `detail_summary` 只允许脱敏后的业务摘要，长度受限；
- 原始堆栈、HTTP headers、Token、连接串不得进入事件；
- 未知 `schema_version` 进入 DLQ，不写入数据库，也不恢复 Graph。

## 7. 阶段与状态模型

阶段枚举：

| 顺序 | stage | 粒度 | 业务含义 |
|---:|---|---|---|
| 10 | `packing_upload` | 整体 | 装箱提交任务 |
| 20 | `shipment_matching` | shipment | 新 STA shipment 与本地箱子匹配 |
| 30 | `transport_list` | shipment | 生成并取得运输方式列表 |
| 40 | `delivery_date` | shipment | 生成并取得配送日期列表 |
| 50 | `delivery_confirmation` | shipment | 确认配送服务 |
| 60 | `packing_weight_update` | shipment | 提交 shipment 箱规更新任务 |
| 70 | `packing_weight_completed` | shipment | 对应箱子全部更新完成 |

状态枚举：`started`、`succeeded`、`failed`。

同一 `stage + shipment_id + attempt` 的状态只能前进，不能由 `succeeded` 回退到 `started`。更高 attempt 可以重新开始，但卡片同时展示重试次数。

## 8. 持久化模型

新增 MySQL 表 `langgraph_sta_recovery_progress_event`：

| 字段 | 类型 | 规则 |
|---|---|---|
| `event_id` | `VARCHAR(191)` | 主键，事件幂等 |
| `thread_id` | `VARCHAR(64)` | 非空，索引 |
| `idempotency_key` | `VARCHAR(191)` | 非空，索引 |
| `proposal_version` | `INT` | 非空 |
| `wave_picking_no` | `VARCHAR(64)` | 非空 |
| `inbound_plan_id` | `VARCHAR(64)` | 非空 |
| `shipment_id` | `VARCHAR(64)` | 可空，组合索引 |
| `stage` | `VARCHAR(48)` | 非空 |
| `status` | `VARCHAR(24)` | 非空 |
| `attempt` | `INT` | 非空 |
| `detail_code` | `VARCHAR(64)` | 可空 |
| `detail_summary` | `VARCHAR(500)` | 可空 |
| `occurred_at` | `DATETIME(3)` | 非空 |
| `received_at` | `TIMESTAMP(3)` | 默认当前时间 |

只保存追加事件，不覆盖历史。当前进度由 MySQL 8 窗口函数按 `stage + shipment_id` 选择最新 attempt 和最高状态计算。索引必须支持按 `thread_id + proposal_version + occurred_at` 查询。

Java 侧新增 `sta_recovery_progress_outbox`，保存待发布 JSON、确定性 `event_id`、发送状态、尝试次数和下次重试时间。Listener 只负责追加 Outbox；独立 Relay 发布成功后标记完成。Outbox 主键同样使用 `event_id`，重消费不会产生重复待发事件。

## 9. Java 埋点边界

埋点只放在真实外部调用的边界：

- 调用前追加 `started` Outbox；
- 明确成功响应后追加 `succeeded` Outbox；
- 确认不再由当前尝试重试时追加 `failed` Outbox；
- 即将 negative acknowledge 的临时异常不写终态 `failed`，避免卡片过早显示失败；
- Progress Topic 发布失败只重试 Outbox，不重新执行已经成功的外部业务调用；
- 同一消息重消费时，确定性 `event_id` 保证 Outbox 追加幂等。

需要覆盖：

- `UploadStaDeliveryPulsarListener`：运输列表、配送日期；
- `ConfirmStaDeliveryPulsarListener`：配送确认、箱规更新任务投递；
- `UpdateShipmentPackingPulsarListenerV2` 及任务结果处理器：箱规完成或失败。

Java 通过独立 `StaRecoveryProgressRecorder` 统一生成事件 ID、脱敏错误摘要并写 Outbox，Listener 不自行拼 JSON。`StaRecoveryProgressOutboxRelay` 负责复制 correlation properties、发布 Topic 和有界退避重试。

## 10. LangGraph 自动恢复语义

Python Progress Consumer 完成事件落库后检查当前 checkpoint：

- thread 不存在：保留事件并记录孤儿事件指标，不创建替代 thread；
- thread 已完成或取消：只保留事件，不恢复；
- 当前为 `upload_wait` 且收到装箱成功里程碑：使用同一 `thread_id` 恢复 `{"action":"check"}`；
- 当前为 `delivery_wait` 且收到任一 `packing_weight_completed`：仅当数据库确认所有预期箱子均为 1 时恢复；
- 当前不是允许的 wait interrupt：不恢复，避免把事件注入审批或人工中断节点。

Runtime 继续使用现有 per-thread lock，保证飞书人工检查与后台事件同时到达时只串行恢复一次。恢复前再次读取 checkpoint，避免基于过期状态执行。

## 11. LangGraph State 与查询摘要

State 只增加有限字段：

- `progress_event_count`；
- `last_progress_event_at`；
- `progress_summary_version`。

完整 shipment 进度不写入 State。`GET /cases/{thread_id}` 和“检查进度”调用 ProgressStore 实时聚合并合并到安全摘要：

```json
{
  "shipment_progress": [
    {
      "shipment_id": "sh...",
      "current_stage": "delivery_date",
      "status": "started",
      "completed_boxes": 0,
      "expected_boxes": 2,
      "attempt": 1,
      "detail_summary": null
    }
  ]
}
```

shipment 按原新 STA 返回顺序或稳定 ID 排序，飞书最多展示首批 20 个，超出时展示汇总并提供安全查询入口。

## 12. 飞书行为

“检查进度”统一为幂等操作：

- wait 状态：读取最新事件与业务表，必要时恢复 Graph，再返回卡片；
- `completed`：返回完成卡片且无按钮；
- `cancelled`：返回取消卡片且无按钮；
- `manual_intervention`：返回人工处理卡片及原有操作；
- 不存在的 thread：返回 404；
- 不匹配的审批动作仍返回 409，不能用幂等查询放宽审批绑定。

首版卡片按 shipment 展示：

```text
整体进度：配送处理中（3/5 shipment）

sh1e...  ✅ 箱规更新完成（2/2 箱）
sh5d...  ✅ 配送确认完成，等待箱规更新
shba...  🔄 正在生成配送日期（第 1 次）
she1...  🔄 正在生成运输列表（第 1 次）
shfa...  ⏳ 等待处理
```

## 13. 失败、重试与乱序

- Pulsar 至少一次投递通过 `event_id` 主键去重；
- Progress Consumer 只有在事件落库后才 acknowledge；
- Python DB 暂时不可用时 negative acknowledge Progress 消息；
- 同一实体的乱序事件全部保留，聚合时使用 attempt、阶段顺序和状态顺序防止倒退；
- Java 业务失败、Outbox 积压和 Progress 发布失败分别监控；
- Outbox Relay 使用有界退避并将超过阈值的记录标记为人工关注；Progress Topic 同时配置 retry 与 DLQ；
- DLQ 事件必须保留 correlation IDs 和安全错误码，便于人工补偿；
- 自动恢复失败不回滚已持久化事件，由恢复调度器再次扫描待处理里程碑。

## 14. 安全与权限

- Progress 事件不携带数据库凭据、领星 Token、Pulsar Token 或飞书密钥；
- 飞书只展示白名单字段；
- shipment ID 属于业务标识，可在部门可见范围内展示；
- 进度查询继续绑定原案件与操作者，审批权限规则保持不变；
- Progress Event 表只授予 Python 追加/查询权限，Java 不直接写该表；
- Java 只写自身 Outbox 并具有 Progress Topic 发布权限，Python 只具有该 Topic 消费权限。

## 15. 测试与验收

### Python

- JSON 事件版本、枚举、字段长度和脱敏校验；
- event ID 重复投递只产生一行；
- 乱序与重试事件聚合不倒退；
- terminal thread 不被重新恢复；
- 不存在的 thread 不创建 phantom checkpoint；
- upload/delivery 里程碑只恢复对应 wait interrupt；
- 人工点击与后台事件并发时只产生一次有效恢复；
- completed 状态点击“检查进度”返回 200 和无按钮；
- shipment 安全摘要与卡片字段完整。

### Java

- 没有 correlation properties 时不发布恢复进度；
- properties 在三段下游消息中完整传播；
- 每个外部调用发布 started/succeeded 或最终 failed；
- transient retry 不提前发布 failed；
- Progress broker 发布失败时业务消息不被重新执行，Outbox 保持待发送并独立重试；
- 重消费同一业务消息不会生成重复 Outbox 记录；
- detail summary 不包含 headers、Token 或原始堆栈。

### 真实验收

- 一个含 5 个 shipment、10 个箱子的恢复案件；
- 飞书能够区分每个 shipment 的运输列表、配送日期、配送确认和箱规状态；
- 箱规全部完成时 LangGraph 自动从 `delivery_wait` 到 `completed`；
- 完成后再次点击旧“检查进度”不返回 409；
- Progress Topic 重投不会造成重复事件或重复业务动作。

## 16. 分阶段交付

1. 先实现进度事件合同、表和 Python 聚合查询；
2. 修复“检查进度”终态幂等行为；
3. Java 传播 correlation，写 Progress Outbox 并由 Relay 发布运输/配送事件；
4. Python Progress Consumer 和里程碑自动恢复；
5. Java 补齐箱规完成事件；
6. 飞书 shipment 明细卡片；
7. 真实测试完成后再启用生产 Topic 权限。
