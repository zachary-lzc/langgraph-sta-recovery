# STA 装箱成功后的自动续跑设计

日期：2026-08-11  
状态：已确认，待实现

## 1. 背景

真实案件 `EX-20260811-090834-293DBE` 已完成数据库修复：42 条商品迁移到新 STA，10 个箱子的 `update_weight_flag` 重置为 0。LangGraph 随后发布 `sta_upload_packing`，现有 Java 消费者调用领星上传装箱。

领星返回“当前任务已经提交装箱，请勿重复提交”。现场数据进一步证明装箱实际已经完成：

- `sta_wave.error_msg` 为 `success`；
- 新 STA 已返回 5 个 shipment；
- 10 个有效箱子的 `fba_shipment_id` 全部属于这 5 个新 shipment；
- 业务修复幂等记录已经写入，数据库事务状态为 `applied`。

当前 Python 适配器把任意非空 `error_msg` 判为失败，因此把 `success` 误判成上传失败。Graph 进入上传重发路径，重复发布 `sta_upload_packing`，未进入既有的 shipment 匹配和配送触发节点。

## 2. 目标

让 LangGraph 正确识别 Java 落库的上传状态，并在装箱已经成功时自动继续：

```text
装箱状态 success
→ 查询新 STA shipment 集合
→ 校验箱子 shipment 映射
→ 发布 upload_sta_delivery
→ 现有 Java 流程生成运输列表和配送日期
→ confirm_sta_delivery_service
```

人工只需要在 `upload_wait` 卡片点击一次“检查进度”。状态满足条件后，Graph 自动推进到 `delivery_wait`，不再要求人工批准第二次，也不再重复提交装箱。

## 3. 状态解释规则

`SqlAlchemyStaRepository.load_upload_progress()` 按以下确定性规则解释 `sta_wave.task_id` 与 `sta_wave.error_msg`：

| 数据状态 | LangGraph 状态 | 后续行为 |
|---|---|---|
| `error_msg` 去空白并转小写后为 `success`、`succeeded` 或 `completed` | `SUCCEEDED` | 查询新 STA shipment 并校验箱子映射 |
| `error_msg` 为空 | `PENDING` | 保持 `upload_wait` |
| `error_msg` 为其他非空内容 | `FAILED` | 进入现有有界重试或人工处理 |

本次只修正明确的成功值，不把“当前任务已经提交装箱”文本直接视为成功。成功事实必须来自数据库状态和后续 shipment/箱子校验，避免仅凭接口提示跳过业务验证。

## 4. LangGraph 自动续跑

现有 Graph 路由保持不变：

1. `check_upload_recovery` 读取上传状态；
2. `evaluate_upload_recovery` 对 `SUCCEEDED` 路由到 `check_new_fba_matching`；
3. 领星返回新 STA 的 shipment 集合；
4. Repository 验证所有有效箱子均具备完整 FBA 映射，且 `fba_shipment_id` 属于本次新 STA；
5. 匹配完成后路由到 `trigger_delivery_recovery`；
6. 发布 `upload_sta_delivery`，进入 `delivery_wait`；
7. Java 现有消费者继续执行运输列表、配送日期及配送确认流程。

Java 的“重复提交装箱”分支不负责直接发布配送消息。这样可以避免绕过新 STA shipment 归属校验，也避免 Python 与 Java 同时成为流程编排者。

## 5. 安全与幂等

- 不重新执行数据库修复事务；幂等键仍为 `EX-20260811-090834-293DBE:1:repair`。
- 不再次发布 `sta_upload_packing`，除非上传状态明确为失败且现有有界重试规则允许。
- 配送消息继续携带既有 `idempotency_key`，发布失败进入人工中断。
- shipment 匹配必须使用新 STA 实时返回的 shipment 集合，不能只检查箱子字段非空。
- 箱子映射未完成时保持等待，不提前调用配送接口。

## 6. 测试与验收

先写失败测试，再修改生产代码：

1. `error_msg="success"` 返回 `ProgressStatus.SUCCEEDED`；
2. 成功值忽略首尾空白和大小写；
3. 空值仍返回 `PENDING`；
4. 普通错误文本仍返回 `FAILED`；
5. Graph 集成测试证明上传成功且 shipment/箱子匹配后发布一次配送消息并进入 `delivery_wait`；
6. 全量 Python 测试与静态检查通过；
7. 真实案件点击“检查进度”后，不再发布装箱消息，生成配送消息 ID；
8. Java 完成运输列表与配送日期处理后，Graph 最终验证 10 个箱子的 `update_weight_flag=1`。

## 7. 非目标

- 不修改领星接口的“重复提交”响应；
- 不由 Java 重建或猜测历史 task ID；
- 不绕过 LangGraph 直接手工发布配送 Topic；
- 不在本次调整中重构现有 Java Pulsar 消费链。
