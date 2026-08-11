# 飞书真实 STA 恢复与受控进度检查设计

日期：2026-08-11  
状态：代码已实现，真实环境验收待执行

## 1. 目标

在现有飞书 STA 异常恢复对话中，安全地执行一次真实 MySQL 修复事务，并通过现有 Pulsar Topic 触发现有 Java 后续流程。上传和配送等待阶段由飞书卡片上的“检查进度”按钮恢复，所有阶段结果继续更新到飞书卡片。

本轮选择“受控卡片推进”，不实现后台调度器。

## 2. 数据存储边界

- 业务 MySQL：保存 STA 业务数据和 `langgraph_sta_recovery_execution` 幂等执行记录。幂等表必须与当前 `MYSQL_URL` 指向的业务表位于同一数据库，使业务更新与执行记录处于同一事务。
- SQLite checkpoint：保存 LangGraph State、interrupt 和 `thread_id` 恢复信息。
- SQLite conversation store：保存飞书会话到当前 `thread_id` 的映射和事件幂等响应。
- SQLite 不参与业务数据事务，也不作为真实执行记录的替代品。

## 3. 写入授权

真实批准必须同时满足：

1. `ALLOW_DATABASE_WRITES=true`；
2. 当前 `thread_id` 位于本地未提交的 `LIVE_WRITE_ALLOWED_THREAD_IDS` 逗号分隔允许列表；
3. 飞书按钮提交的方案版本和快照哈希与当前 checkpoint 一致；
4. 操作者身份来自飞书回调，而不是卡片内可伪造字段；
5. Graph 仍停在 `approval` interrupt。

任一条件不满足时，不恢复 Graph、不写 MySQL、不发布 Pulsar，并在飞书卡片显示拒绝原因。

允许列表只用于当前真实验证案件。正式开放给部门前仍需接入审批人白名单或组织权限。

## 4. MySQL 事务

部署前通过 `sta-recovery db-init --confirm-schema-write` 执行项目内完整迁移文件 `sql/001_recovery_execution.sql`；不在命令行重新拼接表结构。

批准后的执行顺序：

1. 按 `exception_id + proposal_version` 查询幂等记录；命中则返回原结果。
2. 锁定波次、商品、拣货明细和箱子计划行。
3. 重新加载真实快照并与批准时哈希比较。
4. 在一个事务内更新波次映射、商品 STA 字段和箱子上传基线。
5. 每类 SQL 校验实际影响行数。
6. 在同一事务写入幂等执行记录。
7. 提交后使用新连接复验结果。

任何快照变化、影响行数不一致或 SQL 异常都必须回滚，不发布 Pulsar，并进入人工处理。

## 5. Pulsar 与 LangGraph 恢复

真实事务复验成功后：

1. 发布 `sta_upload_packing`，消息值为原波次号，并携带执行尝试的幂等键。
2. Graph 进入 `upload_wait` interrupt，飞书卡片显示“等待装箱上传”，提供“检查进度”。
3. 点击“检查进度”只能在 `upload_wait` 或 `delivery_wait` interrupt 生效，并恢复 `Command(resume={"action": "check"})`。
4. 上传检查确认新 STA shipment 匹配完成后，发布 `upload_sta_delivery`。
5. Graph 进入 `delivery_wait`，卡片继续提供“检查进度”。
6. 配送检查成功后进入 `completed`；失败超过有限重试次数后进入人工处理。

本轮不自动轮询。每次外部检查均由业务人员点击卡片触发，避免测试期间后台任务持续影响生产系统。

## 6. 飞书卡片行为

卡片动作增加 `check`，但只允许以下状态转换：

- `upload_wait + check`：检查上传任务和新 shipment 匹配；
- `delivery_wait + check`：检查配送及箱子上传结果。

其他阶段提交 `check` 返回冲突，不恢复 Graph。Java 仅将经过白名单校验的动作转发给 Python，并使用原卡片 `open_message_id` 更新结果。

卡片至少展示：

- 案件编号、旧 STA、新 STA；
- 当前阶段和本次检查结果；
- 迁移、删除和重置数量；
- Pulsar 已发布或等待状态；
- 完成、失败或需要人工处理的原因。

卡片和 HTTP 响应不得包含数据库连接、认证令牌或完整内部 State。

## 7. 错误和恢复

- MySQL 事务失败：回滚并进入人工处理，不发布上传消息。
- 上传消息发布失败：保留已提交修复事实并进入人工处理，卡片显示幂等键且停止后续动作；本轮通过审计后的一次性恢复步骤补发，不能重复执行修复事务。自动 Outbox 与后台补偿不在本轮范围。
- checkpoint 恢复失败或动作与 interrupt 不匹配：返回冲突，不创建替代 thread。
- 重复飞书事件：返回已保存响应，不重复恢复 Graph。
- 重复批准：依靠 checkpoint 状态、方案绑定和 MySQL 幂等记录防止重复写入。

## 8. 验证与发布顺序

1. 为 Python `check` 动作和等待卡片编写失败测试。
2. 为 Java `check` 动作白名单和 V2 卡片回调编写失败测试。
3. 实现最小变更并运行 Python、Java 全量测试。
4. 创建 MySQL 幂等表并只读确认。
5. 在未提交 `.env` 中只允许目标 `thread_id` 真实写入。
6. 重启 Python 服务和 Java 飞书服务。
7. 重新显示审批卡片，由操作者批准。
8. 核对 MySQL 事务结果、Pulsar message id 和 checkpoint。
9. 通过卡片逐步检查上传和配送，直至完成或人工中断。
10. 验证结束后移除目标 `thread_id` 并恢复全局写入安全门。

## 9. 不在本轮范围

- 自动 scheduler；
- Outbox 或 Pulsar 消费端幂等改造；
- 部门权限、审批人白名单和多级审批；
- 部分数量减少、SKU 替换或现场重新作业；
- 自动创建新 STA。

## 10. 成功标准

- 只有允许的案件能够真实批准；
- 事务结果与审批方案、影响行数和提交后复验一致；
- 上传与配送消息按既有 Topic 和 schema 发布；
- 飞书卡片可以受控推进两个等待阶段并展示最终结果；
- 重复操作不会重复修改业务数据；
- 验证结束后能重新关闭真实写入入口。

## 11. 备选方案

- 后台调度器：正式生产体验更好，但本轮需要额外处理任务抢占、重复调度和告警。
- 命令行人工推进：实现最少，但后续结果无法自然回到业务人员的飞书卡片。

本轮采用卡片受控推进，在验证业务闭环后再升级后台调度器。
