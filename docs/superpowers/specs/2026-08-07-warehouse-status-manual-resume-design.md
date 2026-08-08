# 仓库状态人工确认与整体迁移恢复设计

## 背景

`full_sta_migration` 用于旧 STA 创建失败、人工已重新创建新 STA，并且希望复用既有拣货和装箱结果的场景。系统只迁移新 STA 映射，不删除商品、拣货明细或箱子；随后把箱子的 `update_weight_flag` 重置为 `0`，重新触发上传和配送流程。

当前 Graph 在 `warehouse_operation_status=unknown` 时会正确进入 `manual_intervention`，但模拟控制台只打印“案件已停止并等待人工处理”，不能让操作人员当场确认状态并恢复同一个 `thread_id`。因此用户无法从控制台完成官方 LangGraph 推荐的 `interrupt → 人工输入 → Command(resume=...)` 闭环。

## 目标

- `unknown` 不自动视为 `completed`，继续保留人工安全门。
- 控制台遇到仓库状态未确认时，允许操作人员选择 `completed`、`not_started` 或 `cancel`。
- 选择 `completed` 后恢复同一个 LangGraph 线程，更新 State，并继续整体迁移和 SQL 审批。
- 整体迁移保留所有商品、拣货明细和箱子，仅更新 STA 映射并重置箱子上传状态。
- 所有人工决定进入审计日志。

## 非目标

- 不允许 `unknown` 自动放行。
- 不改变 `remove_skus` 对仓库状态的安全要求。
- 不改变真实 MySQL、领星或 Pulsar 的启用策略。
- 不在本次修改中新增通用的任意字段人工修正表单。

## 业务规则

仓库状态的处理规则保持确定性：

| 状态 | 处理结果 |
| --- | --- |
| `completed` | 允许进入 STA 异常修复流程 |
| `not_started` | 取消异常修复，交给标准创建或重建流程 |
| `unknown` | `interrupt` 暂停，等待人工确认 |

对 `full_sta_migration`，操作人员确认 `completed` 后：

1. 查询旧 STA 本地上下文和新 STA 领星上下文。
2. 收集旧 STA 的全部商品、拣货明细和箱子快照。
3. 生成不包含任何删除 ID 的整体迁移方案。
4. 在 SQL 审批视图中展示：
   - 更新 `sta_wave.inbound_plan_id`；
   - 更新全部商品的 `inbound_plan_name`、`inbound_plan_id` 和 `packing_group_id`；
   - 将全部保留箱子的 `update_weight_flag` 重置为 `0`。
5. 人工批准后执行事务并重新触发上传、shipment 匹配和配送流程。

## LangGraph 状态流转

初次运行：

```text
normalize_request
→ validate_request
→ request_manual_intervention (interrupt)
```

人工选择 `completed`：

```text
Command(resume={
  "action": "retry_after_correction",
  "warehouse_operation_status": "completed",
  "operator": "warehouse-reviewer"
})
→ request_manual_intervention 恢复
→ validate_request
→ resolve_sta_context
→ collect_repair_evidence
→ check_business_eligibility
→ build_removal_plan
→ build_sql_preview
→ request_approval (interrupt)
```

人工选择 `not_started`：

```text
Command(resume={
  "action": "retry_after_correction",
  "warehouse_operation_status": "not_started",
  "operator": "warehouse-reviewer"
})
→ validate_request
→ cancel_recovery
```

人工选择 `cancel`：

```text
Command(resume={
  "action": "terminate",
  "operator": "warehouse-reviewer"
})
→ cancel_recovery
```

State 中不保留伪造值。只有操作人员确认 `completed` 后，`warehouse_operation_status` 才从 `unknown` 更新为 `completed`。

## 组件修改

### Manual interrupt 载荷

仓库状态未确认时，interrupt 载荷增加稳定的原因码，例如：

```python
"reason_code": "warehouse_operation_status_confirmation_required"
```

控制台依据原因码启用专用确认交互。其他类型的 `manual_intervention` 仍保持停止并提示人工排查，避免把数据库、接口或快照异常错误地当成仓库状态问题。

### SimulationRunner

新增显式的人工恢复入口，职责仅为：

- 接收 `thread_id`、人工动作和可选仓库状态；
- 验证模拟案件、checkpoint、当前 interrupt 类型和人工介入原因码；
- 构造 `Command(resume=...)`；
- 复用现有流式执行和进度回调；
- 返回新的 `SimulationRunResult`。

Runner 不自行判断业务资格，业务规则仍由 Graph Node 决定。

### SimulationConsole

审批循环扩展为 interrupt 循环：

- `approval`：保持现有 `approve/revise/reject`。
- 仓库状态确认：提示 `[completed/not_started/cancel]`。
- 其他 `manual_intervention`：显示问题并停止自动处理。

操作人员输入无效值时只重新提示，不创建新案件、不更换 `thread_id`。

### 审计

人工恢复事件记录：

- 原状态；
- 确认后的状态；
- 人工动作；
- 操作人员；
- 当前 `thread_id` 已由 checkpoint 上下文关联。

不在日志中记录数据库凭据或接口令牌。

## 错误处理

- checkpoint 中不存在目标线程：返回案件恢复失败，不创建替代线程。
- 当前不是仓库状态确认 interrupt：拒绝仓库状态恢复并保留原 interrupt。
- 人工恢复未提供当前操作人：拒绝恢复，避免错误审计归属。
- 人工状态不是枚举值：拒绝恢复，保留当前 interrupt。
- 恢复后新旧 STA 查询失败：进入已有的通用人工处理流程。
- 状态确认后仍不满足资格：由已有资格校验节点拦截。
- 进度输出回调失败：沿用现有隔离机制，不中断 Graph。

## 测试策略

按 TDD 增加以下回归测试：

1. Graph：`full_sta_migration + unknown` 首次运行进入带原因码的人工确认 interrupt。
2. Runner：用 `completed` 恢复同一 `thread_id` 后到达 SQL approval，State 为 `completed`。
3. Runner：用 `not_started` 恢复后进入 `cancelled`，不生成修复事务。
4. Console：输入 `completed` 后继续实时打印 Node，并展示整体迁移 SQL 审批区。
5. Console：输入 `cancel` 后正常取消案件。
6. Console：非仓库状态类的人工异常不出现仓库确认提示。
7. 回归：`remove_skus + unknown` 仍必须人工确认，不能自动执行。
8. 回归：整体迁移方案无 `DELETE`，商品、拣货明细和箱子均保留，箱子 `update_weight_flag` 在事务阶段重置为 `0`。

## 成功标准

操作人员在控制台输入整体迁移案件且仓库状态为 `unknown` 时，可以在同一次交互中确认 `completed`，随后看到完整 Node 流、无删除的 SQL 审批视图以及审批操作；系统不会要求重新启动命令或重新输入案件，也不会在人工确认之前执行任何写操作。
