# 实时 Node 进度与 SQL 审批视图设计

## 目标

让 STA 异常演练控制台在 LangGraph 执行期间持续输出 Node 进度，并在人工审批前展示与确定性修复计划完全一致的 SQL 预览。审批人能够同时核对业务逻辑、影响记录、参数化 SQL、参数值和完整展开 SQL。

本功能只增强可观察性和人工审批信息，不改变数据库事务、领星查询、Pulsar 发布或审批安全边界。

## 范围

本期实现以下能力：

- Graph 每完成一个 Node，控制台立即输出一条精简进度信息。
- 审批前展示修复类型、数据快照、预计影响记录和确定性 SQL 预览。
- 同时展示参数化 SQL、参数表和完整展开 SQL。
- SQL 预览与现有 MySQL Repository 的事务顺序保持一致。
- `remove_skus` 和 `full_sta_migration` 使用各自正确的 SQL 集合。
- 模拟 SQL 只用于显示、持久化和测试，不传入数据库驱动。

本期不实现：

- 允许 AI 生成或修改 SQL。
- 从控制台复制 SQL 后自动执行。
- 替换现有 Repository 的 SQLAlchemy 事务实现。
- 在 SQL 预览中加入尚未实现的 SKU 部分减量或 SKU 替换逻辑。
- 打印完整 State、密钥、鉴权 Header 或数据库连接信息。

## 方案选择

采用独立的确定性 `SqlPreviewBuilder`，而不是在 Console 中硬编码 SQL，也不让 Repository 进入 dry-run。

原因如下：

- Builder 只依赖已经验证过的 `RemovalRepairPlan`，输入边界清晰。
- Approval Node、Console 和测试可以复用同一个结果，不会产生多套 SQL 文案。
- SQL 不经过 LLM，避免模型增加、删除或修改语句。
- Preview 与真实 Repository 仍然物理隔离，不会因为展示功能触发真实连接或写入。

## 组件设计

### SQL 审批模型

新增不可变的 `SqlPreview` 值对象，至少包含：

- `mode`：固定为 `simulation_preview`。
- `proposal_version`：SQL 对应的方案版本。
- `snapshot_hash`：SQL 对应的数据快照。
- `affected_ids`：按商品、明细、删除箱子和重置箱子分类的 ID。
- `logic_summary`：按执行顺序生成的业务操作摘要。
- `parameterized_sql`：使用命名参数的 SQL 文本。
- `parameters`：命名参数到标量或 ID 列表的映射。
- `expanded_sql`：将参数安全渲染后的完整 SQL 文本。
- `warnings`：固定包含「只读审批预览、未执行」等安全提示。

SQL Preview 是审批快照的一部分。它必须和 `proposal_version`、`snapshot_hash`、`repair_plan` 同时生成并同时失效。

### `SqlPreviewBuilder`

Builder 只接受 `RemovalRepairPlan`，不接受自然语言输入，也不调用 LLM。

职责：

1. 验证计划中的新旧 STA、波次 ID、商品 ID、明细 ID 和箱子 ID。
2. 根据修复类型选择语句。
3. 生成参数化 SQL 和参数表。
4. 使用统一的 MySQL 字符串转义器生成完整展开 SQL。
5. 生成可供 Console 展示的逻辑摘要。

禁止 Builder 推断缺失数据。计划字段不足时应让审批流程进入人工处理，不生成不完整 SQL。

### 实时进度事件

`SimulationRunner` 使用 LangGraph 的流式执行接口消费 Node 更新，并通过可注入的回调发布 `GraphProgressEvent`。

事件至少包含：

- `node_name`：刚完成的 Node。
- `stage`：当前业务阶段。
- `message`：面向操作人员的中文摘要。
- `details`：只包含记录数量、状态、方案版本、错误等安全字段。

Console 注册回调并立即打印事件。Runner 的返回值和现有 checkpoint 行为保持不变。

不得打印整个 State，因为 State 未来可能包含大量数据或敏感配置。

## 数据流

1. 操作人员确认智谱整理出的结构化输入。
2. Runner 创建模拟案件，启动 Graph 流。
3. 每个 Node 更新到达时，Runner 转换为安全的 `GraphProgressEvent`。
4. Console 立即打印 Node 名称、阶段和结果摘要。
5. `build_removal_plan` 生成确定性计划。
6. 新的 SQL Preview Node 根据计划生成 SQL 审批视图。
7. 确定性校验同时校验计划与 SQL Preview 的版本、哈希和影响 ID。
8. `request_approval` 的 interrupt 同时携带计划、解释和 SQL Preview。
9. Console 先展示业务影响，再展示参数化 SQL、参数表和完整展开 SQL。
10. 人工输入 `approve`、`revise` 或 `reject`。
11. 审批后仍由现有 Repository 或模拟 Repository 执行确定性事务，不执行 Preview 文本。

## SQL 顺序

SQL Preview 使用以下顺序：

1. `START TRANSACTION`。
2. 按旧 `inbound_plan_id` 锁定 `sta_wave`。
3. 按计划 ID 锁定商品、拣货明细和箱子。
4. 更新 `sta_wave.inbound_plan_id`。
5. 将保留商品迁移到新 STA，更新名称、`inbound_plan_id` 和 `packing_group_id`。
6. 删除目标拣货明细。
7. 删除目标商品。
8. 删除因移除商品而产生的空箱。
9. 将保留箱子的 `update_weight_flag` 重置为 `0`。
10. 查询关键表，验证迁移、删除和箱子重置结果。
11. `COMMIT`。

空 ID 集合不生成对应的 `DELETE` 或 `UPDATE ... IN (...)` 语句，避免非法 SQL 和错误暗示。

### `remove_skus`

- 生成目标明细、目标商品和空箱的删除语句。
- 迁移剩余商品。
- 只重置保留箱子。

### `full_sta_migration`

- 不生成任何 `DELETE`。
- 迁移全部商品。
- 重置全部箱子。
- 逻辑摘要必须明确说明「不删除商品、拣货明细和箱子」。

## 参数化 SQL 与完整 SQL

参数化 SQL 使用命名参数，例如：

```sql
UPDATE sta_wave
SET inbound_plan_id = :new_inbound_plan_id
WHERE id = :wave_id
  AND inbound_plan_id = :old_inbound_plan_id;
```

参数表单独展示：

```text
new_inbound_plan_id = "new-id"
wave_id = 10
old_inbound_plan_id = "old-id"
```

完整展开 SQL 将同一参数渲染为 MySQL 字面量。字符串必须转义单引号和反斜杠；ID 列表只能来自 Pydantic 校验后的整数元组。

完整 SQL 顶部固定加入：

```sql
-- [SIMULATION ONLY]
-- 该 SQL 由确定性规则根据模拟 RepairPlan 生成，当前程序不会执行此文本。
```

## 控制台输出

实时进度采用单行摘要，示例：

```text
[NODE] normalize_request              输入已标准化
[NODE] resolve_sta_context            已解析旧 STA 与新 STA
[NODE] collect_repair_evidence        商品 2，目标商品 1，箱子 2
[NODE] check_business_eligibility     业务资格校验通过
[NODE] build_removal_plan             方案 v1 已生成
[NODE] build_sql_preview              SQL 审批视图已生成，预计 8 条语句
[INTERRUPT] request_approval           等待人工审批
```

审批区域按以下顺序展示：

1. 案件与快照信息。
2. 业务逻辑摘要。
3. 删除、迁移和重置 ID。
4. 参数化 SQL。
5. 参数 JSON。
6. 完整展开 SQL。
7. 审批提示。

## 错误处理

- SQL Preview 生成失败时，不允许进入审批，转入人工处理。
- 流式输出回调失败时，不影响 Graph 状态和 checkpoint；Runner 继续执行，但记录输出错误。
- SQL Preview 与 RepairPlan 的版本、快照哈希或影响 ID 不一致时，计划校验失败。
- 审批后快照变化时，原计划和原 SQL Preview 一起失效并重新生成。
- 所有异常信息不得包含 `.env`、连接串、Token 或鉴权 Header。

## 测试策略

### SQL Preview 单元测试

- `remove_skus` 包含正确的 3 类删除语句、迁移语句和箱子重置语句。
- `full_sta_migration` 不包含任何 `DELETE`，全部商品与箱子 ID 正确。
- 单引号、反斜杠和中文 STA 名称能够安全渲染。
- 空 ID 集合不会生成 `IN ()`。
- 参数化 SQL 和完整 SQL 使用同一组参数。

### Graph 测试

- Approval interrupt 包含 `sql_preview`。
- Preview 的 `proposal_version`、`snapshot_hash` 和所有影响 ID 与计划一致。
- 快照变化后 Preview 随新方案重新生成。
- Preview 失败时进入人工处理，审批和事务均不会发生。

### Runner 与 Console 测试

- Node 进度按真实执行顺序到达回调。
- Console 在审批提示前输出 Node 进度。
- Console 同时输出逻辑摘要、参数化 SQL、参数和完整 SQL。
- 审批前模拟事务次数仍为 `0`。
- 全流程测试仍不会构造生产 MySQL、领星或 Pulsar 适配器。

## 验收标准

- 操作人员能够从控制台看到 Graph 当前执行到哪个 Node。
- 审批前可以逐行核对业务影响和最终模拟 SQL。
- 完整 SQL 与 RepairPlan 的 ID、STA 名称、`inbound_plan_id` 和 `packing_group_id` 完全一致。
- `full_sta_migration` 的审批 SQL 中不存在 `DELETE`。
- SQL Preview 永不被数据库执行。
- 原有测试与新增测试全部通过，静态检查无错误。
