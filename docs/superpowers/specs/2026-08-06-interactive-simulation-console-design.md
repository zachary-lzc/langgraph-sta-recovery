# STA 异常恢复交互式模拟控制台设计

## 1. 目标

为现有 STA Recovery LangGraph 增加一个长驻的本地交互式演练入口。操作者只启动一次控制台，随后可以连续输入异常问题、确认智谱整理出的结构化信息、审批修复方案，并观察工作流自动模拟数据库修复、上传、shipment 匹配和配送恢复。

演练必须满足两个核心要求：

1. 使用线上同一份 `build_graph()`、Node、Edge、State、interrupt 和 checkpointer。
2. 从代码结构上隔离生产 MySQL、领星和 Pulsar，不能依靠一个容易误开的布尔开关保证安全。

## 2. 当前版本范围

### 2.1 包含

- 长驻的 `sta-recovery demo console` 交互进程。
- 自然语言异常输入。
- 使用真实智谱模型将输入整理成候选结构化案件。
- 人工确认结构化案件，缺少关键字段时继续询问。
- 根据确认后的案件生成本地合成业务数据。
- 使用现有 Graph 自动运行至 `approval` interrupt。
- 在同一个控制台接收 `approve`、`revise` 或 `reject`。
- 批准后模拟修复事务、Pulsar 发布、Java 消费结果、领星 shipment 和重量更新。
- 自动扮演调度器，恢复 `upload_wait` 和 `delivery_wait`，直到终态或人工介入。
- 保存每个案件的 checkpoint、模拟业务世界、执行日志和数据差异。
- 支持 `/list`、`/inspect <thread_id>`、`/help` 和 `/exit`。
- 提供成功、空箱、快照变化、上传重试、旧 shipment 误匹配和配送失败等场景配置能力。

### 2.2 不包含

- 连接真实 MySQL、领星、Pulsar 或 Java Consumer。
- 自动执行生产 SQL。
- 自动创建真实 STA。
- 让智谱决定修复数据、审批结果、Graph 路由或外部写操作。
- Web 页面、HTTP 服务或多人并发控制台。
- 当前业务范围外的 SKU 部分减量和 SKU 替换。

## 3. 总体架构

演练和线上共用领域层与工作流层，仅替换最外层适配器和运行器。

```text
交互式控制台
    │
    ├── 智谱输入整理器（真实模型）
    ├── 人工输入确认
    ├── 合成场景生成器
    └── 自动演练运行器
            │
            ▼
       现有 build_graph()
            │
            ├── SimulatedQueryPort
            ├── SimulatedLingxingPort
            ├── SimulatedRepairRepository
            ├── SimulatedEventPublisher
            └── 现有智谱方案解释器
                    │
                    ▼
          SimulationCaseStore + SQLite Checkpointer
```

线上装配仍然是：

```text
现有 build_graph() → MySQL / 领星 / Pulsar / 智谱
```

模拟代码不得复制或派生另一张 Graph，也不得在 Node 中添加 `if simulation` 分支。

## 4. 交互协议

启动命令：

```bash
uv run sta-recovery demo console
```

启动后显示显著的安全标识并等待输入：

```text
STA 异常演练系统 [SIMULATION]
不会连接 MySQL、领星或 Pulsar。

请输入异常问题：
>
```

一次案件的交互顺序：

```text
输入自然语言问题
→ 智谱输出候选结构化案件
→ 规则校验必填字段
→ 展示候选值并等待人工确认
→ 生成合成业务数据和独立 thread_id
→ Graph 自动运行至 approval interrupt
→ 展示证据、方案、智谱解释和预期影响
→ 等待 approve / revise / reject
→ approve 后自动驱动等待阶段
→ 输出终态、Node 时间线、消息记录和数据前后差异
→ 返回主提示符，等待下一个案件
```

控制台命令：

| 命令 | 行为 |
| --- | --- |
| `/help` | 显示可用命令和输入示例 |
| `/list` | 列出本地模拟案件及其阶段 |
| `/inspect <thread_id>` | 显示指定案件的关键 State、模拟数据和事件日志 |
| `/exit` | 安全关闭控制台 |

案件进入 `MANUAL_INTERVENTION` 时，控制台展示原因并回到主提示符，不自动伪造修正结果。

## 5. 自然语言输入整理

智谱输入整理器只产生候选输入，不直接启动 Graph。候选结构至少包含：

- `old_sta_name`
- `new_sta_name`
- `target_skus`
- `reason`
- 可选的场景行为提示，例如“首次上传失败后成功”

本地程序负责：

1. 使用 Pydantic 解析智谱结构化输出。
2. 对 STA 名称、SKU 列表和原因进行确定性校验。
3. 对缺失字段逐项询问，不允许智谱编造关键业务标识。
4. 展示完整候选输入并要求操作者输入 `yes` 后才创建案件。

确认前不创建 checkpoint，不运行 Graph，也不生成任何模拟写入记录。

## 6. 合成业务世界

确认输入后，`ScenarioFactory` 根据案件字段生成一个可变的模拟业务世界。第一版默认生成：

- 一个旧 STA 和一个新 STA。
- 每个目标 SKU 对应一条商品记录和拣货明细。
- 至少一个保留 SKU，用于验证迁移逻辑。
- 目标 SKU 所在箱子和至少一个保留箱子。
- 旧 FBA shipment、box 和 packing 映射。
- 新 STA 包装组及后续可创建的新 shipment 集合。
- 上传、匹配和配送的阶段脚本。

生成的 ID 使用 `SIM-` 前缀，但安全性不依赖名称前缀。操作者可以使用贴近真实业务的 STA 名称和 SKU，因为所有查询仍然只针对本地 `SimulationCaseStore`。

模拟世界是有状态的，而不是为每个 Node 返回互不关联的固定成功值：

- 模拟修复事务实际删除目标商品和明细。
- 目标 SKU 删除后成为空箱的箱子实际从本地数据中删除。
- 保留商品实际迁移到新 STA 和包装组。
- 保留箱子的旧 FBA 映射实际被重置。
- 模拟上传完成后实际创建新 shipment 和箱子映射。
- 模拟配送完成后实际更新本轮重量状态。
- Graph 后续验证 Node 读取修改后的模拟数据。

## 7. 模拟适配器职责

### 7.1 `SimulatedQueryPort`

从 `SimulationCaseStore` 读取旧 STA、修复快照、上传进度、箱子匹配进度和配送进度。它必须使用与生产 Repository 相同的端口协议和领域模型。

### 7.2 `SimulatedLingxingPort`

返回模拟新 STA、包装组、shipment 集合和任务状态。它不发送 HTTP 请求。

### 7.3 `SimulatedRepairRepository`

在本地案件存储上执行与生产事务相同的确定性数据变更，记录幂等键和修改数量，并支持审批后重复调用验证幂等性。

### 7.4 `SimulatedEventPublisher`

把 `sta_upload_packing` 和 `upload_sta_delivery` 写入案件事件账本，不创建 Pulsar 客户端。重复幂等键不得制造重复业务影响。

### 7.5 `SimulationScheduler`

在批准后驱动模拟世界前进，并使用同一 `thread_id` 恢复 Graph：

- 遇到 `upload_wait`：按场景脚本推进上传或 shipment 匹配，再发送 `check`。
- 遇到 `delivery_wait`：按场景脚本推进配送或重量更新，再发送 `check`。
- 遇到 `manual_intervention`、`approval`、`COMPLETED` 或 `CANCELLED`：停止自动恢复。
- 设置最大自动恢复步数，防止错误场景造成无限循环。

该运行器只替代线上“等待时间 + 调度器唤醒”，不改变 Graph 的 Edge 或 Command。

## 8. 本地持久化

演练使用独立目录：

```text
.data/simulation/checkpoints.sqlite
.data/simulation/cases/<thread_id>.json
```

案件 JSON 保存：

- 当前模拟数据库和领星状态。
- 原始输入、确认后的结构化输入和场景配置。
- 发布消息及幂等键。
- 模拟 Java 消费阶段。
- 执行前后数据快照。
- Node/阶段时间线和错误记录。

保存使用临时文件加原子替换，避免进程中断留下半个 JSON。案件使用独立 `thread_id`，状态和数据不得跨案件共享。

## 9. 安全边界

`demo console` 使用专用 `SimulationSettings`，只允许读取：

- `ZHIPU_API_KEY`
- `ZHIPU_BASE_URL`
- `ZHIPU_CHAT_MODEL`
- 模拟数据与 checkpoint 的本地路径

它不得调用 `load_runtime_settings()`，也不得构造或接收以下生产类：

- `SqlAlchemyStaRepository`
- `LingxingGatewayClient`
- `PulsarEventPublisher`
- `open_runtime_resources`

其他安全要求：

1. 模拟路径不读取 `MYSQL_URL`、领星配置或 Pulsar 配置。
2. 所有输出持续显示 `SIMULATION` 标识。
3. 智谱只接收操作者输入、合成业务事实和确定性修复计划。
4. 智谱没有工具调用、数据库连接、消息客户端或 Graph 路由权限。
5. `.data/` 和 `.env` 继续由 Git 忽略。
6. 自动化测试必须令生产适配器构造函数在被调用时立即失败，并证明完整模拟流程仍能运行。

真实智谱是演练模式唯一允许的外部网络调用。

## 10. 输出与可观察性

审批前输出：

- 结构化案件输入。
- 旧 STA、新 STA、商品、明细和箱子摘要。
- `snapshot_hash` 和方案版本。
- 删除、迁移、重置及空箱影响。
- 智谱生成人工可读解释。

批准后的最终输出：

- 最终工作流状态和终止原因。
- 关键 Node/阶段执行时间线。
- 模拟事务执行结果。
- 模拟 Pulsar 消息及幂等键。
- 新 shipment 集合和箱子匹配结果。
- 上传与配送重试次数。
- 模拟数据修改前后差异。
- 案件 JSON 和 checkpoint 的本地位置。

默认输出人类可读摘要；内部状态保存完整 JSON，`/inspect` 可再次查看。

## 11. 错误处理

- 智谱不可用：保留当前输入并提示重试，不创建案件。
- 智谱输出无法解析：显示解析原因并允许重新输入。
- 缺少关键字段：逐项询问并再次展示确认结果。
- 场景文件损坏：拒绝加载，不覆盖原文件。
- checkpoint 与案件存储不一致：停止案件并显示人工诊断信息。
- 自动恢复超过最大步数：进入控制台级保护停止，不能强行标记完成。
- Graph 进入人工介入：展示 State 中的原因，等待后续真实业务分析。

## 12. 测试策略

### 12.1 单元测试

- 智谱候选输出的 Pydantic 解析与缺失字段检测。
- 场景数据生成规则。
- 模拟修复事务的数据变更、空箱处理和幂等性。
- 模拟消息发布去重。
- 上传、shipment 匹配和配送状态推进。
- 案件存储的保存、恢复和隔离。

模型相关测试注入 Fake 输入整理器和 Fake 方案解释器，不调用真实智谱。

### 12.2 Graph 集成测试

- 正常案件运行至审批，批准后自动完成。
- 审批前无模拟数据变更。
- 拒绝后无事务或消息。
- 审批后快照变化导致旧审批失效。
- 上传失败后有界重试并成功。
- 旧 shipment 非空但不属于新 STA 时不得误判成功。
- 配送重试超限后进入人工介入。

### 12.3 安全测试

- 将所有生产适配器构造入口替换为“调用即失败”，完整演练仍通过。
- 演练设置不要求 MySQL、领星或 Pulsar 环境变量。
- 输出与案件 JSON 不包含智谱 API Key。
- 演练 checkpoint 与生产 checkpoint 路径不同。

### 12.4 控制台测试

- 一个进程连续处理多个独立案件。
- 自然语言输入、确认、审批和返回主提示符。
- `/list`、`/inspect`、`/help` 和 `/exit`。
- 非法命令和 EOF 能安全处理。

## 13. 验收标准

第一版完成必须同时满足：

1. 只运行一次 `uv run sta-recovery demo console` 即可连续提交案件。
2. 操作者可以用自然语言描述异常，并在 Graph 启动前确认结构化结果。
3. Graph 在审批点真实 interrupt，不能由模拟器绕过。
4. 批准后运行器自动驱动上传和配送等待，直至终态或人工介入。
5. 最终验证读取的是经过模拟事务和模拟消费实际改变后的本地数据。
6. 演练期间只有智谱网络请求，不存在 MySQL、领星或 Pulsar 连接尝试。
7. 退出并重新启动控制台后，可以检查以前的模拟案件。
8. 自动化测试覆盖正常、拒绝、快照变化、重试、误匹配和转人工场景。

