# langgraph-sta-recovery

一个用于学习和落地 LangGraph 工程思想的 STA 发货异常恢复项目。当前 V1 聚焦仓库已经完成作业、不能整体删除重建的场景：人工重新创建新 STA 后，可以移除指定 SKU 并迁移剩余数据，也可以在无 SKU 变化时整体迁移 STA 映射。方案经过人工审批后修复数据库，再触发现有 Java/Pulsar 上传与配送流程。

项目不是让 AI 自由修改数据库。AI 只负责把确定性方案解释给审批人；查询、校验、事务、重试和流程跳转都由可测试的规则代码完成。

## 当前业务范围

已实现：

- 根据名称精确解析旧 STA 与领星中的新 STA。
- 查询商品、拣货明细和箱子，计算稳定的 `snapshot_hash`。
- 一次处理一个或多个“全部移除”的 SKU。
- 支持无目标 SKU 的整体 STA 映射迁移，不删除商品、拣货明细或箱子。
- 显式区分仓库已作业、未作业和状态未知；未作业案件交回现有删除重建流程。
- 确定性生成删除商品、删除明细、删除空箱、迁移剩余商品和重置箱子基线的方案。
- 使用 `interrupt` 暂停并等待人工审批。
- 审批后重新读取数据；快照变化时自动让旧审批失效。
- 在一个数据库事务中执行修复，并以幂等键防止重复执行。
- 发布 `sta_upload_packing`，验证箱子属于新 STA 返回的 shipment 集合。
- 发布 `upload_sta_delivery`，验证本轮 `update_weight_flag` 基线已完成。
- 上传与配送均支持“短期技术重试 + LangGraph 跨阶段恢复”的双层重试。

暂不处理 SKU 部分减量、SKU 替换、重新拣货等仓库现场动作和自动创建新 STA。

## 流程概览

```text
START
  → 整理并校验输入
  → 查询新旧 STA 和本地业务证据
  → 规则检查是否属于当前支持范围
  → 生成确定性修复方案
  → AI 生成人工可读解释
  → 规则再次验证方案
  → interrupt 等待人工审批
      ├─ 拒绝：取消并结束
      ├─ 修改：重新采集证据和生成方案
      └─ 批准：重新读取并比较 snapshot_hash
                    ├─ 已变化：审批失效，重新审批
                    └─ 未变化：执行唯一数据库修复事务
  → 验证数据库结果
  → 发布 sta_upload_packing
  → interrupt 等待并检查上传、货件创建和新 shipment 匹配
  → 发布 upload_sta_delivery
  → interrupt 等待并检查配送与重量更新
  → COMPLETED
```

总体边界、Node/Edge 图、State 字段和验收场景见 [设计文档](docs/设计文档.md)。

## 安全边界

真实运行必须同时满足以下约束：

1. 密钥只放在本地 `.env`，该文件已被 Git 忽略。
2. `start` 只进行查询、方案生成和暂停，不执行修复事务。
3. 数据库修复只存在于 `execute_repair_transaction` 一个 Node。
4. 批准时必须同时设置 `ALLOW_DATABASE_WRITES=true` 并传入 `--confirm-live-write`。
5. 执行前必须校验审批状态、方案版本和审批后的最新快照哈希。
6. LLM 不接收数据库连接，不生成 SQL，也不能调用写操作。
7. Pulsar 在首次真正发布消息时才连接，审批前不会因为 Pulsar 不可用而阻塞调查。

建议第一次连接真实环境时保持：

```dotenv
ALLOW_DATABASE_WRITES=false
```

先检查只读查询与审批方案，确认字段和表结构完全匹配后，再单独启用写入。

## 本地准备

要求 Python 3.11+ 和 [uv](https://docs.astral.sh/uv/)。

```bash
cd /Users/lizhichao/Documents/langchain/langgraph-sta-recovery
uv sync --dev
cp .env.example .env
```

然后只在本地编辑 `.env`：

```dotenv
MYSQL_URL=mysql+pymysql://用户名:密码@127.0.0.1:3306/数据库
LINGXING_BASE_URL=http://领星内部网关
LINGXING_FORWARDED_FOR=
LINGXING_AUTH_TOKEN=
PULSAR_SERVICE_URL=pulsar://127.0.0.1:6650
PULSAR_AUTH_TOKEN=
PULSAR_UPLOAD_TOPIC=sta_upload_packing
PULSAR_DELIVERY_TOPIC=upload_sta_delivery
ZHIPU_API_KEY=你的本地密钥
ZHIPU_BASE_URL=https://open.bigmodel.cn/api/paas/v4/
ZHIPU_CHAT_MODEL=glm-4-flash
CHECKPOINT_DB_PATH=.data/checkpoints.sqlite
ALLOW_DATABASE_WRITES=false
```

`.env.example` 只有占位符；项目不会提交或输出 SecretStr 的真实值。

## 常驻 HTTP 服务与飞书机器人

生产形态的 LangGraph 服务使用持久化 checkpoint 和独立的飞书会话映射，可以只启动一次，由 Java 飞书统一入口持续调用：

```dotenv
API_HOST=127.0.0.1
API_PORT=8091
CONVERSATION_DB_PATH=.data/conversations.sqlite
ALLOW_DATABASE_WRITES=false
LIVE_WRITE_ALLOWED_THREAD_IDS=
```

```bash
uv run sta-recovery serve
```

本机健康检查：

```bash
curl http://127.0.0.1:8091/health
```

内部 HTTP 合同包括：

- `POST /api/v1/conversations/messages`：接收飞书文本，创建或恢复当前对话。
- `POST /api/v1/cases/{thread_id}/actions`：处理仓库状态确认、查看 SQL、批准、修改、拒绝、检查进度或终止。
- `GET /api/v1/cases/{thread_id}`：查看安全摘要，不返回完整 State、连接信息或密钥。
- `GET /api/v1/cases/statistics?from=&to=`：按案件创建时间统计受理、完成、取消和处理中数量。
- `GET /api/v1/cases?from=&to=&stage=&cursor=&limit=`：按游标分页查询安全案件摘要。

飞书回调仍由 `yipeng-feishu-app` 的 `/api/feishu/sta-recovery` 承接。Java 服务负责飞书验签、`event_id` 幂等、异步分发和卡片呈现；Python 服务负责自然语言 intake、LangGraph checkpoint 和业务流程恢复。同一飞书用户在同一会话中的后续回答会映射到同一个 `thread_id`。

案件进入 `completed` 或 `cancelled` 后，服务会按 `thread_id` 解除全部飞书会话绑定。若进程曾在写入终态 checkpoint 后、解绑前退出，下一条消息会先检查 checkpoint 并自动清理旧绑定，因此新的异常不会继续联想已经结束的案件。

飞书支持不触发 Graph 的只读历史查询，例如：

```text
今天处理了多少条
查看最近 90 天处理记录
2026-07-01 到 2026-08-12 的处理记录
STA 异常恢复系统的全部案件
查看案件 EX-...
```

自然日按 `Asia/Shanghai` 计算，统计口径是范围内创建的唯一案件及其当前状态。记录回复最多展示最近 10 条；配置 Langfuse Viewer 后，每条案件会附带“查看执行链路”按钮。历史查询不会调用 LLM、不会创建或恢复 Graph，也不会改变当前活动案件。

已有 checkpoint 可以安全补录到查询索引。命令只读取 checkpoint SQLite，并写入 conversation SQLite，不会连接或修改 MySQL、领星和 Pulsar：

```bash
uv run sta-recovery reconcile-case-index --dry-run
uv run sta-recovery reconcile-case-index --apply
```

默认联调必须保持 `ALLOW_DATABASE_WRITES=false`。受控真实验证时，只有同时设置 `ALLOW_DATABASE_WRITES=true`，并把目标案件的完整 `thread_id` 写入 `LIVE_WRITE_ALLOWED_THREAD_IDS`，飞书批准才会恢复 Graph。允许列表使用逗号分隔；不在列表中的案件即使全局开关开启也会被拒绝。验证结束后必须清空允许列表并恢复全局开关。

## 交互式全流程演练（推荐先使用）

演练控制台只启动一次，随后可以连续输入异常问题：

```bash
uv run sta-recovery demo console
```

启动后会显示：

```text
STA 异常演练系统 [SIMULATION]
不会连接 MySQL、领星或 Pulsar；真实智谱是唯一允许的网络调用。

请输入异常问题：
>
```

可以直接输入自然语言：

```text
旧 STA SIM-OLD-001 创建货件失败，需要迁移到 SIM-NEW-001，
并把 SKU-A 全部移除。模拟第一次上传失败后自动重试。
```

智谱只把描述整理成候选字段。程序会展示旧 STA、新 STA、修复类型、仓库作业状态、目标 SKU、原因和模拟场景；缺少关键字段时继续询问，只有人工输入 `yes` 后才会创建案件。

仓库已经完成作业且没有 SKU 需要删除时，可以输入：

```text
旧 STA RP260803001-NEBUS-0830空运快线-178 创建失败，
已重建为 RP260803001-NEBUS-0806空运快线-178。
无 SKU 变化，整体迁移即可，仓库已经拣货完成。
```

这类案件会生成 `full_sta_migration` 方案：删除商品、拣货明细和箱子的列表全部为空，迁移全部商品并重置全部保留箱子。

如果智谱无法确定仓库作业状态，Graph 不会自动放行，而是通过 `interrupt` 暂停并让操作人员在同一个案件中确认：

```text
[INTERRUPT] request_manual_intervention      流程暂停：manual_intervention

[SIMULATION] 等待仓库状态确认
确认仓库状态 [completed/not_started/cancel]：completed
[NODE] validate_request                     输入校验完成
...
[INTERRUPT] request_approval                流程暂停：approval
```

- `completed`：确认可以复用原有拣货和装箱数据，继续整体迁移和 SQL 审批；
- `not_started`：取消异常修复，交给标准创建或重建流程；
- `cancel`：终止当前案件。

只有人工选择 `completed` 后，State 才会从 `unknown` 更新为 `completed`。整体迁移仍不删除任何商品、拣货明细或箱子，只更新新 STA 映射，并把保留箱子的 `update_weight_flag` 重置为 `0`，以重新触发上传和配送流程。

确认输入后，控制台会按真实 Graph 顺序实时打印每个 Node 的完成事件：

```text
[NODE] normalize_request                输入已标准化
[NODE] collect_repair_evidence          本地业务数据已收集
[NODE] build_removal_plan               确定性修复方案已生成
[NODE] build_sql_preview                SQL 审批视图已生成
[INTERRUPT] request_approval             流程暂停：approval
```

审批区域同时展示业务逻辑、影响 ID、参数化 SQL、SQL 参数和完整展开 SQL。两种 SQL 都由确定性规则根据同一个 `RemovalRepairPlan` 生成，不经过智谱；带有 `[SIMULATION ONLY]` 的 SQL 文本只用于人工核对，永远不会交给数据库执行。

批准模拟方案后，控制台继续实时打印事务、上传、shipment 匹配和配送 Node，并在结束时展示：

- 模拟事务结果；
- 最终商品 STA 映射；
- 最终箱子 shipment 与 `update_weight_flag`；
- 已发布的模拟 Pulsar 消息。

Graph 使用和线上相同的 Node、Edge、State、Command、interrupt 和 checkpoint：

```text
自然语言输入
  → 智谱整理并由人工确认
  → 合成本地商品、拣货明细和箱子
  → 真实 Graph 运行至 approval interrupt
  → approve / revise / reject
  → 模拟事务
  → 模拟 sta_upload_packing
  → 自动恢复 upload_wait
  → 模拟新 shipment 和箱子匹配
  → 模拟 upload_sta_delivery
  → 自动恢复 delivery_wait
  → COMPLETED 或 MANUAL_INTERVENTION
  → 返回提示符，等待下一个案件
```

控制台命令：

```text
/help                    查看命令
/list                    列出本地模拟案件
/inspect <thread_id>     查看 State、模拟数据和事件记录
/exit                    关闭控制台
```

模拟案件持久化在：

```text
.data/simulation/checkpoints.sqlite
.data/simulation/cases/<thread_id>.json
```

案件 JSON 会保存修改前数据、当前商品和箱子、模拟消息、shipment、幂等事务结果以及事件时间线。退出控制台不会丢失案件。

### 演练安全边界

`demo console` 使用专门的模拟设置，只读取：

```text
ZHIPU_API_KEY
ZHIPU_BASE_URL
ZHIPU_CHAT_MODEL
```

它不会加载生产 `RuntimeSettings`，不会构造 `SqlAlchemyStaRepository`、`LingxingGatewayClient` 或 `PulsarEventPublisher`。即使 `.env` 中存在真实数据库、领星和 Pulsar 配置，演练路径也不会初始化这些连接。

智谱只能整理输入和解释确定性方案，不能修改模拟数据、生成执行 SQL、批准方案或控制 Graph 路由。

## 初始化幂等表

该命令只创建 `langgraph_sta_recovery_execution`，不会修改现有业务表：

```bash
uv run sta-recovery db-init --confirm-schema-write
```

对应 DDL 位于 [sql/001_recovery_execution.sql](sql/001_recovery_execution.sql)。建议先由你核对目标数据库，再运行命令。

## 启动一个异常任务

下面只是命令格式，STA 和 SKU 请替换成真实值：

```bash
uv run sta-recovery start \
  --exception-id EX-20260806-001 \
  --tenant-id storage-prod \
  --submitted-by lizhichao \
  --old-sta-name OLD-STA-NAME \
  --new-sta-name NEW-STA-NAME \
  --target-sku SKU-A \
  --target-sku SKU-B \
  --warehouse-operation-status completed \
  --reason "商品异常，需要从优惠 STA 全部移除"
```

`exception-id` 同时作为 LangGraph `thread_id`。正常情况下命令会停在 `approval` interrupt，并输出方案版本、快照哈希以及所有预计删除和迁移的记录。
仓库作业状态默认是 `unknown`；未显式确认时，流程会在查询业务数据前停到人工介入节点。
人工核实为已完成后，可携带修正状态从入口校验处恢复：

```bash
uv run sta-recovery resume \
  --thread-id EX-20260806-001 \
  --action retry_after_correction \
  --resumed-by lizhichao \
  --warehouse-operation-status completed
```

`--resumed-by` 是本次人工决定的实际操作人，会独立写入审计记录，不能用最初创建案件的 `submitted_by` 代替。

无 SKU 变化的整体迁移不传 `--target-sku`，并显式指定：

```bash
uv run sta-recovery start \
  --exception-id EX-20260806-FULL \
  --tenant-id storage-prod \
  --submitted-by lizhichao \
  --old-sta-name OLD-STA-NAME \
  --new-sta-name NEW-STA-NAME \
  --repair-mode full_sta_migration \
  --warehouse-operation-status completed \
  --reason "仓库已经完成作业，需要整体迁移 STA 映射"
```

## 查看持久化状态

`inspect` 不读取 `.env`，也不会创建任何 MySQL、领星、Pulsar 或 LLM 连接：

```bash
uv run sta-recovery inspect \
  --thread-id EX-20260806-001 \
  --checkpoint-db .data/checkpoints.sqlite
```

## 审批、拒绝与恢复检查

拒绝方案不会写数据库：

```bash
uv run sta-recovery resume \
  --thread-id EX-20260806-001 \
  --action reject \
  --comment "数据需要继续核对"
```

批准会立即进入审批后快照复验；只有快照未变化才可能执行事务：

```bash
uv run sta-recovery resume \
  --thread-id EX-20260806-001 \
  --action approve \
  --approved-by lizhichao \
  --comment "方案与业务单据一致" \
  --confirm-live-write
```

运行批准命令前，`.env` 中还必须显式设置 `ALLOW_DATABASE_WRITES=true`。任意一道条件缺失都会拒绝执行。

上传或配送处于等待状态时，使用相同 `thread_id` 继续检查：

```bash
uv run sta-recovery resume \
  --thread-id EX-20260806-001 \
  --action check
```

当前 V1 通过此命令模拟调度器按 `next_check_at` 恢复。以后接入实际调度器时，仍然调用相同的 `thread_id + Command(resume={"action": "check"})`，Graph 无需重写。

飞书接入会在 `upload_wait` 和 `delivery_wait` 卡片中显示「检查进度」按钮；该动作在其他 interrupt 上会返回冲突，不会创建替代 checkpoint。Pulsar 发布失败会保存为人工中断，卡片只展示异常类型和补偿提示，不泄露连接信息。

## 测试：完全模拟，不访问真实数据

测试不会读取 `.env`。Graph 测试显式注入 Fake 数据库查询、Fake 事务、Fake 领星、Fake Pulsar 和 Fake LLM；Repository 测试只使用进程内 SQLite：

```bash
uv run pytest -q
uv run ruff check .
uv run ruff format --check .
```

覆盖重点包括审批前零写入、拒绝零写入、审批后数据变化、事务回滚和幂等、真实空箱判断、旧 shipment 防误判、上传/配送等待与有界重试。

## 代码阅读顺序

建议按以下顺序学习 LangGraph：

1. [state.py](src/langgraph_sta_recovery/state.py)：State 与 reducer。
2. [schemas.py](src/langgraph_sta_recovery/schemas.py)：业务事实和值对象。
3. [graph.py](src/langgraph_sta_recovery/graph.py)：Node 与 Edge 如何组装。
4. [nodes/intake.py](src/langgraph_sta_recovery/nodes/intake.py)：查询、Command 和条件分支。
5. [nodes/approval.py](src/langgraph_sta_recovery/nodes/approval.py)：`interrupt` 与恢复。
6. [nodes/repair.py](src/langgraph_sta_recovery/nodes/repair.py)：审批后快照复验和唯一写 Node。
7. [nodes/recovery.py](src/langgraph_sta_recovery/nodes/recovery.py)：循环、等待与双层重试。
8. [adapters](src/langgraph_sta_recovery/adapters)：Graph 与真实系统之间的工程边界。
9. [tests](tests)：在不接触线上系统的情况下验证整张 Graph。

## Langfuse 自托管可视化追踪（推荐内网方案分支）

本分支保留现有 FastAPI、飞书入口和 SQLite checkpoint，通过 Langfuse 官方
CallbackHandler 记录 LangGraph 的实际节点轨迹。每次 `start` / `resume` 是一条 trace，
同一案件使用 `session_id=thread_id` 串联，所以人工中断前后仍能按一个案件查看。

先按 [Langfuse 本地部署说明](deploy/langfuse/README.md) 启动自托管平台并创建 project
keys。然后只在未跟踪的 `.env` 增加：

```dotenv
OBSERVABILITY_ENABLED=true
OBSERVABILITY_INCLUDE_PAYLOADS=false
LANGFUSE_PUBLIC_KEY=替换为本地项目公钥
LANGFUSE_SECRET_KEY=替换为本地项目密钥
LANGFUSE_BASE_URL=http://127.0.0.1:3000
LANGFUSE_TRACING_ENVIRONMENT=development
LANGFUSE_PROJECT_ID=替换为 Langfuse project id
LANGFUSE_VIEWER_BASE_URL=http://127.0.0.1:3000
```

常驻启动方式不变：

```bash
uv sync --dev
uv run sta-recovery serve
```

需要让本机进程脱离当前终端进行联调时，可以使用：

```bash
mkdir -p .data
nohup uv run sta-recovery serve > .data/sta-recovery.log 2>&1 &
```

确认应用已启用 Langfuse，但响应不含任何 project key：

```bash
curl http://127.0.0.1:8091/api/v1/observability
```

从飞书新建异常案件，完成人工仓库状态确认或审批，再点击历史查询卡片中的
“查看执行链路”，或进入 Langfuse 的 Traces / Sessions 视图按 `thread_id` 查询。
Agent Graph 应展示实际 Node 路径；`Aggregated` 用于观察业务图结构，`Expanded`
用于查看本次调用的完整执行顺序。同一 Session 下能看到初始运行和后续恢复。
默认 masker 会在 OTEL 导出阶段隐藏 inputs、outputs、prompt、message、
SQL/statement、业务 metadata 和异常正文，只放行 Agent Graph 重建所需的
`langgraph_node`、`langgraph_step`，并保留 Node 名、层级、耗时、异常类型和案件
Session 关联。

完整调研与平台边界见
[观测平台调研](docs/observability-platform-evaluation.md)。Trace 是诊断副本，SQLite
checkpoint、业务审计事件和数据库结果仍是流程恢复与追责的事实来源。
