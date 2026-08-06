# langgraph-sta-recovery

一个用于学习和落地 LangGraph 工程思想的 STA 发货异常恢复项目。当前 V1 聚焦已确认的真实场景：人工已重新创建新 STA，需要把指定 SKU 从旧单据中全部移除，将剩余商品迁移到新 STA，经过人工审批后修复数据库，再触发现有 Java/Pulsar 上传与配送流程。

项目不是让 AI 自由修改数据库。AI 只负责把确定性方案解释给审批人；查询、校验、事务、重试和流程跳转都由可测试的规则代码完成。

## 当前业务范围

已实现：

- 根据名称精确解析旧 STA 与领星中的新 STA。
- 查询商品、拣货明细和箱子，计算稳定的 `snapshot_hash`。
- 一次处理一个或多个“全部移除”的 SKU。
- 确定性生成删除商品、删除明细、删除空箱、迁移剩余商品和重置箱子基线的方案。
- 使用 `interrupt` 暂停并等待人工审批。
- 审批后重新读取数据；快照变化时自动让旧审批失效。
- 在一个数据库事务中执行修复，并以幂等键防止重复执行。
- 发布 `sta_upload_packing`，验证箱子属于新 STA 返回的 shipment 集合。
- 发布 `upload_sta_delivery`，验证本轮 `update_weight_flag` 基线已完成。
- 上传与配送均支持“短期技术重试 + LangGraph 跨阶段恢复”的双层重试。

暂不处理 SKU 部分减量、SKU 替换、仓库现场作业和自动创建新 STA。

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
  --reason "商品异常，需要从优惠 STA 全部移除"
```

`exception-id` 同时作为 LangGraph `thread_id`。正常情况下命令会停在 `approval` interrupt，并输出方案版本、快照哈希以及所有预计删除和迁移的记录。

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
