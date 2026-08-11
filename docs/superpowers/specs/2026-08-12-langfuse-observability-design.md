# Langfuse 自托管可视化追踪设计

## 目标

给 STA 异常恢复服务接入可自托管的 Langfuse，使业务和技术人员可以按案件查看
LangGraph 节点轨迹、分支、耗时、错误以及多次 interrupt / resume 的上下文，同时不改变
现有 FastAPI、飞书交互、数据库写入门禁和 SQLite checkpoint。

本分支是推荐的内网落地方向：Trace 数据由企业自己的 Langfuse 服务保存。

## 调研结论

- Langfuse 官方提供 LangGraph callback，Graph invocation 增加 callback 后会自动生成 trace；
  `session_id` 可以把同一案件的多次 trace 归组。
  参考：https://langfuse.com/integrations/frameworks/langgraph
- Langfuse Agent Graph 可以从 LangGraph integration 自动生成执行图，而不仅是静态 Mermaid。
  参考：https://langfuse.com/docs/observability/features/agent-graphs
- Langfuse 核心开源，支持 Docker Compose、VM 和 Kubernetes 自托管。
  参考：https://langfuse.com/self-hosting
- Phoenix 也能用 OpenTelemetry 自托管，并适合通用 LLM trace；但本项目最需要的是
  LangGraph 节点和 Agent Graph，Langfuse 的原生集成更贴近当前验收目标。
  参考：https://arize.com/docs/phoenix/

## 运行模型

`sta-recovery serve` 继续常驻后台。每个案件一个 LangGraph 逻辑 `thread_id`，不是一个
持续占用 CPU 或内存的操作系统线程：

1. 请求执行至 interrupt / END 后立即归还 Web worker。
2. SQLite checkpoint 保存 State 和 next node。
3. 后续消息或业务事件以同一个 `thread_id` 恢复。
4. 每次 start/resume 是一条 Langfuse trace，同一 `session_id=thread_id` 下连续展示。

当前低并发保持一个 Uvicorn 进程和 SQLite。未来多实例时迁移 PostgreSQL checkpointer、
会话库和共享任务互斥，不在本分支提前实现。

## 组件设计

新增 `observability/langfuse.py`：

- 延迟导入 Langfuse SDK，关闭观测时不产生外部连接；
- 创建一个进程级 CallbackHandler；
- 用 `propagate_attributes()` 设置 trace name、`session_id`、tags 和安全 metadata；
- 为 start/resume 返回带 callback 的 RunnableConfig；
- 应用退出时 flush，避免常驻进程最后一批 span 丢失。

`PersistentGraphRuntime` 只依赖 provider 协议：在 Graph invocation 外层进入 trace scope，
在 config 中加入 callback。`exists` / `inspect` 只访问 checkpoint，不生成 trace。

FastAPI 增加只读 `/api/v1/observability`，返回 provider、enabled、environment、viewer URL、
payload capture 状态，不返回 Langfuse secret/public key、业务 State 或外部系统地址。

## 配置与部署

项目不复制 Langfuse 官方大型 compose，而提供 `deploy/langfuse/README.md`，固定引用官方
self-host 流程并说明 STA 服务需要的网络关系。应用侧配置：

- `OBSERVABILITY_ENABLED=false`
- `OBSERVABILITY_INCLUDE_PAYLOADS=false`
- `LANGFUSE_BASE_URL=http://127.0.0.1:3000`
- `LANGFUSE_PUBLIC_KEY` / `LANGFUSE_SECRET_KEY` 从未跟踪 `.env` 读取
- `LANGFUSE_TRACING_ENVIRONMENT=development`

启用时必须同时有 public/secret key。默认 masker 把 callback 收到的 input/output 替换成
结构摘要，只保留节点层级、状态字段名和集合数量；不会发送 STA 名称、SKU、SQL、审批
评论、数据库值或消息正文。只有显式设置 `OBSERVABILITY_INCLUDE_PAYLOADS=true` 才采集
完整 payload。

## 失败语义

- 配置关闭：不导入 SDK、不创建 callback、不改变业务路径。
- 配置开启但不完整：启动明确失败，避免静默黑盒。
- collector 暂时不可用：SDK 导出失败不得改变 Graph State、数据库事务或飞书响应。
- Trace 只用于诊断；checkpoint、审计事件和业务库才是恢复与追责依据。

## 验收标准

1. 默认关闭，默认 masker 不输出业务值和 secret。
2. start/resume 的 `session_id` 都等于案件 `thread_id`，operation 可区分。
3. CallbackHandler 自动记录 LangGraph nodes；Agent Graph 能展示实际轨迹。
4. inspect/exists 不产生 callback trace。
5. 状态接口不泄密，关闭观测时无需安装/连接 Langfuse 服务即可跑业务测试。
6. README 包含 Langfuse 自托管、创建 project/key、常驻服务、飞书触发和按 session 验收。

## 未包含

- 不把 Langfuse 当成审批系统或业务审计库。
- 不复制维护 Langfuse 全套基础设施源码。
- 不改变现有飞书 Java 入口或 MySQL/Pulsar 逻辑。
- 不实现高并发、多进程或生产 HA。
