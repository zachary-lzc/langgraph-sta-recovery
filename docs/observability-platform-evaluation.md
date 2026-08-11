# LangGraph 可视化追踪平台调研

调研日期：2026-08-12。结论针对本项目的固定 Node/Edge、人工 interrupt、SQLite
checkpoint、飞书入口、供应链数据边界和低并发常驻服务。

## 需求不是静态流程图

静态 Mermaid 只能说明“Graph 设计了哪些 Node/Edge”。本项目需要的是每个案件的实际
执行路径、耗时、错误、interrupt 和多次 resume。LangGraph 的 `tasks`、`checkpoints`、
`debug` stream mode 能产生原始事件，但自行建设存储、查询、权限和 UI 成本高。

官方 stream modes：https://docs.langchain.com/oss/python/langgraph/streaming

## 候选对比

| 方案 | 实际节点轨迹 | 跨恢复归组 | 数据部署 | 当前适配成本 | 结论 |
|---|---|---|---|---|---|
| LangSmith Observability | LangGraph runs / trace tree | metadata `thread_id` | 官方 SaaS；企业方案另议 | 低 | 官方学习和调试基准 |
| Langfuse | callback trace tree + Agent Graph | `session_id` | Cloud 或自托管 | 低 | 推荐作为当前内网试点 |
| Arize Phoenix | OpenTelemetry/OpenInference trace | session / attributes | Cloud 或自托管 | 中 | 成熟备选，本轮无独特增益 |
| 自研 Debug Stream UI | 完全可定制 | 自行实现 | 当前服务 | 高 | 暂不建设，避免维护重复平台 |

## 官方证据

- LangSmith 以 `thread_id` / `session_id` / `conversation_id` metadata 将 traces 组织成
  Thread：https://docs.langchain.com/langsmith/threads
- LangSmith 支持发送前隐藏 input/output/metadata：
  https://docs.langchain.com/langsmith/mask-inputs-outputs
- LangSmith Studio 的 Graph 和 Thread 管理面向 Agent Server；CLI 明确区分 dev/up：
  https://docs.langchain.com/langsmith/use-studio
  https://docs.langchain.com/langsmith/cli
- Langfuse 官方 LangGraph integration 使用 CallbackHandler，并以 session 归组：
  https://langfuse.com/integrations/frameworks/langgraph
- Langfuse Agent Graph 可由 LangGraph integration 自动生成：
  https://langfuse.com/docs/observability/features/agent-graphs
- Langfuse 核心开源并支持 Docker、VM、Kubernetes 自托管：
  https://github.com/langfuse/langfuse
  https://langfuse.com/self-hosting
- Langfuse Python SDK v4 在 OpenTelemetry export stage 提供 `mask_otel_spans`：
  https://langfuse.com/docs/observability/sdk/advanced-features
- Phoenix 同时提供 OTLP collector 和 UI，并能自托管：
  https://arize.com/docs/phoenix/
  https://arize.com/docs/phoenix/self-hosting/configuration

## 为什么本分支推荐 Langfuse

1. 无需把现有 FastAPI 改造成 Agent Server，飞书和业务 API 保持稳定。
2. 官方 callback 直接理解 LangGraph run，并能形成 Agent Graph。
3. `session_id=thread_id` 与现有 checkpoint 身份完全一致。
4. 可部署在公司内网，STA、SKU、SQL 等 trace 数据不需要进入外部 SaaS。
5. 当前低并发不需要引入 Kafka、独立 worker 或每案件操作系统线程。

## 常驻与并发结论

项目已经具备正确的常驻模型：Uvicorn/FastAPI 长期运行，Graph 调用只执行到 interrupt 或
END；SQLite 保存 checkpoint 后立即释放调用栈。飞书操作或业务事件到达时，用同一个
逻辑 `thread_id` 恢复。它不是“一个案件占住一个 Python thread”。

当前单进程、每案件进程内锁、SQLite 适合少量并发。出现多实例或高可用需求时，按顺序
迁移 PostgreSQL checkpointer/会话库、跨进程互斥和共享调度；观测 provider 接口不需要
因此重写。

## 风险与控制

- 观测平台不是业务事实源，不能用 Trace 代替 checkpoint 或审计表。
- 默认 masker 隐藏 payload；完整采集必须经过业务与安全评审。
- Langfuse 不可用不能改变数据库事务和 Graph State；SDK 采用后台批量导出，服务退出时
  flush。
- 内网平台仍需 TLS、登录、项目权限、保留周期和备份，不能因为“自托管”而省略治理。
