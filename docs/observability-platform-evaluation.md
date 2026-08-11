# LangGraph 可视化追踪平台调研

调研日期：2026-08-12。结论针对本项目的固定 Node/Edge、人工 interrupt、SQLite
checkpoint、飞书入口和低并发常驻服务，不代表通用排行榜。

## 先区分两类“可视化”

- 静态拓扑图回答“代码设计了哪些 Node 和 Edge”，不能证明一次案件实际走过哪里。
- 运行轨迹回答“本次执行经过哪些 Node、耗时多久、在哪里失败、何时中断和恢复”。

本项目缺的是第二种。LangGraph 自身的 `tasks`、`checkpoints`、`debug` stream mode 能提供
原始事件，但自行建设查询、存储、权限、检索和 UI 成本较高。
官方说明：https://docs.langchain.com/oss/python/langgraph/streaming

## 候选对比

| 方案 | 节点运行轨迹 | 跨恢复归组 | 部署方式 | 对当前代码侵入 | 主要边界 |
|---|---|---|---|---|---|
| LangSmith Observability | 原生 LangGraph runs / trace tree | metadata `thread_id` | 官方 SaaS；企业方案另议 | 低 | 完整 Studio 体验偏 Agent Server；需评估数据出网 |
| Langfuse | callback trace tree + Agent Graph | `session_id` | Cloud 或企业自托管 | 低 | 自托管平台需要自行运维 |
| Arize Phoenix | OpenTelemetry/OpenInference trace | session / attributes | Cloud 或自托管 | 中 | 更通用，需要按本项目补齐命名和业务关联约定 |
| 自研 Debug Stream UI | 可完全定制 | 自行实现 | 当前服务内 | 高 | 需要长期维护存储、权限、查询和前端，不建议首选 |

## 关键事实来源

- LangSmith 用 `thread_id` / `session_id` / `conversation_id` metadata 将多次 trace 组织为
  Thread，并要求传播到 child runs：
  https://docs.langchain.com/langsmith/threads
- LangSmith 可在发送前隐藏 inputs、outputs 和 metadata：
  https://docs.langchain.com/langsmith/mask-inputs-outputs
- LangSmith Studio 能运行 Graph、管理 Thread 和查看节点，但 Agent Server CLI 的开发与
  生产运行边界不同：
  https://docs.langchain.com/langsmith/use-studio
  https://docs.langchain.com/langsmith/cli
- Langfuse 官方 LangGraph integration 通过 CallbackHandler 自动 trace Graph，并支持
  `session_id` 归组：
  https://langfuse.com/integrations/frameworks/langgraph
- Langfuse Agent Graph 可从 LangGraph integration 自动生成：
  https://langfuse.com/docs/observability/features/agent-graphs
- Langfuse 支持 Docker、VM、Kubernetes 自托管：
  https://langfuse.com/self-hosting
- Phoenix 是基于 OpenTelemetry/OpenInference 的开源观测平台，服务同时提供 collector
  和 UI：
  https://arize.com/docs/phoenix/
  https://arize.com/docs/phoenix/self-hosting/configuration

## 当前分支决策

`codex/observability-langsmith` 实现官方基准方案：

1. 不迁移到 Agent Server，避免改变飞书 API、写库门禁和 checkpoint 事实来源。
2. start/resume 的 metadata 都携带同一案件 `thread_id`。
3. 默认隐藏输入输出，只保留节点结构、耗时、错误与安全 metadata。
4. Trace 失败不改变业务 State；SQLite checkpoint 和业务审计仍是恢复依据。

## 生产建议

如果公司允许 trace 数据进入 LangSmith，官方方案接入成本最低，适合开发调试和对照学习。
如果 STA、SKU、SQL 和仓库数据必须完全留在内网，优先验收独立的
`codex/observability-langfuse` 分支，并将 Langfuse 部署在公司基础设施中。

无论选哪一个，当前低并发都不应“每个案件启动一个操作系统线程”。服务常驻，案件在
执行期间短暂占用 worker；到 interrupt 时保存 checkpoint 并释放资源，后续事件用同一个
逻辑 `thread_id` 恢复。多实例和高可用阶段再迁移 PostgreSQL checkpointer 与共享调度。
