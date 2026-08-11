# LangSmith 可视化追踪设计

## 目标

在不改变 STA 修复业务规则、FastAPI 接口、SQLite checkpointer 和飞书交互的前提下，
为每次 LangGraph `start` / `resume` 生成可检索的运行轨迹。每个案件继续使用已有
`thread_id`，同一案件的多次暂停和恢复在 LangSmith 中归入同一 Thread。

本分支是“官方能力基准”：验证 LangGraph 官方生态的追踪体验，不把当前服务迁移成
LangGraph Agent Server。

## 调研结论

- LangSmith Trace UI 能查看 Threads、Traces 和 Runs；只有给所有 run 传播
  `thread_id` metadata，Thread 视图和聚合才完整。
  参考：https://docs.langchain.com/langsmith/threads
- LangSmith 可以自动追踪 LangChain/LangGraph；输入输出可以通过
  `LANGSMITH_HIDE_INPUTS` 和 `LANGSMITH_HIDE_OUTPUTS` 在发送前完全隐藏。
  参考：https://docs.langchain.com/langsmith/mask-inputs-outputs
- Studio 的完整 Graph/Thread 编辑体验面向 Agent Server。`langgraph dev` 是开发服务，
  `langgraph up` 的生产使用涉及额外的服务端部署与许可边界。
  参考：https://docs.langchain.com/langsmith/cli
- 当前项目已经有稳定的 FastAPI、飞书入口、SQLite checkpoint 和受控写库门禁，
  因可视化而替换运行时的风险高于收益，所以本分支只接入 Observability。

## 运行模型

服务仍由 `sta-recovery serve` 常驻后台。案件不是一个长期占用资源的操作系统线程：

1. 飞书消息进入 FastAPI。
2. `PersistentGraphRuntime.start(thread_id, state)` 短暂执行到下一个 interrupt 或结束。
3. SQLite 保存 checkpoint，调用栈释放。
4. 审批、检查进度或事件到达后，`resume(thread_id, payload)` 从 checkpoint 恢复。
5. LangSmith 用 metadata 中同一个 `thread_id` 连接多次运行轨迹。

单进程和 SQLite 足以覆盖当前低并发。将来要多实例运行时，再把 checkpointer 和会话库
迁移到 PostgreSQL，并增加跨进程任务互斥；本分支不提前引入这些设施。

## 组件设计

新增 `observability/langsmith.py`，职责只有三项：

- 根据显式配置启用或关闭追踪；
- 生成不会泄露密钥的状态摘要；
- 为 Graph invocation 补充 `run_name`、tags 和 `thread_id` metadata。

`PersistentGraphRuntime` 接受可注入的 observability 对象。`start` 和 `resume` 使用增强后的
RunnableConfig；checkpoint 的 `exists` / `get_state` 仍只用 `configurable.thread_id`，避免
只读检查产生追踪噪声。

FastAPI 增加只读 `/api/v1/observability`，只返回 provider、enabled、project、
payload capture 和 viewer URL，不返回 API key、数据库地址、Pulsar token 或完整 State。

## 配置与安全

默认值：

- `OBSERVABILITY_ENABLED=false`
- `OBSERVABILITY_INCLUDE_PAYLOADS=false`
- `LANGSMITH_PROJECT=sta-recovery`

启用时必须提供 `LANGSMITH_API_KEY`。除非显式设置
`OBSERVABILITY_INCLUDE_PAYLOADS=true`，启动配置会强制
`LANGSMITH_HIDE_INPUTS=true`、`LANGSMITH_HIDE_OUTPUTS=true`。metadata 只包含：

- `thread_id`：已有案件标识，用于关联；
- `operation`：`start` 或 `resume`；
- `service=sta-recovery` 和 `framework=langgraph`。

观测 SDK 的密钥只从未跟踪的 `.env` / 环境变量读取，状态接口和日志都不得输出。

## 失败语义

- 配置关闭时完全不追踪，业务行为与基线一致。
- 配置开启但缺 API key 时在服务启动阶段明确失败，避免“以为有轨迹、实际没有”。
- LangSmith 后台发送失败不改变 Graph State、不回滚数据库事务，也不改变飞书答复。
- 业务执行仍以 SQLite checkpoint、审计事件和数据库结果为事实来源；Trace 是诊断副本。

## 验收标准

1. 配置默认关闭且默认隐藏输入输出。
2. `start` 与 `resume` 都携带相同 `thread_id` metadata，run name 能区分操作。
3. `inspect` 和 `exists` 不创建观测 run。
4. 状态接口不含任何 secret 或完整 State。
5. 原有全量测试通过，新增配置、runtime 和 API 测试通过。
6. README 给出常驻启动、LangSmith 开启、飞书触发、Thread 查询和关闭追踪步骤。

## 未包含

- 不接管飞书回调或审批权限。
- 不把自建 FastAPI 改成 LangGraph Agent Server。
- 不实现跨进程并发、生产 PostgreSQL checkpointer 或任务调度器。
- 不把 LangSmith Trace 当成业务审计数据库。
