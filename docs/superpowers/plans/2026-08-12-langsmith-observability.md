# LangSmith 可视化追踪实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 为现有 STA LangGraph 常驻服务增加安全、可关闭、按 `thread_id` 聚合的 LangSmith 运行追踪。

**架构：** 保留自建 FastAPI 和 SQLite checkpointer，通过可注入的 observability 边界增强每次 Graph invocation 的 RunnableConfig。SDK 配置在应用 lifespan 完成，状态接口只暴露安全摘要。

**技术栈：** Python 3.11+、LangGraph、LangSmith、FastAPI、Pydantic Settings、pytest。

---

### 任务 1：配置安全契约

**文件：**
- 修改：`src/langgraph_sta_recovery/config.py`
- 修改：`.env.example`
- 测试：`tests/test_config.py`

- [ ] **步骤 1：编写失败测试**：验证默认关闭、默认不采集 payload；启用但缺少 API key 时配置器拒绝。
- [ ] **步骤 2：运行测试确认因字段/配置器不存在而失败。**
- [ ] **步骤 3：添加 settings 字段和 `configure_langsmith()` 的最小实现。**
- [ ] **步骤 4：运行配置测试确认通过。**

### 任务 2：按案件关联 Graph runs

**文件：**
- 创建：`src/langgraph_sta_recovery/observability/__init__.py`
- 创建：`src/langgraph_sta_recovery/observability/langsmith.py`
- 修改：`src/langgraph_sta_recovery/runtime.py`
- 创建：`tests/test_runtime_observability.py`

- [ ] **步骤 1：用 fake graph/checkpointer 编写失败测试**：`start` / `resume` 带相同 thread metadata，`inspect` 不带 tracing config。
- [ ] **步骤 2：运行测试确认 runtime 还不能注入 observability。**
- [ ] **步骤 3：实现 Disabled/LangSmith observability 与 runtime 注入。**
- [ ] **步骤 4：运行 runtime 测试和现有 checkpoint 测试。**

### 任务 3：常驻服务装配与安全状态接口

**文件：**
- 修改：`src/langgraph_sta_recovery/api.py`
- 修改：`tests/test_api.py`

- [ ] **步骤 1：编写失败测试**：状态接口只返回安全摘要，API key 不出现在响应。
- [ ] **步骤 2：运行测试确认路由不存在。**
- [ ] **步骤 3：在 lifespan 装配 provider，并增加只读状态路由。**
- [ ] **步骤 4：运行 API 测试确认通过。**

### 任务 4：运行与验收文档

**文件：**
- 修改：`README.md`
- 创建：`docs/observability-platform-evaluation.md`

- [ ] **步骤 1：记录 LangSmith、Langfuse、Phoenix 的事实对比和选型边界。**
- [ ] **步骤 2：写入常驻启动、环境变量、安全默认值和 Thread 验收步骤。**
- [ ] **步骤 3：扫描文档，确认没有真实密钥、连接串和本机绝对路径。**

### 任务 5：完整验证和提交

- [ ] **步骤 1：运行 `pytest -q -p no:cacheprovider`，预期 0 failure。**
- [ ] **步骤 2：运行 `ruff check .` 与 `git diff --check`，预期 exit 0。**
- [ ] **步骤 3：检查变更范围和敏感信息扫描。**
- [ ] **步骤 4：提交到 `codex/observability-langsmith`。**
