# Langfuse 自托管可视化追踪实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 在现有 STA LangGraph 常驻服务中接入可自托管 Langfuse，按案件 Session 查看节点执行图和多次恢复轨迹。

**架构：** 保留当前运行时，通过 provider 协议向 Graph invocation 注入 Langfuse CallbackHandler，并用 `session_id=thread_id` 关联多次 start/resume。默认 masker 删除业务 payload，平台和业务执行解耦。

**技术栈：** Python 3.11+、LangGraph、Langfuse Python SDK、FastAPI、Pydantic Settings、pytest。

**实现状态（2026-08-12）：** 本计划已完成。常驻服务通过 LangGraph callback 记录节点轨迹，以 `thread_id` 作为 Langfuse Session；输入输出默认脱敏，`inspect` 不产生 Trace。后续的案件生命周期与历史查询能力已增加安全 Session 链接，详见 [案件生命周期与历史查询设计](../specs/2026-08-12-case-lifecycle-history-query-design.md)。Langfuse 仍是诊断副本，不承担 checkpoint、业务统计或审计事实来源。

---

### 任务 1：依赖、配置和脱敏契约

**文件：**
- 修改：`pyproject.toml`
- 修改：`uv.lock`
- 修改：`src/langgraph_sta_recovery/config.py`
- 修改：`.env.example`
- 创建：`tests/test_langfuse_observability.py`

- [ ] **步骤 1：编写失败测试**：默认关闭、缺 key 拒绝、masker 只保留结构不保留值。
- [ ] **步骤 2：运行测试确认 provider 尚不存在。**
- [ ] **步骤 3：添加 Langfuse SDK 依赖、settings 和安全 masker。**
- [ ] **步骤 4：运行测试确认配置与脱敏通过。**

### 任务 2：按 thread/session 追踪 start 与 resume

**文件：**
- 创建：`src/langgraph_sta_recovery/observability/__init__.py`
- 创建：`src/langgraph_sta_recovery/observability/langfuse.py`
- 修改：`src/langgraph_sta_recovery/runtime.py`
- 创建：`tests/test_runtime_observability.py`

- [ ] **步骤 1：用 fake provider 编写失败测试**：scope/config 收到 start/resume 和同一 thread id，inspect 不追踪。
- [ ] **步骤 2：运行测试确认 runtime 不支持 provider。**
- [ ] **步骤 3：实现 provider 协议、Langfuse callback/config/scope 和 runtime 注入。**
- [ ] **步骤 4：运行 runtime 与 Langfuse 单元测试。**

### 任务 3：常驻服务生命周期和状态接口

**文件：**
- 修改：`src/langgraph_sta_recovery/api.py`
- 修改：`tests/test_api.py`

- [ ] **步骤 1：编写失败测试**：安全状态接口和 lifespan close/flush 契约。
- [ ] **步骤 2：运行测试确认路由/装配缺失。**
- [ ] **步骤 3：在 lifespan 创建 provider、注入 runtime、退出时 close。**
- [ ] **步骤 4：运行 API 测试确认通过。**

### 任务 4：自托管和业务验收文档

**文件：**
- 修改：`README.md`
- 创建：`deploy/langfuse/README.md`
- 创建：`docs/observability-platform-evaluation.md`

- [ ] **步骤 1：记录官方平台事实对比及选择 Langfuse 的原因。**
- [ ] **步骤 2：写入官方 Docker Compose 引用、project/key 创建、应用配置和关闭流程。**
- [ ] **步骤 3：写入飞书触发、按 session 查看 Agent Graph 和中断恢复验收清单。**
- [ ] **步骤 4：扫描文档，确认无真实凭据、连接串和本机绝对路径。**

### 任务 5：完整验证和提交

- [ ] **步骤 1：运行 `pytest -q -p no:cacheprovider`，预期 0 failure。**
- [ ] **步骤 2：运行 `ruff check .` 与 `git diff --check`，预期 exit 0。**
- [ ] **步骤 3：检查依赖锁、变更范围和敏感信息扫描。**
- [ ] **步骤 4：提交到 `codex/observability-langfuse`。**
