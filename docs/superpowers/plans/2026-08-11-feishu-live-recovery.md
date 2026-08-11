# 飞书真实 STA 恢复与受控进度检查实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框语法跟踪进度。

**目标：** 仅允许明确放行的 LangGraph 案件执行真实 MySQL 修复，并通过飞书卡片受控推进上传、shipment 匹配和配送 Pulsar 流程。

**架构：** MySQL 业务库保存业务修改和幂等执行记录，SQLite 保存 checkpoint 与飞书会话。Python API 同时校验全局写入开关、thread_id 允许列表、方案版本和快照哈希；飞书卡片增加仅适用于 upload_wait 与 delivery_wait 的 check 动作。真实事务复验后发布上传消息，shipment 匹配后发布配送消息，所有阶段更新原飞书卡片。

**技术栈：** Python 3.12、LangGraph、FastAPI、Pydantic Settings、SQLAlchemy、Pulsar Client、Java 8、Spring Boot、JUnit 5、Mockito、飞书卡片 Schema V2。

---

## 文件职责

Python 仓库：

- src/langgraph_sta_recovery/config.py：解析真实写入案件允许列表。
- src/langgraph_sta_recovery/api.py：把允许列表注入会话服务。
- src/langgraph_sta_recovery/conversation/models.py：声明 check 动作。
- src/langgraph_sta_recovery/conversation/render.py：渲染等待按钮和安全进度摘要。
- src/langgraph_sta_recovery/conversation/service.py：校验允许列表并约束 check 恢复。
- src/langgraph_sta_recovery/nodes/recovery.py：把 Pulsar 发布异常收敛为人工中断。
- src/langgraph_sta_recovery/graph.py：让发布 Node 通过 Command 决定成功或人工路径。
- tests/test_runtime_and_cli.py、tests/test_conversation_models.py、tests/test_conversation_service.py、tests/test_graph_recovery.py：回归测试。
- .env.example、README.md：安全配置和运行手册。

Java 仓库：

- EventStaRecoveryActionHandler.java：允许 check 动作。
- StaRecoveryFeishuService.java：展示上传、匹配、配送状态。
- 对应 JUnit 测试：动作白名单、V2 callback 和状态展示。

## 任务 0：固化当前已验证修复

- [ ] 验证 Python 当前上下文修复。

~~~bash
.venv/bin/pytest -q tests/test_conversation_intake.py tests/test_conversation_service.py -p no:cacheprovider
.venv/bin/ruff check src/langgraph_sta_recovery/conversation tests/test_conversation_intake.py tests/test_conversation_service.py
git diff --check
~~~

预期：测试全部通过，ruff 与 whitespace 检查退出码为 0。

- [ ] 仅提交 Python 上下文修复。

~~~bash
git add src/langgraph_sta_recovery/conversation/intake.py src/langgraph_sta_recovery/conversation/service.py tests/test_conversation_intake.py tests/test_conversation_service.py
git commit -m "fix: preserve incremental STA conversation context"
~~~

- [ ] 在 Java 仓库验证并提交飞书 V2 按钮修复。

~~~bash
mvn -pl yipeng-feishu-app -Dtest=StaRecoveryFeishuServiceTest test
git diff --check
git add yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuServiceTest.java
git commit -m "fix: render STA actions with Feishu card v2"
~~~

预期：测试通过，提交不包含已有 .DS_Store。

## 任务 1：增加按案件限制的真实写入安全门

**修改：** config.py、api.py、conversation/service.py  
**测试：** test_runtime_and_cli.py、test_conversation_service.py

- [ ] 编写失败的配置测试。

~~~python
def test_live_write_thread_allowlist_is_trimmed_and_deduplicated(tmp_path: Path) -> None:
    settings = RuntimeSettings(
        _env_file=None,
        **settings_values(tmp_path),
        live_write_allowed_thread_ids=" EX-1,EX-2,EX-1 ",
    )
    assert settings.live_write_allowed_threads == frozenset({"EX-1", "EX-2"})
~~~

- [ ] 编写失败的批准范围测试：全局写入开启但 EX-1 不在集合时返回 blocked 且 runtime.resumes 为空；EX-1 在集合时只恢复一次，payload 必须等于 action=approve、comment 为空、approved_by=user-1。

- [ ] 运行测试，确认因配置属性和构造参数不存在而失败。

~~~bash
.venv/bin/pytest -q tests/test_runtime_and_cli.py tests/test_conversation_service.py -k "allowlist or allowlisted" -p no:cacheprovider
~~~

- [ ] 实现配置解析。

~~~python
live_write_allowed_thread_ids: str = ""

@property
def live_write_allowed_threads(self) -> frozenset[str]:
    return frozenset(
        item.strip()
        for item in self.live_write_allowed_thread_ids.split(",")
        if item.strip()
    )
~~~

- [ ] RecoveryConversationService 构造函数增加 live_write_allowed_threads，默认空集合。批准必须同时满足全局开关和 thread_id 在集合中，否则返回“当前案件未获得真实数据库写入授权，本次批准未执行”，且不得恢复 Graph。api._real_lifespan 注入 settings.live_write_allowed_threads。

- [ ] 运行目标测试、ruff、diff-check 并提交。

~~~bash
.venv/bin/pytest -q tests/test_runtime_and_cli.py tests/test_conversation_service.py -p no:cacheprovider
.venv/bin/ruff check src/langgraph_sta_recovery/config.py src/langgraph_sta_recovery/api.py src/langgraph_sta_recovery/conversation/service.py tests/test_runtime_and_cli.py tests/test_conversation_service.py
git diff --check
git add src/langgraph_sta_recovery/config.py src/langgraph_sta_recovery/api.py src/langgraph_sta_recovery/conversation/service.py tests/test_runtime_and_cli.py tests/test_conversation_service.py
git commit -m "feat: restrict live STA writes by thread"
~~~

## 任务 2：通过飞书动作恢复上传和配送等待

**修改：** conversation/models.py、conversation/render.py、conversation/service.py  
**测试：** test_conversation_models.py、test_conversation_service.py

- [ ] 编写失败测试：ConversationAction 接受 check；upload_wait 和 delivery_wait 只渲染一个 check 按钮；安全摘要包含 upload_status、matching_status、matched_box_count、expected_box_count、delivery_status 和两个 message id。

- [ ] 编写服务测试。

~~~python
def test_check_resumes_only_upload_or_delivery_wait(components) -> None:
    service, runtime, _ = components
    runtime.states["EX-1"] = upload_wait_result()
    service.handle_action("EX-1", action("evt-check", "check"))
    assert runtime.resumes == [("EX-1", {"action": "check"})]
~~~

另一个测试把状态设为 approval_result，断言抛出 ConversationConflictError 且 runtime.resumes 为空。

- [ ] 运行测试，确认 check 尚未进入 Literal 且等待卡片没有动作。

~~~bash
.venv/bin/pytest -q tests/test_conversation_models.py tests/test_conversation_service.py -k check -p no:cacheprovider
~~~

- [ ] 在 ConversationActionName 增加 check。等待阶段渲染 ResponseAction(id="check", label="检查进度", style="primary")。_apply_action 只在 interrupt kind 为 upload_wait 或 delivery_wait 时把 payload 设置为 {"action": "check"}，其他阶段返回冲突。

- [ ] 运行测试、ruff、diff-check 并提交。

~~~bash
.venv/bin/pytest -q tests/test_conversation_models.py tests/test_conversation_service.py -p no:cacheprovider
.venv/bin/ruff check src/langgraph_sta_recovery/conversation tests/test_conversation_models.py tests/test_conversation_service.py
git diff --check
git add src/langgraph_sta_recovery/conversation tests/test_conversation_models.py tests/test_conversation_service.py
git commit -m "feat: resume STA waits from conversation actions"
~~~

## 任务 3：把 Pulsar 发布失败收敛到人工处理

**修改：** nodes/recovery.py、graph.py、tests/conftest.py、tests/test_graph_recovery.py

- [ ] FakePublisher 增加 fail_upload 和 fail_delivery。开启时分别抛出 ConnectionError("upload broker unavailable") 和 ConnectionError("delivery broker unavailable")。

- [ ] 编写失败测试：上传发布失败后 Graph 返回 manual_intervention，reason_code=upload_publish_failed，修复事务只执行一次；配送发布失败返回 delivery_publish_failed 且不进入 delivery_wait。

- [ ] 运行测试，确认当前实现会向调用方传播异常。

~~~bash
.venv/bin/pytest -q tests/test_graph_recovery.py -k publish_failure -p no:cacheprovider
~~~

- [ ] trigger_upload_recovery 和 trigger_delivery_recovery 改为返回 Command。成功时 goto 对应 wait Node；失败时仅保存异常类型，不保存连接地址或凭据，并 goto request_manual_intervention。

上传失败更新：

~~~python
{
    "workflow_stage": WorkflowStage.MANUAL.value,
    "manual_reason_code": "upload_publish_failed",
    "pending_question": "数据库修复已提交，但装箱上传消息发布失败，需要人工补偿。",
    "error": type(exc).__name__,
}
~~~

配送使用 delivery_publish_failed。删除 graph.py 中两个发布 Node 到等待 Node 的固定 Edge，避免与 Command 双重调度。

- [ ] 运行 Graph 测试、ruff、diff-check 并提交。

~~~bash
.venv/bin/pytest -q tests/test_graph_recovery.py tests/test_graph_approval.py -p no:cacheprovider
.venv/bin/ruff check src/langgraph_sta_recovery/nodes/recovery.py src/langgraph_sta_recovery/graph.py tests/conftest.py tests/test_graph_recovery.py
git diff --check
git add src/langgraph_sta_recovery/nodes/recovery.py src/langgraph_sta_recovery/graph.py tests/conftest.py tests/test_graph_recovery.py
git commit -m "fix: pause safely when STA event publishing fails"
~~~

## 任务 4：让 Java 飞书卡片支持进度检查

**修改：** EventStaRecoveryActionHandler.java、StaRecoveryFeishuService.java 及对应测试。

- [ ] 编写失败测试：check 被 Handler 转发，operator 必须取 task.senderOpenId；upload_wait 卡片包含上传状态、匹配状态、箱数和 operation=check，同时不包含 tag=action。

- [ ] 运行测试确认失败。

~~~bash
mvn -pl yipeng-feishu-app -Dtest=EventStaRecoveryActionHandlerTest,StaRecoveryFeishuServiceTest test
~~~

- [ ] 把 check 加入 ALLOWED_OPERATIONS。在 buildMarkdown 通过 appendLine 增加上传状态、匹配状态、已匹配箱数、预期箱数和配送状态。按钮继续使用 V2 behaviors.type=callback。

- [ ] 运行 Java 全量测试、diff-check 并提交。

~~~bash
mvn -pl yipeng-feishu-app test
git diff --check
git add yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/handler/EventStaRecoveryActionHandler.java yipeng-feishu-app/src/main/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuService.java yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/handler/EventStaRecoveryActionHandlerTest.java yipeng-feishu-app/src/test/java/com/kp/framework/gateway/modules/feishu/service/StaRecoveryFeishuServiceTest.java
git commit -m "feat: check STA recovery progress from Feishu"
~~~

## 任务 5：配置文档与完整验证

- [ ] .env.example 增加空值 LIVE_WRITE_ALLOWED_THREAD_IDS=。README 明确全局开关与案件允许列表必须同时满足，check 只接受两个等待 interrupt，验收后必须清空允许列表并关闭全局开关。

- [ ] 运行 Python 全量验证。

~~~bash
.venv/bin/pytest -q -p no:cacheprovider
.venv/bin/ruff check .
.venv/bin/ruff format --check .
git diff --check
~~~

- [ ] 运行 Java 全量验证。

~~~bash
mvn -pl yipeng-feishu-app test
git diff --check
~~~

- [ ] 更新设计状态并提交 Python 文档。

~~~bash
git add .env.example README.md docs/superpowers/specs/2026-08-11-feishu-live-recovery-design.md
git commit -m "docs: document controlled live STA execution"
~~~

## 任务 6：真实执行门禁与飞书验收

**由用户执行的 MySQL SQL：**

~~~sql
CREATE TABLE IF NOT EXISTS langgraph_sta_recovery_execution (
    idempotency_key VARCHAR(191) PRIMARY KEY,
    exception_id VARCHAR(64) NOT NULL,
    proposal_version INT NOT NULL,
    snapshot_hash CHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    result_json JSON NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
~~~

- [ ] 用户执行后，只读查询 information_schema.TABLES，确认当前 DATABASE() 中恰好存在该表。

- [ ] 重新运行只读业务快照和 Pulsar 元数据预检。执行记录必须不存在，波次仍指向旧 STA，计划商品和箱子数量必须与审批卡一致；任何差异都停止并重建方案。

- [ ] 在未提交 .env 中临时设置 ALLOW_DATABASE_WRITES=true，并且 LIVE_WRITE_ALLOWED_THREAD_IDS 只包含已批准目标 thread_id。不得加入其他案件。

- [ ] 重启 Python API 和 Java 飞书服务，确认 Python /health 与 Java 回调正常。

- [ ] 业务人员发送“继续”获得新审批卡，核对方案版本、快照哈希和影响数量后点击批准。预期卡片进入 upload_wait；MySQL 幂等记录恰好一行；上传 Topic 返回一个 message id。

- [ ] 在 upload_wait 点击“检查进度”。未匹配时仍等待；匹配成功时发布配送消息并进入 delivery_wait。在 delivery_wait 继续检查，直至 completed 或稳定人工中断。

- [ ] 只读核对业务行、箱子标志、幂等执行记录和 checkpoint。随后恢复 ALLOW_DATABASE_WRITES=false、LIVE_WRITE_ALLOWED_THREAD_IDS=，重启 Python 并验证批准再次被安全门阻止。

不得在建表和只读复核完成前批准，不得用命令行绕过飞书方案绑定，不得在验收后保留真实写入窗口。

