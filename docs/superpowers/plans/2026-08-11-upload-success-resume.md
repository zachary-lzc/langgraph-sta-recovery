# STA 装箱成功自动续跑实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 正确解释 `sta_wave.error_msg` 中的成功状态，使 LangGraph 在新 STA shipment 与箱子映射验证通过后自动发布配送消息。

**架构：** 只修改 MySQL 查询适配器的状态翻译边界，不改 Graph 路由和 Java 消费链。Repository 将明确成功值映射为 `SUCCEEDED`，Graph 继续复用已有的 `check_new_fba_matching → trigger_delivery_recovery → delivery_wait` 路径。

**技术栈：** Python 3.12、SQLAlchemy、LangGraph、pytest、Ruff、MySQL 8、Apache Pulsar

---

## 文件结构

- 修改 `tests/test_mysql_repository.py`：覆盖成功、等待和失败三类数据库状态翻译。
- 修改 `src/langgraph_sta_recovery/adapters/mysql.py`：实现 `error_msg` 的标准化与确定性状态映射。
- 不修改 `src/langgraph_sta_recovery/graph.py`：现有 Graph 已具备上传成功后自动检查 shipment、触发配送并等待结果的路由。
- 不修改 Java：Java 继续消费 `upload_sta_delivery`，负责生成运输列表、配送日期和确认配送。

### 任务 1：用失败测试固定上传状态语义

**文件：**
- 修改：`tests/test_mysql_repository.py`
- 测试：`tests/test_mysql_repository.py`

- [ ] **步骤 1：为明确成功值编写参数化测试**

```python
@pytest.mark.parametrize("stored_status", ["success", " SUCCESS ", "succeeded", "completed"])
def test_load_upload_progress_recognizes_success_status(
    engine,
    repository,
    stored_status,
) -> None:
    with engine.begin() as connection:
        connection.execute(
            text("UPDATE sta_wave SET error_msg = :status WHERE wave_picking_no = 'WP-1'"),
            {"status": stored_status},
        )

    progress = repository.load_upload_progress(
        tenant_id="test",
        wave_picking_no="WP-1",
        new_inbound_plan_id="new-id",
        baseline_task_id="old-task",
    )

    assert progress.status is ProgressStatus.SUCCEEDED
    assert progress.task_id == "old-task"
    assert progress.error is None
```

- [ ] **步骤 2：运行成功值测试并确认红灯**

运行：

```bash
.venv/bin/pytest -q -p no:cacheprovider tests/test_mysql_repository.py::test_load_upload_progress_recognizes_success_status
```

预期：FAIL；当前实现返回 `ProgressStatus.FAILED`。

- [ ] **步骤 3：为等待和真实错误编写边界测试**

```python
def test_load_upload_progress_without_error_stays_pending(repository) -> None:
    progress = repository.load_upload_progress(
        tenant_id="test",
        wave_picking_no="WP-1",
        new_inbound_plan_id="new-id",
        baseline_task_id="old-task",
    )
    assert progress.status is ProgressStatus.PENDING


def test_load_upload_progress_preserves_real_failure(engine, repository) -> None:
    with engine.begin() as connection:
        connection.execute(
            text("UPDATE sta_wave SET error_msg = 'packing rejected' WHERE wave_picking_no = 'WP-1'")
        )

    progress = repository.load_upload_progress(
        tenant_id="test",
        wave_picking_no="WP-1",
        new_inbound_plan_id="new-id",
        baseline_task_id="old-task",
    )

    assert progress.status is ProgressStatus.FAILED
    assert progress.error == "packing rejected"
```

- [ ] **步骤 4：运行边界测试并记录基线**

运行：

```bash
.venv/bin/pytest -q -p no:cacheprovider \
  tests/test_mysql_repository.py::test_load_upload_progress_without_error_stays_pending \
  tests/test_mysql_repository.py::test_load_upload_progress_preserves_real_failure
```

预期：两个测试通过，证明待修改范围只影响明确成功值。

### 任务 2：实现最小状态映射并验证自动路由

**文件：**
- 修改：`src/langgraph_sta_recovery/adapters/mysql.py:304-315`
- 测试：`tests/test_mysql_repository.py`
- 回归测试：`tests/test_graph_recovery.py`

- [ ] **步骤 1：实现明确成功值映射**

将当前“任意非空值即失败”替换为：

```python
error = str(row["error_msg"] or "").strip()
task_id = row["task_id"]
if error.lower() in {"success", "succeeded", "completed"}:
    return UploadProgress(status=ProgressStatus.SUCCEEDED, task_id=task_id)
if error:
    return UploadProgress(
        status=ProgressStatus.FAILED,
        task_id=task_id,
        error=error,
    )
return UploadProgress(status=ProgressStatus.PENDING, task_id=task_id)
```

- [ ] **步骤 2：运行 Repository 测试并确认绿灯**

运行：

```bash
.venv/bin/pytest -q -p no:cacheprovider tests/test_mysql_repository.py
```

预期：全部通过。

- [ ] **步骤 3：验证既有 Graph 自动续跑合同**

运行：

```bash
.venv/bin/pytest -q -p no:cacheprovider \
  tests/test_graph_recovery.py::test_upload_resume_triggers_delivery_then_completes \
  tests/test_graph_recovery.py::test_old_non_empty_fba_mapping_does_not_count_as_new_match
```

预期：全部通过；上传成功且新 shipment 匹配时进入 `delivery_wait` 并只发布一条配送消息，旧映射不匹配时继续等待。

- [ ] **步骤 4：执行完整验证**

运行：

```bash
.venv/bin/pytest -q -p no:cacheprovider
.venv/bin/ruff check .
.venv/bin/ruff format --check \
  src/langgraph_sta_recovery/adapters/mysql.py \
  tests/test_mysql_repository.py
git diff --check
```

预期：pytest、Ruff 和 diff 检查全部通过。

- [ ] **步骤 5：提交代码**

```bash
git add src/langgraph_sta_recovery/adapters/mysql.py tests/test_mysql_repository.py
git commit -m "fix: resume STA recovery after packing success"
```

### 任务 3：恢复真实案件并核验配送链

**文件：**
- 不修改代码；使用现有 `.env` 案件白名单和持久化 checkpoint。

- [ ] **步骤 1：重启 Python 服务加载修复**

停止旧 `sta-recovery serve` 进程后重新运行：

```bash
.venv/bin/sta-recovery serve
```

预期：`GET /health` 返回 `{"status":"ok","checkpoint":"available"}`，案件仍为 `upload_wait`。

- [ ] **步骤 2：再次执行只读业务基线检查**

确认：

- 幂等执行记录仍只有 1 条，状态为 `applied`；
- 42 条商品均指向新 STA；
- 新 STA 返回 5 个 shipment；
- 10 个箱子的 shipment 映射全部属于这 5 个 shipment；
- `update_weight_flag` 当前仍为 0。

- [ ] **步骤 3：通过飞书“检查进度”恢复同一 thread**

Java 必须重启并加载包含 `check` 的提交 `058496a`。用户在当前案件卡片点击“检查进度”。

预期：Python 收到 `POST /api/v1/cases/EX-20260811-090834-293DBE/actions`；Graph 不再发布 `sta_upload_packing`，而是发布一次 `upload_sta_delivery` 并进入 `delivery_wait`。

- [ ] **步骤 4：核验 Java 后续流程与最终状态**

确认 Java 日志依次出现：

```text
提交货件配送服务(前置准备)
生成运输列表响应
生成配送日期列表
前置准备完成，发送配送服务确认消息成功
```

配送完成后再次点击“检查进度”。预期 10 个箱子的 `update_weight_flag=1`，Graph 进入 `completed`，终止原因为 `sta_recovery_completed`。

- [ ] **步骤 5：关闭真实写入权限**

将 `.env` 恢复为：

```dotenv
ALLOW_DATABASE_WRITES=false
LIVE_WRITE_ALLOWED_THREAD_IDS=
```

重启 Python 服务并确认健康检查通过。
