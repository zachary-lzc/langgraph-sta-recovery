# STA 整体迁移模式实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 让本地演练系统正确处理“仓库已完成作业、无目标 SKU、只迁移整个 STA 映射”的异常，不再伪造 SKU 删除方案。

**架构：** 在输入、LangGraph State 和确定性修复计划中显式传递 `repair_mode` 与 `warehouse_operation_status`。`full_sta_migration` 允许空目标 SKU，计划保留并迁移全部商品、重置全部箱子且不删除商品、拣货明细或箱子；`remove_skus` 保留现有行为。未作业案件退出恢复流程，状态不明案件进入人工处理。

**技术栈：** Python 3.12、Pydantic 2、LangGraph、pytest、ruff。

---

### 任务 1：用失败测试固定整体迁移输入契约

**文件：**
- 修改：`tests/test_simulation_intake.py`
- 修改：`tests/test_planning.py`

- [x] **步骤 1：编写失败的输入测试**

```python
def test_issue_parser_recognizes_completed_full_sta_migration() -> None:
    parser = ZhipuIssueParser(StubJsonModel({...}))
    draft = parser.parse("旧 STA 到新 STA，无 SKU 整体替换，已经拣货完成")
    confirmed = draft.to_confirmed()
    assert confirmed.repair_mode is RepairMode.FULL_STA_MIGRATION
    assert confirmed.warehouse_operation_status is WarehouseOperationStatus.COMPLETED
    assert confirmed.target_skus == ()
```

- [x] **步骤 2：编写失败的计划测试**

```python
def test_full_sta_migration_deletes_nothing_and_migrates_everything() -> None:
    snapshot = sample_snapshot().model_copy(
        update={"target_products": (), "target_details": (), "empty_box_ids": ()}
    )
    plan = build_removal_plan(..., repair_mode=RepairMode.FULL_STA_MIGRATION, target_skus=())
    assert plan.delete_product_ids == ()
    assert plan.delete_detail_ids == ()
    assert plan.delete_empty_box_ids == ()
    assert plan.retained_product_ids == (101, 102)
    assert plan.reset_box_ids == (301, 302)
```

- [x] **步骤 3：运行测试验证因缺少枚举和字段而失败**

运行：`.venv/bin/pytest tests/test_simulation_intake.py tests/test_planning.py -q`

预期：测试收集或断言失败，原因是整体迁移输入契约尚不存在。

### 任务 2：实现显式输入模式

**文件：**
- 修改：`src/langgraph_sta_recovery/schemas.py`
- 修改：`src/langgraph_sta_recovery/simulation/models.py`
- 修改：`src/langgraph_sta_recovery/simulation/intake.py`
- 修改：`src/langgraph_sta_recovery/simulation/console.py`

- [x] **步骤 1：定义枚举与条件校验**

```python
class RepairMode(StrEnum):
    REMOVE_SKUS = "remove_skus"
    FULL_STA_MIGRATION = "full_sta_migration"

class WarehouseOperationStatus(StrEnum):
    COMPLETED = "completed"
    NOT_STARTED = "not_started"
    UNKNOWN = "unknown"
```

`remove_skus` 必须有目标 SKU；`full_sta_migration` 必须没有目标 SKU。

- [x] **步骤 2：让智谱提示词和确定性文本规则提取两个字段**

对“无 SKU、整体替换/整体迁移”确定为 `full_sta_migration`；对“已完成拣货/作业完成”确定为 `completed`。用正则从原始问题补回显式出现但模型漏掉的 STA 名称。

- [x] **步骤 3：更新控制台补充问题和确认输出**

整体迁移不再询问目标 SKU；确认页面显示修复类型和仓库作业状态。

- [x] **步骤 4：运行输入测试确认通过**

运行：`.venv/bin/pytest tests/test_simulation_intake.py tests/test_simulation_console.py -q`

预期：PASS。

### 任务 3：让 LangGraph 生成整体迁移方案

**文件：**
- 修改：`src/langgraph_sta_recovery/state.py`
- 修改：`src/langgraph_sta_recovery/simulation/runner.py`
- 修改：`src/langgraph_sta_recovery/nodes/intake.py`
- 修改：`src/langgraph_sta_recovery/nodes/planning.py`
- 修改：`src/langgraph_sta_recovery/nodes/approval.py`
- 修改：`src/langgraph_sta_recovery/model.py`
- 修改：`src/langgraph_sta_recovery/cli.py`
- 修改：`tests/conftest.py`
- 修改：`tests/test_graph_approval.py`

- [x] **步骤 1：在 State 和入口传递两个显式字段**

所有真实与模拟入口都必须传递 `repair_mode` 和 `warehouse_operation_status`，不得由删除列表反向猜测。

- [x] **步骤 2：按模式校验业务资格**

`full_sta_migration` 要求目标集合为空且至少有一个商品；`remove_skus` 要求请求的 SKU 全部命中且至少保留一个商品。只有 `completed` 可进入方案生成。

- [x] **步骤 3：按模式构建与验证计划**

整体迁移的三个删除 ID 集合为空，全部商品进入 `retained_product_ids`，全部箱子进入 `reset_box_ids`；验证器不再要求至少删除一条商品。

- [x] **步骤 4：在审批载荷和解释提示中明确显示模式**

AI 只能解释确定性列表；无 SKU 时使用“无目标 SKU，整体迁移”，不得生成删除描述。

- [x] **步骤 5：运行图与计划测试确认通过**

运行：`.venv/bin/pytest tests/test_planning.py tests/test_graph_approval.py tests/test_graph_recovery.py -q`

预期：PASS。

### 任务 4：完整回归与质量检查

**文件：**
- 修改：`README.md`（仅当命令参数说明需要同步）

- [x] **步骤 1：运行完整测试**

运行：`.venv/bin/pytest -q`

预期：全部通过。

- [x] **步骤 2：运行静态检查**

运行：`.venv/bin/ruff check .`

预期：无错误。

- [x] **步骤 3：检查差异中没有密钥或真实写操作**

运行：`git diff --check` 与 `git status --short`

预期：仅出现本次代码、测试和计划文档；`.env` 不在差异中。
