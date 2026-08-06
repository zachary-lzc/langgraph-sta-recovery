# 领星只读适配器修复实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 让领星只读适配器兼容真实 `code=0` 响应，按 STA 名称日期缩小查询窗口并完整翻页，再按领星返回值依次解析和验证唯一包装组。

**架构：** 保持现有 `LingxingGatewayClient` 对外 Port 不变，在 Adapter 内新增日期窗口、分页和包装组链路私有方法。生产客户端禁用环境代理；测试继续注入 `httpx.MockTransport`，不读取 `.env`、不访问真实网络。

**技术栈：** Python 3.11+、HTTPX、pytest、Ruff、uv。

---

## 文件结构

- 修改：`src/langgraph_sta_recovery/adapters/lingxing.py`——真实成功语义、日期窗口、完整分页、包装组顺序和代理隔离。
- 修改：`tests/test_lingxing_adapter.py`——使用真实 `code=0` 响应结构覆盖全部新行为。

### 任务 1：真实响应语义与代理隔离

**文件：**
- 修改：`tests/test_lingxing_adapter.py`
- 修改：`src/langgraph_sta_recovery/adapters/lingxing.py`

- [ ] **步骤 1：编写 `code=0` 与真实错误消息失败测试**

在 `tests/test_lingxing_adapter.py` 增加：

```python
def test_code_zero_is_success() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "code": 0,
                "message": "操作成功",
                "data": {"shipmentList": [{"shipmentId": "SHIP-1"}]},
            },
        )

    client = make_client(handler)
    assert client.list_shipment_ids(sid=1001, inbound_plan_id="new-id") == {
        "SHIP-1"
    }


def test_business_error_prefers_msg() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"code": 403, "msg": "非法请求", "message": "ok", "data": None},
        )

    client = make_client(handler)
    with pytest.raises(LingxingGatewayError, match="非法请求"):
        client.list_shipment_ids(sid=1001, inbound_plan_id="bad-id")
```

- [ ] **步骤 2：运行测试确认按预期失败**

运行：

```bash
.venv/bin/pytest tests/test_lingxing_adapter.py::test_code_zero_is_success tests/test_lingxing_adapter.py::test_business_error_prefers_msg -q
```

预期：两个测试失败；现有 `_post()` 不认可 `code=0`，并且错误文本未优先读取 `msg`。

- [ ] **步骤 3：实现最小真实响应判断**

将 `_post()` 成功条件改为：

```python
code_success = body.get("code") in (0, "0")
legacy_success = any(
    body.get(key) is True for key in ("isSuccess", "is_success", "success")
)
if not code_success and not legacy_success:
    message = body.get("msg") or body.get("message") or "Lingxing request failed"
    raise LingxingGatewayError(str(message))
```

- [ ] **步骤 4：编写并验证默认客户端禁用环境代理测试**

使用 monkeypatch 替换 `httpx.Client`，捕获构造参数并断言：

```python
def test_owned_http_client_ignores_environment_proxy(monkeypatch) -> None:
    captured = {}
    real_client = httpx.Client(transport=httpx.MockTransport(lambda request: None))

    def factory(**kwargs):
        captured.update(kwargs)
        return real_client

    monkeypatch.setattr(lingxing_module.httpx, "Client", factory)
    client = LingxingGatewayClient(base_url="http://lingxing.test")

    assert captured["trust_env"] is False
    client.close()
```

先运行该测试确认因缺少 `trust_env=False` 失败，再在生产构造函数中改为：

```python
self._client = http_client or httpx.Client(
    headers=headers,
    timeout=30.0,
    trust_env=False,
)
```

- [ ] **步骤 5：验证任务 1 并提交**

运行：

```bash
.venv/bin/pytest tests/test_lingxing_adapter.py -q
.venv/bin/ruff check src/langgraph_sta_recovery/adapters/lingxing.py tests/test_lingxing_adapter.py
```

预期：全部通过。

提交：

```bash
git add src/langgraph_sta_recovery/adapters/lingxing.py tests/test_lingxing_adapter.py
git commit -m "fix: accept real Lingxing gateway responses"
```

### 任务 2：日期优先窗口、90 天回退和完整翻页

**文件：**
- 修改：`tests/test_lingxing_adapter.py`
- 修改：`src/langgraph_sta_recovery/adapters/lingxing.py`

- [ ] **步骤 1：编写日期窗口和翻页失败测试**

让 `make_client()` 支持固定当天日期：

```python
def make_client(handler, *, today=date(2026, 8, 6)) -> LingxingGatewayClient:
    return LingxingGatewayClient(
        base_url="http://lingxing.test",
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        today_provider=lambda: today,
    )
```

新增一个测试：第一页断言 `dateBegin == "2026-05-26"`、`dateEnd == "2026-06-01"`、`dateType == 1`、`page_size == 50`，返回 `total=51`；第二页只改变 `page=2` 并返回目标 STA。包装组 Mock 使用任务 3 将实现的顺序。

```python
assert page_payloads[0]["page"] == 1
assert page_payloads[1]["page"] == 2
assert {
    key: value for key, value in page_payloads[0].items() if key != "page"
} == {
    key: value for key, value in page_payloads[1].items() if key != "page"
}
```

- [ ] **步骤 2：运行测试确认失败原因是日期参数和翻页缺失**

运行：

```bash
.venv/bin/pytest tests/test_lingxing_adapter.py::test_name_date_window_reads_every_page -q
```

预期：失败，因为构造函数尚无 `today_provider`，分页请求也没有真实日期字段。

- [ ] **步骤 3：实现日期解析与查询窗口**

增加：

```python
_STA_DATE_PATTERN = re.compile(r"^[A-Za-z]+(?P<date>\d{6})")


def _parse_sta_date(name: str) -> date | None:
    match = _STA_DATE_PATTERN.match(name)
    if not match:
        return None
    try:
        return datetime.strptime(match.group("date"), "%y%m%d").date()
    except ValueError:
        return None
```

构造函数增加：

```python
today_provider: Callable[[], date] = date.today
```

窗口规则：解析成功时先返回 `(parsed - 3 days, parsed + 3 days)`，并追加 `(today - 90 days, today)` 作为未命中回退；解析失败时只返回最近 90 天窗口。重复窗口去重。

- [ ] **步骤 4：实现按 total 计算完整页数**

新增私有方法 `_find_exact_plan_records()`：

```python
first = self._post(self.PAGE_PATH, payload_for(page=1))
total = int(first.get("total") or 0)
page_count = max(1, math.ceil(total / 50))
records = list(first.get("records") or [])
for page in range(2, page_count + 1):
    data = self._post(self.PAGE_PATH, payload_for(page=page))
    records.extend(data.get("records") or [])
```

按 `planName` 精确筛选，并以 `inboundPlanId` 去重。一个窗口无结果时进入下一个窗口；多个不同 ID 时抛出 `AmbiguousNewStaError`。

- [ ] **步骤 5：补充 90 天回退、无需翻页和跨页冲突测试**

增加以下四个独立测试，全部只使用 `MockTransport`：

- `test_missing_name_date_uses_recent_ninety_days`：输入 `NEW-STA`，固定当天为 `2026-08-06`，断言唯一分页请求使用 `dateBegin=2026-05-08`、`dateEnd=2026-08-06`。
- `test_week_window_miss_falls_back_to_ninety_days`：输入 `RP260529009-NEW`，第一次返回 `total=0`，第二次返回精确记录；断言两次窗口依次为 `2026-05-26..2026-06-01` 和 `2026-05-08..2026-08-06`。
- `test_total_at_most_fifty_does_not_fetch_page_two`：第一页返回 `total=50` 和唯一精确记录，断言分页路径只调用一次。
- `test_distinct_exact_ids_across_pages_are_ambiguous`：第一页和第二页分别返回同名的 `ID-1`、`ID-2`，断言抛出 `AmbiguousNewStaError`；另在日期窗口测试中让两页都返回 `ID-1`，断言去重后正常继续。

- [ ] **步骤 6：验证任务 2 并提交**

运行：

```bash
.venv/bin/pytest tests/test_lingxing_adapter.py -q
.venv/bin/ruff check src/langgraph_sta_recovery/adapters/lingxing.py tests/test_lingxing_adapter.py
```

预期：全部通过。

提交：

```bash
git add src/langgraph_sta_recovery/adapters/lingxing.py tests/test_lingxing_adapter.py
git commit -m "fix: paginate Lingxing STA date windows"
```

### 任务 3：以领星返回值驱动包装组顺序

**文件：**
- 修改：`tests/test_lingxing_adapter.py`
- 修改：`src/langgraph_sta_recovery/adapters/lingxing.py`

- [ ] **步骤 1：编写包装组请求顺序失败测试**

Mock 按顺序只接受：

```text
/inbound-plan/page
/inbound-packing/listPackingGroupItems
/inbound-plan/listInboundPlanGroupPacking
```

第二个响应：

```python
{"code": 0, "data": {"packingGroupList": [{"packingGroupId": "GROUP-1"}]}}
```

第三个请求必须包含：

```python
{
    "sid": 1001,
    "inboundPlanId": "new-id",
    "packingGroupIdList": ["GROUP-1"],
}
```

第三个响应仍返回唯一 `GROUP-1`，最终 `NewStaContext.packing_group_id == "GROUP-1"`。

- [ ] **步骤 2：运行测试确认现有代码跳过了包装组发现接口**

运行：

```bash
.venv/bin/pytest tests/test_lingxing_adapter.py::test_packing_group_is_discovered_then_verified -q
```

预期：失败，当前代码直接调用 `listInboundPlanGroupPacking` 且没有 `packingGroupIdList`。

- [ ] **步骤 3：实现两阶段包装组解析**

增加：

```python
PACKING_ITEMS_PATH = (
    "/lingxing/amzStaServer/openapi/inbound-packing/listPackingGroupItems"
)
```

先调用 `PACKING_ITEMS_PATH` 并要求唯一组；再把该 ID 放入 `packingGroupIdList` 调用 `PACKING_PATH`。验证第二次响应恰好一组且 ID 相同，否则抛出 `InvalidPackingGroupError`。

- [ ] **步骤 4：编写包装组安全边界测试**

增加三个独立测试：

- `test_zero_discovered_packing_groups_are_rejected`：`listPackingGroupItems` 返回空列表，断言 `InvalidPackingGroupError` 包含 `got 0`。
- `test_multiple_discovered_packing_groups_are_rejected`：返回 `GROUP-1`、`GROUP-2`，断言 `InvalidPackingGroupError` 包含 `got 2`，并确认没有调用后续装箱接口。
- `test_verified_packing_group_must_match_discovered_id`：发现接口返回 `GROUP-1`，装箱接口返回 `GROUP-2`，断言 `InvalidPackingGroupError` 包含两个 ID。

- [ ] **步骤 5：验证任务 3、完整回归并提交**

运行：

```bash
.venv/bin/pytest -q
.venv/bin/ruff check .
.venv/bin/ruff format --check .
```

预期：全部测试、静态检查和格式检查通过。

提交：

```bash
git add src/langgraph_sta_recovery/adapters/lingxing.py tests/test_lingxing_adapter.py
git commit -m "fix: follow Lingxing packing group responses"
```

### 任务 4：只读真实冒烟测试与交付检查

**文件：**
- 不修改生产文件。

- [ ] **步骤 1：确认安全边界**

运行：

```bash
git diff --check
git status --short
rg -n "setPackingInformation|updateShipmentPacking|generatePlacementOptions|confirmPlacementOption" src tests
```

预期：工作区干净；本次 Adapter 不引用任何领星写接口。

- [ ] **步骤 2：使用用户已授权的旧 STA 做一次只读真实冒烟测试**

只调用更新后的：

```python
client.find_new_sta_by_exact_name(
    sid=6705,
    inbound_plan_name="RP260529009-YEUS-0529海运慢-410",
)
```

预期：返回唯一 `inboundPlanId`、唯一 `packingGroupId` 和状态；不调用数据库写入或领星修改接口。

- [ ] **步骤 3：最终验证**

重新运行：

```bash
.venv/bin/pytest -q
.venv/bin/ruff check .
.venv/bin/ruff format --check .
git status --short --branch
```

记录测试数量、真实只读返回摘要和最终提交 SHA；除非用户再次明确要求，否则不推送远端。
