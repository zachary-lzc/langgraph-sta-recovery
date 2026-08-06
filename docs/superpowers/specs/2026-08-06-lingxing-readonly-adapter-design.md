# 领星只读适配器修复设计

## 目标

以已经通过真实接口验证的领星响应为契约，修复 STA 查询时间范围、响应成功判断、代理处理和包装组查询顺序。所有自动化测试使用 `httpx.MockTransport`，不访问真实领星；本次不调用任何创建、上传、生成、更新或确认接口。

## 已验证的真实契约

- HTTP 层成功状态为 `200`。
- 业务成功状态为 `code == 0`，响应不一定包含 `isSuccess`。
- 错误信息可能位于 `msg` 或 `message`。
- `inbound-plan/page` 必须包含 `dateBegin`、`dateEnd` 和 `dateType`。
- `listInboundPlanGroupPacking` 必须包含非空 `packingGroupIdList`。
- `listPackingGroupItems` 可以根据 `sid + inboundPlanId` 返回实际包装组。
- 本机环境存在失效代理，默认客户端必须使用 `trust_env=False`。

## STA 日期窗口

### 名称解析

从 STA 名称开头的字母前缀之后读取前 6 位数字，并按 `%y%m%d` 解析。

示例：

```text
RP260529009-YEUS-0529海运慢-410
  └────┘
  260529 → 2026-05-29
```

数字日期不存在或不是合法日期时，视为无法解析，不抛出格式异常。

### 查询顺序

1. 日期解析成功时，第一次查询使用解析日期前后各 3 天，共 7 天。
2. 第一次没有找到精确名称时，回退查询当前日期之前 90 天到当前日期。
3. 日期无法解析时，直接查询最近 90 天。
4. 每个窗口都使用 `dateType = 1`、`page_size = 50`，从 `page = 1` 开始查询。
5. 读取第一页返回的 `total`：`total <= 50` 时结束分页；`total > 50` 时按 `ceil(total / 50)` 依次查询剩余页面。
6. 后续页面必须复用完全相同的日期、名称、SID 和排序条件，只改变 `page`。
7. 汇总全部页面后，只接受 `planName` 完全相同的记录；相同 `inboundPlanId` 的重复记录先去重。
8. 找不到时抛出 `NewStaNotFoundError`；全部页面出现多个不同 `inboundPlanId` 的完全同名记录时抛出 `AmbiguousNewStaError`。

当前日期通过可注入的 `today_provider` 获得，使测试不依赖系统时间；生产默认使用本地当天日期。

## 包装组查询顺序

```text
inbound-plan/page
  → 获得唯一 inboundPlanId
  → inbound-packing/listPackingGroupItems
  → 要求恰好一个 packingGroupId
  → inbound-plan/listInboundPlanGroupPacking
  → 传入 packingGroupIdList=[packingGroupId]
  → 验证返回包装组仍然唯一且 ID 一致
  → 构建 NewStaContext
```

如果领星返回零个或多个包装组，或者两次包装组查询结果不一致，抛出 `InvalidPackingGroupError`，由 LangGraph 转入人工处理。当前版本不自动选择多个包装组，因为业务 State 和修复事务只支持一个 `packing_group_id`。

## 响应处理

`_post()` 按以下顺序判断：

1. HTTP 非 2xx：沿用 `httpx` HTTP 错误。
2. `code == 0`：成功。
3. 兼容旧 Mock 或其他网关包装：`isSuccess == true`、`is_success == true` 或 `success == true` 也视为成功。
4. 其他情况抛出 `LingxingGatewayError`，错误文本依次读取 `msg`、`message`。
5. 成功响应的 `data` 必须是对象，否则视为契约错误。

## 网络行为

- 适配器自行创建 `httpx.Client` 时设置 `trust_env=False`，不读取系统 HTTP/SOCKS 代理。
- 测试注入自有 `http_client` 时保留调用者的客户端生命周期。
- Header 行为不扩大：仅保留 JSON Content-Type，以及显式配置时才加入的可选 Header。

## 测试范围

- 从标准 STA 名称解析日期。
- 非法名称回退最近 90 天。
- 一周窗口未命中后回退 90 天。
- 分页请求包含真实 DTO 字段。
- `total <= 50` 时只请求第一页。
- `total > 50` 时查询全部页面，并且后续页面只改变页码。
- 跨页重复的同一 `inboundPlanId` 被去重，跨页不同 ID 的同名 STA 被判定为冲突。
- `code=0` 被识别为成功，`code=400/403` 保留真实错误信息。
- 包装组严格按 `listPackingGroupItems → listInboundPlanGroupPacking` 顺序调用。
- 第二次请求包含领星返回的 `packingGroupIdList`。
- 零个、多个和前后不一致包装组均拒绝。
- shipment 与 task 状态继续兼容真实 `code=0` 响应。
- 全套测试不读取 `.env`，不访问真实网络。

## 非目标

- 不调用或修改任何上传、生成货件、确认配送、更新装箱接口。
- 不扩展多包装组修复模型。
- 不改变 MySQL、Pulsar、LangGraph State 或数据库事务。
