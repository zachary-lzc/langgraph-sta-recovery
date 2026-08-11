import json
from datetime import date

import httpx
import pytest

from langgraph_sta_recovery.adapters import lingxing as lingxing_module
from langgraph_sta_recovery.adapters.lingxing import (
    AmbiguousNewStaError,
    LingxingGatewayClient,
    LingxingGatewayError,
)
from langgraph_sta_recovery.schemas import ProgressStatus


def make_client(handler, *, today: date | None = None) -> LingxingGatewayClient:
    transport = httpx.MockTransport(handler)
    kwargs = {}
    if today is not None:
        kwargs["today_provider"] = lambda: today
    return LingxingGatewayClient(
        base_url="http://lingxing.test",
        forwarded_for="127.0.0.1",
        auth_token="test-token",
        http_client=httpx.Client(transport=transport),
        **kwargs,
    )


def success(data: dict) -> httpx.Response:
    return httpx.Response(200, json={"code": 0, "message": "操作成功", "data": data})


def test_packing_group_is_discovered_from_group_items() -> None:
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path.endswith("/inbound-plan/page"):
            return success(
                {
                    "total": 1,
                    "records": [
                        {
                            "inboundPlanId": "new-id",
                            "planName": "NEW-STA",
                            "status": "WORKING",
                        }
                    ],
                }
            )
        if request.url.path.endswith("/inbound-packing/listPackingGroupItems"):
            return success(
                {
                    "inboundPlanId": "new-id",
                    "packingGroupList": [{"packingGroupId": "new-group"}],
                }
            )
        raise AssertionError(f"Unexpected path: {request.url.path}")

    client = make_client(handler)

    result = client.find_new_sta_by_exact_name(sid=1001, inbound_plan_name="NEW-STA")

    assert result.inbound_plan_id == "new-id"
    assert result.packing_group_id == "new-group"
    assert paths == [
        "/lingxing/amzStaServer/openapi/inbound-plan/page",
        "/lingxing/amzStaServer/openapi/inbound-packing/listPackingGroupItems",
    ]


def test_new_sta_resolution_does_not_require_existing_shipment_packing() -> None:
    """A recreated STA has a packing group before it has shipment packing results."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/inbound-plan/page"):
            return success(
                {
                    "total": 1,
                    "records": [
                        {
                            "inboundPlanId": "new-id",
                            "planName": "NEW-STA",
                            "status": "ACTIVE",
                            "shipmentList": [],
                        }
                    ],
                }
            )
        if request.url.path.endswith("/inbound-packing/listPackingGroupItems"):
            return success(
                {
                    "inboundPlanId": "new-id",
                    "packingGroupList": [{"packingGroupId": "new-group"}],
                }
            )
        if request.url.path.endswith("/listInboundPlanGroupPacking"):
            return httpx.Response(
                200,
                json={
                    "code": 403,
                    "msg": "包装组不存在或包装组id与任务编号不匹配",
                    "data": None,
                },
            )
        raise AssertionError(f"Unexpected path: {request.url.path}")

    client = make_client(handler)

    result = client.find_new_sta_by_exact_name(sid=1001, inbound_plan_name="NEW-STA")

    assert result.inbound_plan_id == "new-id"
    assert result.packing_group_id == "new-group"


@pytest.mark.parametrize(
    ("groups", "expected_count"),
    [
        ([], 0),
        ([{"packingGroupId": "GROUP-1"}, {"packingGroupId": "GROUP-2"}], 2),
    ],
)
def test_non_unique_discovered_packing_groups_are_rejected(groups, expected_count) -> None:
    packing_verification_called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal packing_verification_called
        if request.url.path.endswith("/inbound-plan/page"):
            return success(
                {
                    "total": 1,
                    "records": [{"inboundPlanId": "new-id", "planName": "NEW-STA"}],
                }
            )
        if request.url.path.endswith("/inbound-packing/listPackingGroupItems"):
            return success({"packingGroupList": groups})
        if request.url.path.endswith("/listInboundPlanGroupPacking"):
            packing_verification_called = True
        raise AssertionError(f"Unexpected path: {request.url.path}")

    client = make_client(handler)

    with pytest.raises(
        lingxing_module.InvalidPackingGroupError,
        match=f"got {expected_count}",
    ):
        client.find_new_sta_by_exact_name(sid=1001, inbound_plan_name="NEW-STA")

    assert packing_verification_called is False


def test_find_new_sta_rejects_multiple_exact_matches() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/inbound-plan/page")
        return httpx.Response(
            200,
            json={
                "isSuccess": True,
                "data": {
                    "records": [
                        {"inboundPlanId": "new-id-1", "planName": "NEW-STA"},
                        {"inboundPlanId": "new-id-2", "planName": "NEW-STA"},
                    ]
                },
            },
        )

    client = make_client(handler)

    with pytest.raises(AmbiguousNewStaError):
        client.find_new_sta_by_exact_name(sid=1001, inbound_plan_name="NEW-STA")


def test_name_date_window_reads_every_page_and_deduplicates_same_id() -> None:
    page_payloads: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/inbound-plan/page"):
            payload = json.loads(request.content)
            page_payloads.append(payload)
            assert payload["dateBegin"] == "2026-05-26"
            assert payload["dateEnd"] == "2026-06-01"
            assert payload["dateType"] == 1
            assert payload["page_size"] == 50
            return success(
                {
                    "total": 51,
                    "records": [
                        {
                            "inboundPlanId": "new-id",
                            "planName": "RP260529009-NEW",
                            "status": "WORKING",
                        }
                    ],
                }
            )
        if request.url.path.endswith("/inbound-packing/listPackingGroupItems"):
            return success({"packingGroupList": [{"packingGroupId": "new-group"}]})
        if request.url.path.endswith("/listInboundPlanGroupPacking"):
            return success(
                {
                    "inboundPlanId": "new-id",
                    "packingGroupList": [{"packingGroupId": "new-group"}],
                }
            )
        raise AssertionError(f"Unexpected path: {request.url.path}")

    client = make_client(handler, today=date(2026, 8, 6))

    result = client.find_new_sta_by_exact_name(
        sid=1001,
        inbound_plan_name="RP260529009-NEW",
    )

    assert result.inbound_plan_id == "new-id"
    assert [payload["page"] for payload in page_payloads] == [1, 2]
    assert {key: value for key, value in page_payloads[0].items() if key != "page"} == {
        key: value for key, value in page_payloads[1].items() if key != "page"
    }


def test_week_window_miss_falls_back_to_ninety_days() -> None:
    page_payloads: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/inbound-plan/page"):
            payload = json.loads(request.content)
            page_payloads.append(payload)
            if len(page_payloads) == 1:
                return success({"total": 0, "records": []})
            return success(
                {
                    "total": 1,
                    "records": [
                        {
                            "inboundPlanId": "new-id",
                            "planName": "RP260529009-NEW",
                            "status": "WORKING",
                        }
                    ],
                }
            )
        if request.url.path.endswith("/inbound-packing/listPackingGroupItems"):
            return success({"packingGroupList": [{"packingGroupId": "new-group"}]})
        if request.url.path.endswith("/listInboundPlanGroupPacking"):
            return success({"packingGroupList": [{"packingGroupId": "new-group"}]})
        raise AssertionError(f"Unexpected path: {request.url.path}")

    client = make_client(handler, today=date(2026, 8, 6))

    client.find_new_sta_by_exact_name(
        sid=1001,
        inbound_plan_name="RP260529009-NEW",
    )

    assert [(payload["dateBegin"], payload["dateEnd"]) for payload in page_payloads] == [
        ("2026-05-26", "2026-06-01"),
        ("2026-05-08", "2026-08-06"),
    ]


def test_missing_name_date_uses_one_recent_page_when_total_is_fifty() -> None:
    page_payloads: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/inbound-plan/page"):
            payload = json.loads(request.content)
            page_payloads.append(payload)
            return success(
                {
                    "total": 50,
                    "records": [
                        {
                            "inboundPlanId": "new-id",
                            "planName": "NEW-STA",
                            "status": "WORKING",
                        }
                    ],
                }
            )
        if request.url.path.endswith("/inbound-packing/listPackingGroupItems"):
            return success({"packingGroupList": [{"packingGroupId": "new-group"}]})
        if request.url.path.endswith("/listInboundPlanGroupPacking"):
            return success({"packingGroupList": [{"packingGroupId": "new-group"}]})
        raise AssertionError(f"Unexpected path: {request.url.path}")

    client = make_client(handler, today=date(2026, 8, 6))

    client.find_new_sta_by_exact_name(sid=1001, inbound_plan_name="NEW-STA")

    assert len(page_payloads) == 1
    assert page_payloads[0]["dateBegin"] == "2026-05-08"
    assert page_payloads[0]["dateEnd"] == "2026-08-06"


def test_distinct_exact_ids_across_pages_are_ambiguous() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        assert request.url.path.endswith("/inbound-plan/page")
        inbound_plan_id = "new-id-1" if payload["page"] == 1 else "new-id-2"
        return success(
            {
                "total": 51,
                "records": [
                    {
                        "inboundPlanId": inbound_plan_id,
                        "planName": "RP260529009-NEW",
                    }
                ],
            }
        )

    client = make_client(handler, today=date(2026, 8, 6))

    with pytest.raises(AmbiguousNewStaError, match="2 exact matches"):
        client.find_new_sta_by_exact_name(
            sid=1001,
            inbound_plan_name="RP260529009-NEW",
        )


def test_list_shipment_ids_reads_new_sta_detail() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/inbound-plan/detail")
        return httpx.Response(
            200,
            json={
                "isSuccess": True,
                "data": {
                    "shipmentList": [
                        {"shipmentId": "SHIP-2"},
                        {"shipmentId": "SHIP-1"},
                        {"shipmentId": "SHIP-1"},
                    ]
                },
            },
        )

    client = make_client(handler)

    assert client.list_shipment_ids(sid=1001, inbound_plan_id="new-id") == frozenset(
        {"SHIP-1", "SHIP-2"}
    )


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

    assert client.list_shipment_ids(
        sid=1001,
        inbound_plan_id="new-id",
    ) == frozenset({"SHIP-1"})


def test_business_error_prefers_msg() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "code": 403,
                "msg": "非法请求",
                "message": "ok",
                "data": None,
            },
        )

    client = make_client(handler)

    with pytest.raises(LingxingGatewayError, match="非法请求"):
        client.list_shipment_ids(sid=1001, inbound_plan_id="bad-id")


def test_owned_http_client_ignores_environment_proxy(monkeypatch) -> None:
    captured: dict = {}
    real_client = httpx.Client(transport=httpx.MockTransport(lambda request: None))

    def factory(**kwargs):
        captured.update(kwargs)
        return real_client

    monkeypatch.setattr(lingxing_module.httpx, "Client", factory)

    client = LingxingGatewayClient(base_url="http://lingxing.test")

    assert captured["trust_env"] is False
    client.close()


@pytest.mark.parametrize(
    ("raw_status", "expected"),
    [
        ("success", ProgressStatus.SUCCEEDED),
        ("process", ProgressStatus.PENDING),
        ("failed", ProgressStatus.FAILED),
    ],
)
def test_task_status_matches_existing_java_semantics(raw_status, expected) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/task-plan/operate")
        return httpx.Response(
            200,
            json={
                "isSuccess": True,
                "data": {
                    "taskId": "TASK-1",
                    "taskStatus": raw_status,
                    "inboundPlanId": "new-id",
                    "errorMsg": "failed reason" if raw_status == "failed" else None,
                },
            },
        )

    client = make_client(handler)

    assert client.get_task_status(sid=1001, task_id="TASK-1").status is expected
