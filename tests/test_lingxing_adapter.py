import httpx
import pytest

from langgraph_sta_recovery.adapters.lingxing import (
    AmbiguousNewStaError,
    LingxingGatewayClient,
)
from langgraph_sta_recovery.schemas import ProgressStatus


def make_client(handler) -> LingxingGatewayClient:
    transport = httpx.MockTransport(handler)
    return LingxingGatewayClient(
        base_url="http://lingxing.test",
        forwarded_for="127.0.0.1",
        auth_token="test-token",
        http_client=httpx.Client(transport=transport),
    )


def test_find_new_sta_requires_one_exact_name_and_one_packing_group() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/inbound-plan/page"):
            return httpx.Response(
                200,
                json={
                    "isSuccess": True,
                    "data": {
                        "records": [
                            {
                                "inboundPlanId": "new-id",
                                "planName": "NEW-STA",
                                "status": "WORKING",
                            }
                        ]
                    },
                },
            )
        if request.url.path.endswith("/listInboundPlanGroupPacking"):
            return httpx.Response(
                200,
                json={
                    "isSuccess": True,
                    "data": {
                        "inboundPlanId": "new-id",
                        "packingGroupList": [{"packingGroupId": "new-group"}],
                    },
                },
            )
        raise AssertionError(f"Unexpected path: {request.url.path}")

    client = make_client(handler)

    result = client.find_new_sta_by_exact_name(sid=1001, inbound_plan_name="NEW-STA")

    assert result.inbound_plan_id == "new-id"
    assert result.packing_group_id == "new-group"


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

