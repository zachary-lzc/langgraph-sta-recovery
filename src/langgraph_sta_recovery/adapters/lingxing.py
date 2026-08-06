"""HTTP adapter for the Lingxing gateway contracts used by the Java service."""

from typing import Any

import httpx

from langgraph_sta_recovery.schemas import (
    ExternalTaskStatus,
    NewStaContext,
    ProgressStatus,
)


class LingxingGatewayError(RuntimeError):
    pass


class NewStaNotFoundError(LingxingGatewayError):
    pass


class AmbiguousNewStaError(LingxingGatewayError):
    pass


class InvalidPackingGroupError(LingxingGatewayError):
    pass


class LingxingGatewayClient:
    """Call the same internal gateway paths declared by the current Feign clients."""

    PAGE_PATH = "/lingxing/amzStaServer/openapi/inbound-plan/page"
    DETAIL_PATH = "/lingxing/amzStaServer/openapi/inbound-plan/detail"
    PACKING_PATH = "/lingxing/amzStaServer/openapi/inbound-plan/listInboundPlanGroupPacking"
    TASK_PATH = "/lingxing/amzStaServer/openapi/task-plan/operate"

    def __init__(
        self,
        *,
        base_url: str,
        forwarded_for: str | None = None,
        auth_token: str | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._owns_client = http_client is None
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if forwarded_for:
            headers["x-forwarded-for"] = forwarded_for
        if auth_token:
            headers["Authorization"] = f"Bearer {auth_token}"
        self._client = http_client or httpx.Client(
            headers=headers,
            timeout=30.0,
            trust_env=False,
        )
        if http_client is not None:
            self._client.headers.update(headers)

    def find_new_sta_by_exact_name(
        self,
        *,
        sid: int,
        inbound_plan_name: str,
    ) -> NewStaContext:
        data = self._post(
            self.PAGE_PATH,
            {
                "page": 1,
                "page_size": 50,
                "planName": inbound_plan_name,
                "sids": [sid],
                "sortField": "gmtCreate",
                "sortType": "desc",
            },
        )
        records = data.get("records") or data.get("list") or []
        exact = [record for record in records if record.get("planName") == inbound_plan_name]
        if not exact:
            raise NewStaNotFoundError(f"New STA not found: {inbound_plan_name}")
        if len(exact) != 1:
            raise AmbiguousNewStaError(
                f"New STA name has {len(exact)} exact matches: {inbound_plan_name}"
            )
        record = exact[0]
        inbound_plan_id = self._required_text(record, "inboundPlanId")
        packing_data = self._post(
            self.PACKING_PATH,
            {"sid": sid, "inboundPlanId": inbound_plan_id},
        )
        groups = packing_data.get("packingGroupList") or []
        if len(groups) != 1:
            raise InvalidPackingGroupError(
                f"Expected one packing group for {inbound_plan_id}, got {len(groups)}"
            )
        packing_group_id = self._required_text(groups[0], "packingGroupId")
        return NewStaContext(
            inbound_plan_id=inbound_plan_id,
            inbound_plan_name=inbound_plan_name,
            sid=sid,
            packing_group_id=packing_group_id,
            status=str(record.get("status") or "UNKNOWN"),
        )

    def list_shipment_ids(self, *, sid: int, inbound_plan_id: str) -> frozenset[str]:
        data = self._post(
            self.DETAIL_PATH,
            {"sid": sid, "inboundPlanId": inbound_plan_id},
        )
        return frozenset(
            shipment_id
            for item in data.get("shipmentList") or []
            if (shipment_id := item.get("shipmentId"))
        )

    def get_task_status(self, *, sid: int, task_id: str) -> ExternalTaskStatus:
        del sid
        data = self._post(self.TASK_PATH, {"taskId": task_id})
        raw_status = str(data.get("taskStatus") or "").lower()
        if raw_status == "success":
            status = ProgressStatus.SUCCEEDED
        elif raw_status == "process":
            status = ProgressStatus.PENDING
        else:
            status = ProgressStatus.FAILED
        return ExternalTaskStatus(
            task_id=str(data.get("taskId") or task_id),
            status=status,
            inbound_plan_id=data.get("inboundPlanId"),
            error=data.get("errorMsg"),
        )

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        response = self._client.post(f"{self.base_url}{path}", json=payload)
        response.raise_for_status()
        body = response.json()
        code_success = body.get("code") in (0, "0")
        legacy_success = any(
            body.get(key) is True for key in ("isSuccess", "is_success", "success")
        )
        if not code_success and not legacy_success:
            message = body.get("msg") or body.get("message") or "Lingxing request failed"
            raise LingxingGatewayError(str(message))
        data = body.get("data")
        if not isinstance(data, dict):
            raise LingxingGatewayError("Lingxing response data must be an object")
        return data

    @staticmethod
    def _required_text(data: dict[str, Any], key: str) -> str:
        value = data.get(key)
        if not value:
            raise LingxingGatewayError(f"Lingxing response is missing {key}")
        return str(value)
