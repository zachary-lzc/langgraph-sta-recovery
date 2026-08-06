"""HTTP adapter for the Lingxing gateway contracts used by the Java service."""

import math
import re
from collections.abc import Callable
from datetime import date, datetime, timedelta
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
    PACKING_ITEMS_PATH = "/lingxing/amzStaServer/openapi/inbound-packing/listPackingGroupItems"
    PACKING_PATH = "/lingxing/amzStaServer/openapi/inbound-plan/listInboundPlanGroupPacking"
    TASK_PATH = "/lingxing/amzStaServer/openapi/task-plan/operate"
    PAGE_SIZE = 50
    DATE_TYPE = 1
    _STA_DATE_PATTERN = re.compile(r"^[A-Za-z]+(?P<date>\d{6})")

    def __init__(
        self,
        *,
        base_url: str,
        forwarded_for: str | None = None,
        auth_token: str | None = None,
        http_client: httpx.Client | None = None,
        today_provider: Callable[[], date] = date.today,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._owns_client = http_client is None
        self._today_provider = today_provider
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
        record = self._find_exact_plan_record(
            sid=sid,
            inbound_plan_name=inbound_plan_name,
        )
        if record is None:
            raise NewStaNotFoundError(f"New STA not found: {inbound_plan_name}")
        inbound_plan_id = self._required_text(record, "inboundPlanId")
        discovered_data = self._post(
            self.PACKING_ITEMS_PATH,
            {"sid": sid, "inboundPlanId": inbound_plan_id},
        )
        discovered_group = self._require_one_packing_group(
            discovered_data,
            inbound_plan_id=inbound_plan_id,
            stage="discovered",
        )
        discovered_group_id = self._required_text(discovered_group, "packingGroupId")
        packing_data = self._post(
            self.PACKING_PATH,
            {
                "sid": sid,
                "inboundPlanId": inbound_plan_id,
                "packingGroupIdList": [discovered_group_id],
            },
        )
        verified_group = self._require_one_packing_group(
            packing_data,
            inbound_plan_id=inbound_plan_id,
            stage="verified",
        )
        verified_group_id = self._required_text(verified_group, "packingGroupId")
        if verified_group_id != discovered_group_id:
            raise InvalidPackingGroupError(
                f"Packing group mismatch for {inbound_plan_id}: "
                f"discovered {discovered_group_id}, verified {verified_group_id}"
            )
        return NewStaContext(
            inbound_plan_id=inbound_plan_id,
            inbound_plan_name=inbound_plan_name,
            sid=sid,
            packing_group_id=verified_group_id,
            status=str(record.get("status") or "UNKNOWN"),
        )

    def _find_exact_plan_record(
        self,
        *,
        sid: int,
        inbound_plan_name: str,
    ) -> dict[str, Any] | None:
        for date_begin, date_end in self._query_windows(inbound_plan_name):
            records = self._load_plan_window(
                sid=sid,
                inbound_plan_name=inbound_plan_name,
                date_begin=date_begin,
                date_end=date_end,
            )
            exact_by_id: dict[str, dict[str, Any]] = {}
            for record in records:
                if record.get("planName") != inbound_plan_name:
                    continue
                inbound_plan_id = self._required_text(record, "inboundPlanId")
                exact_by_id[inbound_plan_id] = record
            if len(exact_by_id) > 1:
                raise AmbiguousNewStaError(
                    f"New STA name has {len(exact_by_id)} exact matches: {inbound_plan_name}"
                )
            if exact_by_id:
                return next(iter(exact_by_id.values()))
        return None

    def _load_plan_window(
        self,
        *,
        sid: int,
        inbound_plan_name: str,
        date_begin: date,
        date_end: date,
    ) -> list[dict[str, Any]]:
        base_payload = {
            "page_size": self.PAGE_SIZE,
            "dateBegin": date_begin.isoformat(),
            "dateEnd": date_end.isoformat(),
            "dateType": self.DATE_TYPE,
            "planName": inbound_plan_name,
            "sids": [sid],
            "sortField": "gmtCreate",
            "sortType": "desc",
        }
        first = self._post(self.PAGE_PATH, {**base_payload, "page": 1})
        records = list(first.get("records") or first.get("list") or [])
        try:
            total = int(first.get("total") or len(records))
        except (TypeError, ValueError) as exc:
            raise LingxingGatewayError("Lingxing page total must be an integer") from exc
        page_count = max(1, math.ceil(total / self.PAGE_SIZE))
        for page in range(2, page_count + 1):
            data = self._post(self.PAGE_PATH, {**base_payload, "page": page})
            records.extend(data.get("records") or data.get("list") or [])
        return records

    def _query_windows(self, inbound_plan_name: str) -> tuple[tuple[date, date], ...]:
        today = self._today_provider()
        fallback = (today - timedelta(days=90), today)
        parsed = self._parse_sta_date(inbound_plan_name)
        if parsed is None:
            return (fallback,)
        week = (parsed - timedelta(days=3), parsed + timedelta(days=3))
        return (week,) if week == fallback else (week, fallback)

    @staticmethod
    def _require_one_packing_group(
        data: dict[str, Any],
        *,
        inbound_plan_id: str,
        stage: str,
    ) -> dict[str, Any]:
        groups = data.get("packingGroupList") or []
        if len(groups) != 1:
            raise InvalidPackingGroupError(
                f"Expected one {stage} packing group for {inbound_plan_id}, got {len(groups)}"
            )
        return groups[0]

    @classmethod
    def _parse_sta_date(cls, inbound_plan_name: str) -> date | None:
        match = cls._STA_DATE_PATTERN.match(inbound_plan_name)
        if not match:
            return None
        try:
            return datetime.strptime(match.group("date"), "%y%m%d").date()
        except ValueError:
            return None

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
