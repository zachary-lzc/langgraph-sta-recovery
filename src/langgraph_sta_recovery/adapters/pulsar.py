"""Pulsar publisher compatible with the existing Java consumer schemas."""

from typing import Any

import pulsar
from pulsar.schema import Array, Integer, JsonSchema, Long, Record, String, StringSchema

from langgraph_sta_recovery.schemas import PublishedMessage


class ShipmentTaskStatusCheckRecord(Record):
    """Python schema matching Java ``ShipmentTaskStatusCheckDTO``."""

    taskId = String(required=False)
    inboundPlanId = String(required=False)
    sid = Long(required=False)
    inboundPlanName = String(required=False)
    packingGroupId = String(required=False)
    wavePickingNo = String(required=False)
    retryCount = Integer(default=0)
    businessType = Integer(default=0)
    shipmentIds = Array(String(), required=False)


def build_upload_message(wave_picking_no: str) -> str:
    return wave_picking_no


def build_delivery_message(wave_picking_no: str, inbound_plan_id: str) -> dict[str, Any]:
    return {
        "taskId": None,
        "inboundPlanId": inbound_plan_id,
        "sid": None,
        "inboundPlanName": None,
        "packingGroupId": None,
        "wavePickingNo": wave_picking_no,
        "retryCount": 0,
        "businessType": 0,
        "shipmentIds": None,
    }


class PulsarEventPublisher:
    def __init__(
        self,
        *,
        service_url: str,
        upload_topic: str,
        delivery_topic: str,
        auth_token: str | None = None,
    ) -> None:
        authentication = pulsar.AuthenticationToken(auth_token) if auth_token else None
        self._client = pulsar.Client(service_url, authentication=authentication)
        self._upload_topic = upload_topic
        self._delivery_topic = delivery_topic
        self._upload_producer = self._client.create_producer(
            upload_topic,
            schema=StringSchema(),
        )
        self._delivery_producer = self._client.create_producer(
            delivery_topic,
            schema=JsonSchema(ShipmentTaskStatusCheckRecord),
        )

    def publish_upload_packing(
        self,
        *,
        wave_picking_no: str,
        idempotency_key: str,
    ) -> PublishedMessage:
        message_id = self._upload_producer.send(
            build_upload_message(wave_picking_no),
            properties={"idempotency_key": idempotency_key},
        )
        return PublishedMessage(
            topic=self._upload_topic,
            message_id=str(message_id),
            idempotency_key=idempotency_key,
        )

    def publish_upload_delivery(
        self,
        *,
        wave_picking_no: str,
        inbound_plan_id: str,
        idempotency_key: str,
    ) -> PublishedMessage:
        payload = build_delivery_message(wave_picking_no, inbound_plan_id)
        message_id = self._delivery_producer.send(
            ShipmentTaskStatusCheckRecord(**payload),
            properties={"idempotency_key": idempotency_key},
        )
        return PublishedMessage(
            topic=self._delivery_topic,
            message_id=str(message_id),
            idempotency_key=idempotency_key,
        )

    def close(self) -> None:
        self._upload_producer.close()
        self._delivery_producer.close()
        self._client.close()
