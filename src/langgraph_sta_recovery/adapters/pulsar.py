"""Pulsar publisher compatible with the existing Java consumer schemas."""

from typing import Any

import pulsar
from pulsar.schema import Array, Integer, JsonSchema, Long, Record, String, StringSchema

from langgraph_sta_recovery.schemas import PublishedMessage


class ShipmentTaskStatusCheckDTO(Record):
    """Python schema matching Java ``ShipmentTaskStatusCheckDTO``."""

    _avro_namespace = "com.github.jongio.storage.dto"
    _sorted_fields = True

    taskId = String(required_default=True)
    inboundPlanId = String(required_default=True)
    sid = Long(required_default=True)
    inboundPlanName = String(required_default=True)
    packingGroupId = String(required_default=True)
    wavePickingNo = String(required_default=True)
    retryCount = Integer(default=0, required=True)
    businessType = Integer(default=0, required=True)
    shipmentIds = Array(String(), required_default=True)


ShipmentTaskStatusCheckRecord = ShipmentTaskStatusCheckDTO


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
        self._service_url = service_url
        self._auth_token = auth_token
        self._upload_topic = upload_topic
        self._delivery_topic = delivery_topic
        self._client: Any | None = None
        self._upload_producer: Any | None = None
        self._delivery_producer: Any | None = None

    def _ensure_connected(self) -> None:
        if self._client is not None:
            return
        authentication = pulsar.AuthenticationToken(self._auth_token) if self._auth_token else None
        client = pulsar.Client(self._service_url, authentication=authentication)
        upload_producer = None
        try:
            upload_producer = client.create_producer(
                self._upload_topic,
                schema=StringSchema(),
            )
            delivery_producer = client.create_producer(
                self._delivery_topic,
                schema=JsonSchema(ShipmentTaskStatusCheckRecord),
            )
        except Exception:
            if upload_producer is not None:
                upload_producer.close()
            client.close()
            raise
        self._client = client
        self._upload_producer = upload_producer
        self._delivery_producer = delivery_producer

    def publish_upload_packing(
        self,
        *,
        wave_picking_no: str,
        idempotency_key: str,
    ) -> PublishedMessage:
        self._ensure_connected()
        assert self._upload_producer is not None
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
        self._ensure_connected()
        assert self._delivery_producer is not None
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
        if self._upload_producer is not None:
            self._upload_producer.close()
        if self._delivery_producer is not None:
            self._delivery_producer.close()
        if self._client is not None:
            self._client.close()
