from langgraph_sta_recovery.adapters import pulsar as pulsar_adapter
from langgraph_sta_recovery.adapters.pulsar import (
    PulsarEventPublisher,
    build_delivery_message,
    build_upload_message,
)


def test_upload_message_is_wave_number() -> None:
    assert build_upload_message("WP-1") == "WP-1"


def test_delivery_message_matches_java_dto() -> None:
    assert build_delivery_message("WP-1", "new-id") == {
        "taskId": None,
        "inboundPlanId": "new-id",
        "sid": None,
        "inboundPlanName": None,
        "packingGroupId": None,
        "wavePickingNo": "WP-1",
        "retryCount": 0,
        "businessType": 0,
        "shipmentIds": None,
    }


def test_pulsar_connection_is_lazy_until_first_publish(monkeypatch) -> None:
    clients = []

    class FakeProducer:
        def send(self, payload, properties):
            return "message-1"

        def close(self):
            pass

    class FakeClient:
        def __init__(self, service_url, authentication=None):
            clients.append(self)

        def create_producer(self, topic, schema):
            return FakeProducer()

        def close(self):
            pass

    monkeypatch.setattr(pulsar_adapter.pulsar, "Client", FakeClient)
    publisher = PulsarEventPublisher(
        service_url="pulsar://127.0.0.1:6650",
        upload_topic="sta_upload_packing",
        delivery_topic="upload_sta_delivery",
    )

    assert clients == []

    publisher.publish_upload_packing(
        wave_picking_no="WP-1",
        idempotency_key="EX-1:1:upload:1",
    )

    assert len(clients) == 1
    publisher.close()
