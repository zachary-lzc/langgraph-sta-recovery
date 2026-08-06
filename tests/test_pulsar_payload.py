from langgraph_sta_recovery.adapters.pulsar import (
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
