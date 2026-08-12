import pytest
from langgraph.types import Command

from langgraph_sta_recovery.graph import build_graph
from langgraph_sta_recovery.schemas import (
    BoxMatchingProgress,
    DeliveryProgress,
    MatchingStatus,
    ProgressStatus,
    UploadProgress,
)


def approve_to_upload_wait(graph, valid_input, config) -> dict:
    graph.invoke(valid_input, config=config)
    return graph.invoke(
        Command(resume={"action": "approve", "approved_by": "reviewer"}),
        config=config,
    )


def test_upload_resume_triggers_delivery_then_completes(fakes, valid_input, config) -> None:
    graph = build_graph(services=fakes.services)
    paused = approve_to_upload_wait(graph, valid_input, config)
    assert paused["__interrupt__"][0].value["kind"] == "upload_wait"
    fakes.query.upload_progress = UploadProgress(
        status=ProgressStatus.SUCCEEDED,
        task_id="new-task",
    )
    fakes.query.box_progress = BoxMatchingProgress(
        status=MatchingStatus.MATCHED,
        expected_count=1,
        matched_count=1,
        new_shipment_ids=frozenset({"NEW-SHIPMENT"}),
    )

    delivery_wait = graph.invoke(Command(resume={"action": "check"}), config=config)

    assert delivery_wait["__interrupt__"][0].value["kind"] == "delivery_wait"
    assert len(fakes.publisher.delivery_messages) == 1
    fakes.query.delivery_progress = DeliveryProgress(
        status=ProgressStatus.SUCCEEDED,
        expected_count=1,
        completed_count=1,
    )

    final = graph.invoke(Command(resume={"action": "check"}), config=config)

    assert final["workflow_stage"] == "completed"
    assert final["terminal_reason"] == "sta_recovery_completed"
    assert final["terminal_at"].endswith("+00:00")
    assert final["terminal_by"] == "system"


def test_old_non_empty_fba_mapping_does_not_count_as_new_match(
    fakes,
    valid_input,
    config,
) -> None:
    graph = build_graph(services=fakes.services)
    approve_to_upload_wait(graph, valid_input, config)
    fakes.query.upload_progress = UploadProgress(
        status=ProgressStatus.SUCCEEDED,
        task_id="new-task",
    )
    fakes.query.box_progress = BoxMatchingProgress(
        status=MatchingStatus.PENDING,
        expected_count=1,
        matched_count=0,
        new_shipment_ids=frozenset({"NEW-SHIPMENT"}),
        invalid_box_ids=(302,),
    )

    paused = graph.invoke(Command(resume={"action": "check"}), config=config)

    assert paused["__interrupt__"][0].value["kind"] == "upload_wait"
    assert paused["matching_status"] == "pending"
    assert fakes.publisher.delivery_messages == []


def test_failed_upload_is_republished_with_bounded_attempts(fakes, valid_input, config) -> None:
    graph = build_graph(services=fakes.services, max_recovery_attempts=2)
    approve_to_upload_wait(graph, valid_input, config)
    fakes.query.upload_progress = UploadProgress(
        status=ProgressStatus.FAILED,
        task_id="new-task",
        error="temporary failure",
    )

    retry_wait = graph.invoke(Command(resume={"action": "check"}), config=config)

    assert retry_wait["__interrupt__"][0].value["kind"] == "upload_wait"
    assert len(fakes.publisher.upload_messages) == 2

    manual = graph.invoke(Command(resume={"action": "check"}), config=config)

    assert manual["__interrupt__"][0].value["kind"] == "manual_intervention"
    assert len(fakes.publisher.upload_messages) == 2


def test_upload_publish_failure_pauses_for_manual_intervention(
    fakes,
    valid_input,
    config,
) -> None:
    fakes.publisher.fail_upload = True
    graph = build_graph(services=fakes.services)
    graph.invoke(valid_input, config=config)

    try:
        paused = graph.invoke(
            Command(resume={"action": "approve", "approved_by": "reviewer"}),
            config=config,
        )
    except ConnectionError:
        pytest.fail("upload publish error escaped the graph")

    payload = paused["__interrupt__"][0].value
    assert payload["kind"] == "manual_intervention"
    assert payload["reason_code"] == "upload_publish_failed"
    assert len(fakes.repair.calls) == 1
    assert fakes.publisher.upload_messages == []


def test_delivery_publish_failure_pauses_for_manual_intervention(
    fakes,
    valid_input,
    config,
) -> None:
    graph = build_graph(services=fakes.services)
    graph.invoke(valid_input, config=config)
    graph.invoke(
        Command(resume={"action": "approve", "approved_by": "reviewer"}),
        config=config,
    )
    fakes.query.upload_progress = UploadProgress(
        status=ProgressStatus.SUCCEEDED,
        task_id="new-task",
    )
    fakes.query.box_progress = BoxMatchingProgress(
        status=MatchingStatus.MATCHED,
        expected_count=1,
        matched_count=1,
        new_shipment_ids=frozenset({"NEW-SHIPMENT"}),
    )
    fakes.publisher.fail_delivery = True

    try:
        paused = graph.invoke(Command(resume={"action": "check"}), config=config)
    except ConnectionError:
        pytest.fail("delivery publish error escaped the graph")

    payload = paused["__interrupt__"][0].value
    assert payload["kind"] == "manual_intervention"
    assert payload["reason_code"] == "delivery_publish_failed"
    assert len(fakes.repair.calls) == 1
    assert fakes.publisher.delivery_messages == []
