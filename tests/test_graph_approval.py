from langgraph.types import Command

from langgraph_sta_recovery.graph import build_graph


def test_graph_pauses_before_database_write(fakes, valid_input, config) -> None:
    graph = build_graph(services=fakes.services)

    paused = graph.invoke(valid_input, config=config)

    assert paused["__interrupt__"][0].value["kind"] == "approval"
    assert paused["repair_plan"]["delete_product_ids"] == [101]
    assert fakes.repair.calls == []
    assert fakes.publisher.upload_messages == []


def test_rejected_plan_never_writes(fakes, valid_input, config) -> None:
    graph = build_graph(services=fakes.services)
    graph.invoke(valid_input, config=config)

    final = graph.invoke(
        Command(resume={"action": "reject", "comment": "Need investigation"}),
        config=config,
    )

    assert final["workflow_stage"] == "cancelled"
    assert final["approval_status"] == "rejected"
    assert fakes.repair.calls == []


def test_approved_plan_executes_once_then_pauses_for_upload(fakes, valid_input, config) -> None:
    graph = build_graph(services=fakes.services)
    graph.invoke(valid_input, config=config)

    paused = graph.invoke(
        Command(resume={"action": "approve", "approved_by": "reviewer"}),
        config=config,
    )

    assert paused["__interrupt__"][0].value["kind"] == "upload_wait"
    assert fakes.repair.calls == ["EX-1:1:repair"]
    assert len(fakes.publisher.upload_messages) == 1


def test_changed_snapshot_invalidates_approval(fakes, valid_input, config) -> None:
    changed_product = fakes.query.snapshot.target_products[0].model_copy(
        update={"shipment_plan_quantity": 99}
    )
    fakes.query.next_snapshot = fakes.query.snapshot.model_copy(
        update={
            "products": (changed_product, fakes.query.snapshot.products[1]),
            "target_products": (changed_product,),
        }
    )
    graph = build_graph(services=fakes.services)
    graph.invoke(valid_input, config=config)

    paused = graph.invoke(
        Command(resume={"action": "approve", "approved_by": "reviewer"}),
        config=config,
    )

    assert paused["__interrupt__"][0].value["kind"] == "approval"
    assert paused["proposal_version"] == 2
    assert fakes.repair.calls == []
