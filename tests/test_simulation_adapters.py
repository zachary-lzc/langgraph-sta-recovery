from pathlib import Path

from langgraph_sta_recovery.nodes.planning import build_removal_plan
from langgraph_sta_recovery.schemas import MatchingStatus, ProgressStatus, RepairStatus
from langgraph_sta_recovery.simulation.adapters import build_simulation_services
from langgraph_sta_recovery.simulation.factory import build_simulation_world
from langgraph_sta_recovery.simulation.models import ConfirmedSimulationInput
from langgraph_sta_recovery.simulation.store import SimulationCaseStore


class FakeExplainer:
    def explain(self, plan) -> str:
        return f"simulate {plan.exception_id}"


def make_case(tmp_path: Path):
    store = SimulationCaseStore(tmp_path)
    world = build_simulation_world(
        thread_id="SIM-1",
        case_input=ConfirmedSimulationInput(
            old_sta_name="OLD",
            new_sta_name="NEW",
            target_skus=("SKU-A",),
            reason="remove",
        ),
    )
    store.save(world)
    return store, world, build_simulation_services(store, world.thread_id, FakeExplainer())


def build_plan(services, world):
    snapshot = services.queries.load_repair_snapshot(
        tenant_id="simulation",
        inbound_plan_id=world.old_sta.inbound_plan_id,
        target_skus=world.case_input.target_skus,
    )
    return build_removal_plan(
        exception_id=world.thread_id,
        proposal_version=1,
        snapshot=snapshot,
        new_sta=world.new_sta,
        target_skus=world.case_input.target_skus,
    )


def test_simulated_queries_return_internally_consistent_evidence(tmp_path: Path) -> None:
    store, world, services = make_case(tmp_path)

    old_sta = services.queries.load_old_sta_context(
        tenant_id="simulation",
        old_sta_name="OLD",
    )
    new_sta = services.lingxing.find_new_sta_by_exact_name(sid=1001, inbound_plan_name="NEW")
    snapshot = services.queries.load_repair_snapshot(
        tenant_id="simulation",
        inbound_plan_id=old_sta.inbound_plan_id,
        target_skus=("SKU-A",),
    )

    assert old_sta == world.old_sta
    assert new_sta == world.new_sta
    assert [product.sku for product in snapshot.target_products] == ["SKU-A"]
    assert snapshot.empty_box_ids == (3001,)
    assert store.load("SIM-1").snapshot_load_count == 1


def test_simulated_repair_changes_world_and_is_idempotent(tmp_path: Path) -> None:
    store, world, services = make_case(tmp_path)
    plan = build_plan(services, world)

    first = services.repair.execute_remove_skus(
        tenant_id="simulation",
        plan=plan,
        approved_snapshot_hash=plan.snapshot_hash,
        idempotency_key="SIM-1:1:repair",
    )
    second = services.repair.execute_remove_skus(
        tenant_id="simulation",
        plan=plan,
        approved_snapshot_hash=plan.snapshot_hash,
        idempotency_key="SIM-1:1:repair",
    )
    repaired = store.load("SIM-1")

    assert first == second
    assert first.status is RepairStatus.APPLIED
    assert {product.sku for product in repaired.products} == {"SIM-RETAINED-SKU"}
    retained = repaired.products[0]
    assert retained.inbound_plan_id == world.new_sta.inbound_plan_id
    assert retained.inbound_plan_name == world.new_sta.inbound_plan_name
    assert retained.packing_group_id == world.new_sta.packing_group_id
    assert [detail.id for detail in repaired.picking_details] == [2900]
    assert [box.id for box in repaired.boxes] == [3900]
    assert repaired.boxes[0].fba_shipment_id is None
    assert repaired.boxes[0].update_weight_flag == 0
    assert repaired.current_wave_inbound_plan_id == world.new_sta.inbound_plan_id
    assert services.repair.verify_repair(tenant_id="simulation", plan=plan) == ()
    assert len(repaired.repair_executions) == 1


def test_simulated_messages_are_idempotent_and_never_leave_store(tmp_path: Path) -> None:
    store, world, services = make_case(tmp_path)

    first = services.publisher.publish_upload_packing(
        wave_picking_no=world.old_sta.wave_picking_no,
        idempotency_key="SIM-1:1:upload:1",
    )
    second = services.publisher.publish_upload_packing(
        wave_picking_no=world.old_sta.wave_picking_no,
        idempotency_key="SIM-1:1:upload:1",
    )
    current = store.load("SIM-1")

    assert first == second
    assert current.upload_publish_count == 1
    assert current.upload_status is ProgressStatus.PENDING
    assert len(current.published_messages) == 1


def test_box_matching_requires_every_box_to_belong_to_new_shipment(tmp_path: Path) -> None:
    store, world, services = make_case(tmp_path)
    plan = build_plan(services, world)
    services.repair.execute_remove_skus(
        tenant_id="simulation",
        plan=plan,
        approved_snapshot_hash=plan.snapshot_hash,
        idempotency_key="SIM-1:1:repair",
    )
    current = store.load("SIM-1")
    current.shipment_ids = {"SIM-NEW-SHIPMENT"}
    store.save(current)

    pending = services.queries.load_box_matching_progress(
        tenant_id="simulation",
        wave_picking_no=world.old_sta.wave_picking_no,
        new_shipment_ids=frozenset({"SIM-NEW-SHIPMENT"}),
    )
    current = store.load("SIM-1")
    current.boxes[0] = current.boxes[0].model_copy(update={"fba_shipment_id": "SIM-NEW-SHIPMENT"})
    store.save(current)
    matched = services.queries.load_box_matching_progress(
        tenant_id="simulation",
        wave_picking_no=world.old_sta.wave_picking_no,
        new_shipment_ids=frozenset({"SIM-NEW-SHIPMENT"}),
    )

    assert pending.status is MatchingStatus.PENDING
    assert pending.invalid_box_ids == (3900,)
    assert matched.status is MatchingStatus.MATCHED
