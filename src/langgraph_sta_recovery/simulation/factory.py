"""Deterministic synthetic STA data generation from confirmed operator input."""

from langgraph_sta_recovery.schemas import (
    BoxSnapshot,
    NewStaContext,
    OldStaContext,
    PickingDetailSnapshot,
    ProductSnapshot,
)
from langgraph_sta_recovery.simulation.models import (
    ConfirmedSimulationInput,
    SimulationBehavior,
    SimulationEvent,
    SimulationProfile,
    SimulationWorld,
)


def _behavior_for(profile: SimulationProfile) -> SimulationBehavior:
    if profile is SimulationProfile.SNAPSHOT_CHANGE:
        return SimulationBehavior(mutate_snapshot_after_approval=True)
    if profile is SimulationProfile.UPLOAD_RETRY:
        return SimulationBehavior(upload_failures_before_success=1)
    if profile is SimulationProfile.MATCHING_DELAY:
        return SimulationBehavior(matching_pending_checks=1)
    if profile is SimulationProfile.DELIVERY_FAILURE:
        return SimulationBehavior(delivery_failures_before_success=3)
    return SimulationBehavior()


def _initial_data(world: SimulationWorld) -> dict[str, object]:
    return {
        "current_wave_inbound_plan_id": world.current_wave_inbound_plan_id,
        "products": [product.model_dump(mode="json") for product in world.products],
        "picking_details": [detail.model_dump(mode="json") for detail in world.picking_details],
        "boxes": [box.model_dump(mode="json") for box in world.boxes],
        "shipment_ids": sorted(world.shipment_ids),
    }


def build_simulation_world(
    *,
    thread_id: str,
    case_input: ConfirmedSimulationInput,
) -> SimulationWorld:
    """Create one internally consistent local business world."""

    old_plan_id = f"SIM-OLD-PLAN-{thread_id}"
    new_plan_id = f"SIM-NEW-PLAN-{thread_id}"
    wave_number = f"SIM-WP-{thread_id}"
    sid = 1001
    old_sta = OldStaContext(
        wave_id=100,
        wave_picking_no=wave_number,
        inbound_plan_id=old_plan_id,
        inbound_plan_name=case_input.old_sta_name,
        sid=sid,
        sta_rule_compliant=1,
        task_id=f"SIM-OLD-TASK-{thread_id}",
        upload=1,
    )
    new_sta = NewStaContext(
        inbound_plan_id=new_plan_id,
        inbound_plan_name=case_input.new_sta_name,
        sid=sid,
        packing_group_id=f"SIM-GROUP-{thread_id}",
        status="WORKING",
    )
    products: list[ProductSnapshot] = []
    details: list[PickingDetailSnapshot] = []
    boxes: list[BoxSnapshot] = []

    for offset, sku in enumerate(case_input.target_skus, start=1):
        product_id = 1000 + offset
        box_id = 3000 + offset
        box_number = f"SIM-BOX-TARGET-{offset}"
        products.append(
            ProductSnapshot(
                id=product_id,
                sku=sku,
                inbound_plan_id=old_plan_id,
                inbound_plan_name=case_input.old_sta_name,
                packing_group_id=f"SIM-OLD-GROUP-{thread_id}",
                shipment_plan_quantity=3,
                sid=sid,
            )
        )
        details.append(
            PickingDetailSnapshot(
                id=2000 + offset,
                shipments_plan_product_id=product_id,
                wave_picking_no=wave_number,
                picking_list_no="SIM-PL-1",
                picking_box_no=box_number,
                serial_number=1,
                total_number=3,
            )
        )
        boxes.append(
            BoxSnapshot(
                id=box_id,
                wave_picking_no=wave_number,
                picking_list_no="SIM-PL-1",
                picking_box_no=box_number,
                serial_number=1,
                fba_shipment_id=f"SIM-OLD-SHIPMENT-{thread_id}",
                fba_box_id=f"SIM-OLD-BOX-{offset}",
                fba_box_packing_id=f"SIM-OLD-PACKING-{offset}",
                fba_shipment_box_no=f"SIM-OLD-NAME-{offset}",
                local_box_id=f"SIM-LOCAL-{offset}",
                update_weight_flag=1,
            )
        )

    retained_product_id = 1900
    products.append(
        ProductSnapshot(
            id=retained_product_id,
            sku="SIM-RETAINED-SKU",
            inbound_plan_id=old_plan_id,
            inbound_plan_name=case_input.old_sta_name,
            packing_group_id=f"SIM-OLD-GROUP-{thread_id}",
            shipment_plan_quantity=4,
            sid=sid,
        )
    )
    details.append(
        PickingDetailSnapshot(
            id=2900,
            shipments_plan_product_id=retained_product_id,
            wave_picking_no=wave_number,
            picking_list_no="SIM-PL-1",
            picking_box_no="SIM-BOX-RETAINED",
            serial_number=1,
            total_number=4,
        )
    )
    boxes.append(
        BoxSnapshot(
            id=3900,
            wave_picking_no=wave_number,
            picking_list_no="SIM-PL-1",
            picking_box_no="SIM-BOX-RETAINED",
            serial_number=1,
            fba_shipment_id=f"SIM-OLD-SHIPMENT-{thread_id}",
            fba_box_id="SIM-OLD-BOX-RETAINED",
            fba_box_packing_id="SIM-OLD-PACKING-RETAINED",
            fba_shipment_box_no="SIM-OLD-NAME-RETAINED",
            local_box_id="SIM-LOCAL-RETAINED",
            update_weight_flag=1,
        )
    )

    world = SimulationWorld(
        thread_id=thread_id,
        case_input=case_input,
        old_sta=old_sta,
        new_sta=new_sta,
        current_wave_inbound_plan_id=old_plan_id,
        behavior=_behavior_for(case_input.profile),
        products=products,
        picking_details=details,
        boxes=boxes,
        timeline=[SimulationEvent(kind="case_created")],
    )
    world.initial_data = _initial_data(world)
    return world
