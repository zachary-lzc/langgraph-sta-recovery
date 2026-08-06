from typing import get_args

from langgraph_sta_recovery.schemas import (
    BoxSnapshot,
    NewStaContext,
    OldStaContext,
    PickingDetailSnapshot,
    ProductSnapshot,
    RepairSnapshot,
)
from langgraph_sta_recovery.snapshot import calculate_snapshot_hash
from langgraph_sta_recovery.state import StaRecoveryState, append_items


def make_snapshot() -> RepairSnapshot:
    old_sta = OldStaContext(
        wave_id=10,
        wave_picking_no="WP-1",
        inbound_plan_id="old-id",
        inbound_plan_name="OLD-STA",
        sid=1001,
        sta_rule_compliant=1,
        task_id="old-task",
        upload=1,
    )
    product_a = ProductSnapshot(
        id=101,
        sku="SKU-A",
        inbound_plan_id="old-id",
        inbound_plan_name="OLD-STA",
        packing_group_id="old-group",
        shipment_plan_quantity=3,
        sid=1001,
    )
    product_b = ProductSnapshot(
        id=102,
        sku="SKU-B",
        inbound_plan_id="old-id",
        inbound_plan_name="OLD-STA",
        packing_group_id="old-group",
        shipment_plan_quantity=2,
        sid=1001,
    )
    details = (
        PickingDetailSnapshot(
            id=201,
            shipments_plan_product_id=101,
            wave_picking_no="WP-1",
            picking_list_no="PL-1",
            picking_box_no="BOX-1",
            serial_number=1,
            total_number=3,
        ),
        PickingDetailSnapshot(
            id=202,
            shipments_plan_product_id=102,
            wave_picking_no="WP-1",
            picking_list_no="PL-1",
            picking_box_no="BOX-2",
            serial_number=1,
            total_number=2,
        ),
    )
    boxes = (
        BoxSnapshot(
            id=301,
            wave_picking_no="WP-1",
            picking_list_no="PL-1",
            picking_box_no="BOX-1",
            serial_number=1,
            fba_shipment_id="OLD-SHIPMENT",
            fba_box_id="OLD-BOX",
            fba_box_packing_id="OLD-PACKING",
            fba_shipment_box_no="OLD-NAME",
            local_box_id="LOCAL-1",
            update_weight_flag=1,
        ),
        BoxSnapshot(
            id=302,
            wave_picking_no="WP-1",
            picking_list_no="PL-1",
            picking_box_no="BOX-2",
            serial_number=1,
            fba_shipment_id="OLD-SHIPMENT",
            fba_box_id="OLD-BOX-2",
            fba_box_packing_id="OLD-PACKING-2",
            fba_shipment_box_no="OLD-NAME-2",
            local_box_id="LOCAL-2",
            update_weight_flag=1,
        ),
    )
    return RepairSnapshot(
        old_sta=old_sta,
        products=(product_a, product_b),
        target_products=(product_a, product_b),
        target_details=details,
        boxes=boxes,
        empty_box_ids=(301, 302),
    )


def make_new_sta() -> NewStaContext:
    return NewStaContext(
        inbound_plan_id="new-id",
        inbound_plan_name="NEW-STA",
        sid=1001,
        packing_group_id="new-group",
        status="WORKING",
    )


def test_append_items_does_not_mutate_inputs() -> None:
    left = [{"event": "a"}]
    right = [{"event": "b"}]

    assert append_items(left, right) == [*left, *right]
    assert left == [{"event": "a"}]
    assert right == [{"event": "b"}]


def test_audit_events_field_registers_append_reducer() -> None:
    annotated = StaRecoveryState.__annotations__["audit_events"]

    assert append_items in get_args(annotated)


def test_snapshot_hash_is_stable_when_rows_arrive_in_different_order() -> None:
    snapshot = make_snapshot()
    reversed_snapshot = snapshot.model_copy(
        update={
            "products": tuple(reversed(snapshot.products)),
            "target_products": tuple(reversed(snapshot.target_products)),
            "target_details": tuple(reversed(snapshot.target_details)),
            "boxes": tuple(reversed(snapshot.boxes)),
            "empty_box_ids": tuple(reversed(snapshot.empty_box_ids)),
        }
    )

    assert calculate_snapshot_hash(snapshot, make_new_sta()) == calculate_snapshot_hash(
        reversed_snapshot, make_new_sta()
    )


def test_snapshot_hash_changes_when_approved_quantity_changes() -> None:
    snapshot = make_snapshot()
    changed_product = snapshot.products[0].model_copy(update={"shipment_plan_quantity": 4})
    changed = snapshot.model_copy(
        update={
            "products": (changed_product, snapshot.products[1]),
            "target_products": (changed_product, snapshot.target_products[1]),
        }
    )

    assert calculate_snapshot_hash(snapshot, make_new_sta()) != calculate_snapshot_hash(
        changed, make_new_sta()
    )
