from dataclasses import dataclass, field

import pytest

from langgraph_sta_recovery.schemas import (
    BoxMatchingProgress,
    BoxSnapshot,
    DeliveryProgress,
    ExternalTaskStatus,
    MatchingStatus,
    NewStaContext,
    OldStaContext,
    PickingDetailSnapshot,
    ProductSnapshot,
    ProgressStatus,
    PublishedMessage,
    RemovalRepairPlan,
    RepairExecutionResult,
    RepairSnapshot,
    RepairStatus,
    UploadProgress,
)
from langgraph_sta_recovery.services import RecoveryServices


def sample_snapshot() -> RepairSnapshot:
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
    target = ProductSnapshot(
        id=101,
        sku="SKU-A",
        inbound_plan_id="old-id",
        inbound_plan_name="OLD-STA",
        packing_group_id="old-group",
        shipment_plan_quantity=3,
        sid=1001,
    )
    retained = ProductSnapshot(
        id=102,
        sku="SKU-B",
        inbound_plan_id="old-id",
        inbound_plan_name="OLD-STA",
        packing_group_id="old-group",
        shipment_plan_quantity=4,
        sid=1001,
    )
    target_detail = PickingDetailSnapshot(
        id=201,
        shipments_plan_product_id=101,
        wave_picking_no="WP-1",
        picking_list_no="PL-1",
        picking_box_no="BOX-1",
        serial_number=1,
        total_number=3,
    )
    boxes = (
        BoxSnapshot(
            id=301,
            wave_picking_no="WP-1",
            picking_list_no="PL-1",
            picking_box_no="BOX-1",
            serial_number=1,
            fba_shipment_id="OLD-SHIPMENT",
            fba_box_id="OLD-BOX-1",
            fba_box_packing_id="OLD-PACKING-1",
            fba_shipment_box_no="OLD-NAME-1",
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
        products=(target, retained),
        target_products=(target,),
        target_details=(target_detail,),
        boxes=boxes,
        empty_box_ids=(301,),
    )


def sample_new_sta() -> NewStaContext:
    return NewStaContext(
        inbound_plan_id="new-id",
        inbound_plan_name="NEW-STA",
        sid=1001,
        packing_group_id="new-group",
        status="WORKING",
    )


@dataclass
class FakeQueryPort:
    snapshot: RepairSnapshot = field(default_factory=sample_snapshot)
    next_snapshot: RepairSnapshot | None = None
    old_sta_calls: int = 0
    snapshot_calls: int = 0
    upload_progress: UploadProgress = field(
        default_factory=lambda: UploadProgress(status=ProgressStatus.PENDING, task_id="new-task")
    )
    box_progress: BoxMatchingProgress = field(
        default_factory=lambda: BoxMatchingProgress(
            status=MatchingStatus.PENDING,
            expected_count=1,
            matched_count=0,
            new_shipment_ids=frozenset({"NEW-SHIPMENT"}),
            invalid_box_ids=(302,),
        )
    )
    delivery_progress: DeliveryProgress = field(
        default_factory=lambda: DeliveryProgress(
            status=ProgressStatus.PENDING,
            expected_count=1,
            completed_count=0,
            failed_box_ids=(302,),
        )
    )

    def load_old_sta_context(self, *, tenant_id: str, old_sta_name: str):
        self.old_sta_calls += 1
        return self.snapshot.old_sta

    def load_repair_snapshot(self, **kwargs):
        self.snapshot_calls += 1
        if self.snapshot_calls >= 2 and self.next_snapshot is not None:
            return self.next_snapshot
        return self.snapshot

    def load_upload_progress(self, **kwargs):
        return self.upload_progress

    def load_box_matching_progress(self, **kwargs):
        return self.box_progress

    def load_delivery_progress(self, **kwargs):
        return self.delivery_progress


@dataclass
class FakeLingxingPort:
    new_sta: NewStaContext = field(default_factory=sample_new_sta)
    shipment_ids: frozenset[str] = frozenset({"NEW-SHIPMENT"})
    task_status: ExternalTaskStatus = field(
        default_factory=lambda: ExternalTaskStatus(
            task_id="new-task",
            status=ProgressStatus.PENDING,
            inbound_plan_id="new-id",
        )
    )
    find_calls: int = 0

    def find_new_sta_by_exact_name(self, **kwargs):
        self.find_calls += 1
        return self.new_sta

    def list_shipment_ids(self, **kwargs):
        return self.shipment_ids

    def get_task_status(self, **kwargs):
        return self.task_status


@dataclass
class FakeRepairRepository:
    calls: list[str] = field(default_factory=list)
    verification_errors: tuple[str, ...] = ()

    def execute_remove_skus(
        self,
        *,
        tenant_id: str,
        plan: RemovalRepairPlan,
        approved_snapshot_hash: str,
        idempotency_key: str,
    ) -> RepairExecutionResult:
        self.calls.append(idempotency_key)
        return RepairExecutionResult(
            idempotency_key=idempotency_key,
            status=RepairStatus.APPLIED,
            deleted_product_count=len(plan.delete_product_ids),
            deleted_detail_count=len(plan.delete_detail_ids),
            deleted_box_count=len(plan.delete_empty_box_ids),
            migrated_product_count=len(plan.retained_product_ids),
            reset_box_count=len(plan.reset_box_ids),
        )

    def verify_repair(self, **kwargs):
        return self.verification_errors


@dataclass
class FakePublisher:
    upload_messages: list[str] = field(default_factory=list)
    delivery_messages: list[str] = field(default_factory=list)
    fail_upload: bool = False
    fail_delivery: bool = False

    def publish_upload_packing(self, *, wave_picking_no: str, idempotency_key: str):
        if self.fail_upload:
            raise ConnectionError("upload broker unavailable")
        self.upload_messages.append(idempotency_key)
        return PublishedMessage(
            topic="sta_upload_packing",
            message_id=f"upload-{len(self.upload_messages)}",
            idempotency_key=idempotency_key,
        )

    def publish_upload_delivery(
        self,
        *,
        wave_picking_no: str,
        inbound_plan_id: str,
        idempotency_key: str,
    ):
        if self.fail_delivery:
            raise ConnectionError("delivery broker unavailable")
        self.delivery_messages.append(idempotency_key)
        return PublishedMessage(
            topic="upload_sta_delivery",
            message_id=f"delivery-{len(self.delivery_messages)}",
            idempotency_key=idempotency_key,
        )


class FakeExplainer:
    def explain(self, plan: RemovalRepairPlan) -> str:
        return (
            f"Remove {len(plan.delete_product_ids)} SKU rows and migrate "
            f"{len(plan.retained_product_ids)} retained rows."
        )


@dataclass
class Fakes:
    query: FakeQueryPort
    lingxing: FakeLingxingPort
    repair: FakeRepairRepository
    publisher: FakePublisher
    explainer: FakeExplainer

    @property
    def services(self) -> RecoveryServices:
        return RecoveryServices(
            queries=self.query,
            lingxing=self.lingxing,
            repair=self.repair,
            publisher=self.publisher,
            explainer=self.explainer,
        )


@pytest.fixture
def fakes() -> Fakes:
    return Fakes(
        query=FakeQueryPort(),
        lingxing=FakeLingxingPort(),
        repair=FakeRepairRepository(),
        publisher=FakePublisher(),
        explainer=FakeExplainer(),
    )


@pytest.fixture
def valid_input() -> dict[str, object]:
    return {
        "exception_id": "EX-1",
        "tenant_id": "test",
        "submitted_by": "tester",
        "old_sta_name": "OLD-STA",
        "new_sta_name": "NEW-STA",
        "target_skus": ["SKU-A"],
        "repair_mode": "remove_skus",
        "warehouse_operation_status": "completed",
        "reason": "Remove invalid product before retry",
    }


@pytest.fixture
def config() -> dict[str, dict[str, str]]:
    return {"configurable": {"thread_id": "EX-1"}}
