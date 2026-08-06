"""Persistent in-process adapters implementing the production graph ports."""

from datetime import datetime

from langgraph_sta_recovery.adapters.lingxing import LingxingGatewayError
from langgraph_sta_recovery.adapters.mysql import RepositoryError
from langgraph_sta_recovery.ports import PlanExplainer
from langgraph_sta_recovery.schemas import (
    BoxMatchingProgress,
    DeliveryProgress,
    ExternalTaskStatus,
    MatchingStatus,
    NewStaContext,
    OldStaContext,
    ProgressStatus,
    PublishedMessage,
    RemovalRepairPlan,
    RepairExecutionResult,
    RepairSnapshot,
    RepairStatus,
    UploadProgress,
)
from langgraph_sta_recovery.services import RecoveryServices
from langgraph_sta_recovery.simulation.models import SimulationEvent
from langgraph_sta_recovery.simulation.store import SimulationCaseStore


class _CaseBoundAdapter:
    def __init__(self, store: SimulationCaseStore, thread_id: str) -> None:
        self.store = store
        self.thread_id = thread_id


class SimulatedQueryPort(_CaseBoundAdapter):
    def load_old_sta_context(self, *, tenant_id: str, old_sta_name: str) -> OldStaContext:
        del tenant_id
        world = self.store.load(self.thread_id)
        if old_sta_name != world.old_sta.inbound_plan_name:
            raise RepositoryError(f"Simulated old STA not found: {old_sta_name}")
        return world.old_sta

    def load_repair_snapshot(
        self,
        *,
        tenant_id: str,
        inbound_plan_id: str,
        target_skus: tuple[str, ...],
    ) -> RepairSnapshot:
        del tenant_id
        world = self.store.load(self.thread_id)
        if inbound_plan_id != world.old_sta.inbound_plan_id:
            raise RepositoryError(f"Simulated inbound plan not found: {inbound_plan_id}")
        world.snapshot_load_count += 1
        if (
            world.behavior.mutate_snapshot_after_approval
            and world.snapshot_load_count >= 2
            and not world.snapshot_mutation_applied
        ):
            retained_index = next(
                index
                for index, product in enumerate(world.products)
                if product.sku not in target_skus
            )
            retained = world.products[retained_index]
            world.products[retained_index] = retained.model_copy(
                update={"shipment_plan_quantity": retained.shipment_plan_quantity + 1}
            )
            world.snapshot_mutation_applied = True
            world.timeline.append(SimulationEvent(kind="snapshot_changed_after_approval"))

        target_products = [product for product in world.products if product.sku in set(target_skus)]
        target_ids = {product.id for product in target_products}
        target_details = [
            detail
            for detail in world.picking_details
            if detail.shipments_plan_product_id in target_ids
        ]
        retained_details = [
            detail
            for detail in world.picking_details
            if detail.shipments_plan_product_id not in target_ids
        ]
        target_box_keys = {_detail_box_key(detail) for detail in target_details}
        retained_box_keys = {_detail_box_key(detail) for detail in retained_details}
        empty_box_ids = tuple(
            sorted(
                box.id
                for box in world.boxes
                if _box_key(box) in target_box_keys and _box_key(box) not in retained_box_keys
            )
        )
        self.store.save(world)
        return RepairSnapshot(
            old_sta=world.old_sta,
            products=tuple(world.products),
            target_products=tuple(target_products),
            target_details=tuple(target_details),
            boxes=tuple(world.boxes),
            empty_box_ids=empty_box_ids,
        )

    def load_upload_progress(
        self,
        *,
        tenant_id: str,
        wave_picking_no: str,
        new_inbound_plan_id: str,
        baseline_task_id: str | None,
    ) -> UploadProgress:
        del tenant_id, wave_picking_no, new_inbound_plan_id, baseline_task_id
        world = self.store.load(self.thread_id)
        return UploadProgress(
            status=world.upload_status,
            task_id=world.upload_task_id,
            error=world.upload_error,
        )

    def load_box_matching_progress(
        self,
        *,
        tenant_id: str,
        wave_picking_no: str,
        new_shipment_ids: frozenset[str],
    ) -> BoxMatchingProgress:
        del tenant_id, wave_picking_no
        world = self.store.load(self.thread_id)
        invalid = tuple(
            sorted(
                box.id
                for box in world.boxes
                if not box.fba_shipment_id or box.fba_shipment_id not in new_shipment_ids
            )
        )
        expected = len(world.boxes)
        matched = expected - len(invalid)
        status = (
            MatchingStatus.MATCHED
            if expected > 0 and matched == expected
            else MatchingStatus.PENDING
        )
        return BoxMatchingProgress(
            status=status,
            expected_count=expected,
            matched_count=matched,
            new_shipment_ids=new_shipment_ids,
            invalid_box_ids=invalid,
        )

    def load_delivery_progress(
        self,
        *,
        tenant_id: str,
        wave_picking_no: str,
        new_shipment_ids: frozenset[str],
        delivery_triggered_at: datetime,
    ) -> DeliveryProgress:
        del tenant_id, wave_picking_no, delivery_triggered_at
        world = self.store.load(self.thread_id)
        failed = tuple(
            sorted(
                box.id
                for box in world.boxes
                if box.fba_shipment_id not in new_shipment_ids or box.update_weight_flag != 1
            )
        )
        return DeliveryProgress(
            status=world.delivery_status,
            expected_count=len(world.boxes),
            completed_count=len(world.boxes) - len(failed),
            failed_box_ids=failed,
        )


class SimulatedLingxingPort(_CaseBoundAdapter):
    def find_new_sta_by_exact_name(
        self,
        *,
        sid: int,
        inbound_plan_name: str,
    ) -> NewStaContext:
        world = self.store.load(self.thread_id)
        if sid != world.new_sta.sid or inbound_plan_name != world.new_sta.inbound_plan_name:
            raise LingxingGatewayError(f"Simulated new STA not found: {inbound_plan_name}")
        return world.new_sta

    def list_shipment_ids(self, *, sid: int, inbound_plan_id: str) -> frozenset[str]:
        world = self.store.load(self.thread_id)
        if sid != world.new_sta.sid or inbound_plan_id != world.new_sta.inbound_plan_id:
            raise LingxingGatewayError(f"Simulated shipment plan not found: {inbound_plan_id}")
        return frozenset(world.shipment_ids)

    def get_task_status(self, *, sid: int, task_id: str) -> ExternalTaskStatus:
        world = self.store.load(self.thread_id)
        if sid != world.new_sta.sid or task_id != world.upload_task_id:
            raise LingxingGatewayError(f"Simulated task not found: {task_id}")
        return ExternalTaskStatus(
            task_id=task_id,
            status=world.upload_status,
            inbound_plan_id=world.new_sta.inbound_plan_id,
            error=world.upload_error,
        )


class SimulatedRepairRepository(_CaseBoundAdapter):
    def execute_remove_skus(
        self,
        *,
        tenant_id: str,
        plan: RemovalRepairPlan,
        approved_snapshot_hash: str,
        idempotency_key: str,
    ) -> RepairExecutionResult:
        del tenant_id
        world = self.store.load(self.thread_id)
        if existing := world.repair_executions.get(idempotency_key):
            return existing
        if approved_snapshot_hash != plan.snapshot_hash:
            return RepairExecutionResult(
                idempotency_key=idempotency_key,
                status=RepairStatus.STALE_SNAPSHOT,
                message="approved snapshot hash differs from plan",
            )

        delete_product_ids = set(plan.delete_product_ids)
        delete_detail_ids = set(plan.delete_detail_ids)
        delete_box_ids = set(plan.delete_empty_box_ids)
        retained_ids = set(plan.retained_product_ids)
        reset_box_ids = set(plan.reset_box_ids)
        world.products = [
            product.model_copy(
                update={
                    "inbound_plan_id": plan.new_sta.inbound_plan_id,
                    "inbound_plan_name": plan.new_sta.inbound_plan_name,
                    "packing_group_id": plan.new_sta.packing_group_id,
                }
            )
            if product.id in retained_ids
            else product
            for product in world.products
            if product.id not in delete_product_ids
        ]
        world.picking_details = [
            detail for detail in world.picking_details if detail.id not in delete_detail_ids
        ]
        world.boxes = [
            box.model_copy(
                update={
                    "fba_shipment_id": None,
                    "fba_box_id": None,
                    "fba_box_packing_id": None,
                    "fba_shipment_box_no": None,
                    "update_weight_flag": 0,
                }
            )
            if box.id in reset_box_ids
            else box
            for box in world.boxes
            if box.id not in delete_box_ids
        ]
        world.current_wave_inbound_plan_id = plan.new_sta.inbound_plan_id
        result = RepairExecutionResult(
            idempotency_key=idempotency_key,
            status=RepairStatus.APPLIED,
            deleted_product_count=len(delete_product_ids),
            deleted_detail_count=len(delete_detail_ids),
            deleted_box_count=len(delete_box_ids),
            migrated_product_count=len(retained_ids),
            reset_box_count=len(reset_box_ids),
        )
        world.repair_executions[idempotency_key] = result
        world.timeline.append(
            SimulationEvent(
                kind="repair_transaction_applied", details=result.model_dump(mode="json")
            )
        )
        self.store.save(world)
        return result

    def verify_repair(
        self,
        *,
        tenant_id: str,
        plan: RemovalRepairPlan,
    ) -> tuple[str, ...]:
        del tenant_id
        world = self.store.load(self.thread_id)
        errors: list[str] = []
        if world.current_wave_inbound_plan_id != plan.new_sta.inbound_plan_id:
            errors.append("wave was not migrated to the new STA")
        product_by_id = {product.id: product for product in world.products}
        if set(plan.delete_product_ids) & product_by_id.keys():
            errors.append("target product rows still exist")
        if set(plan.delete_detail_ids) & {detail.id for detail in world.picking_details}:
            errors.append("target picking details still exist")
        if set(plan.delete_empty_box_ids) & {box.id for box in world.boxes}:
            errors.append("empty boxes still exist")
        for product_id in plan.retained_product_ids:
            product = product_by_id.get(product_id)
            if product is None or product.inbound_plan_id != plan.new_sta.inbound_plan_id:
                errors.append(f"retained product {product_id} was not migrated")
        for box in world.boxes:
            if box.id in set(plan.reset_box_ids) and (
                box.fba_shipment_id is not None or box.update_weight_flag != 0
            ):
                errors.append(f"box {box.id} was not reset")
        return tuple(errors)


class SimulatedEventPublisher(_CaseBoundAdapter):
    def publish_upload_packing(
        self,
        *,
        wave_picking_no: str,
        idempotency_key: str,
    ) -> PublishedMessage:
        del wave_picking_no
        world = self.store.load(self.thread_id)
        if existing := _message_by_key(world.published_messages, idempotency_key):
            return existing
        world.upload_publish_count += 1
        world.upload_status = ProgressStatus.PENDING
        world.upload_task_id = f"SIM-UPLOAD-TASK-{world.upload_publish_count}"
        world.upload_error = None
        message = PublishedMessage(
            topic="sta_upload_packing",
            message_id=f"SIM-UPLOAD-MESSAGE-{world.upload_publish_count}",
            idempotency_key=idempotency_key,
        )
        world.published_messages.append(message)
        world.timeline.append(
            SimulationEvent(
                kind="upload_message_published", details=message.model_dump(mode="json")
            )
        )
        self.store.save(world)
        return message

    def publish_upload_delivery(
        self,
        *,
        wave_picking_no: str,
        inbound_plan_id: str,
        idempotency_key: str,
    ) -> PublishedMessage:
        del wave_picking_no, inbound_plan_id
        world = self.store.load(self.thread_id)
        if existing := _message_by_key(world.published_messages, idempotency_key):
            return existing
        world.delivery_publish_count += 1
        world.delivery_status = ProgressStatus.PENDING
        message = PublishedMessage(
            topic="upload_sta_delivery",
            message_id=f"SIM-DELIVERY-MESSAGE-{world.delivery_publish_count}",
            idempotency_key=idempotency_key,
        )
        world.published_messages.append(message)
        world.timeline.append(
            SimulationEvent(
                kind="delivery_message_published",
                details=message.model_dump(mode="json"),
            )
        )
        self.store.save(world)
        return message


def build_simulation_services(
    store: SimulationCaseStore,
    thread_id: str,
    explainer: PlanExplainer,
) -> RecoveryServices:
    """Bind all simulation ports to exactly one persisted case."""

    return RecoveryServices(
        queries=SimulatedQueryPort(store, thread_id),
        lingxing=SimulatedLingxingPort(store, thread_id),
        repair=SimulatedRepairRepository(store, thread_id),
        publisher=SimulatedEventPublisher(store, thread_id),
        explainer=explainer,
    )


def _detail_box_key(detail) -> tuple[str, str, int]:
    return detail.picking_list_no, detail.picking_box_no, detail.serial_number


def _box_key(box) -> tuple[str, str, int]:
    return box.picking_list_no, box.picking_box_no, box.serial_number


def _message_by_key(
    messages: list[PublishedMessage],
    idempotency_key: str,
) -> PublishedMessage | None:
    return next(
        (message for message in messages if message.idempotency_key == idempotency_key),
        None,
    )
