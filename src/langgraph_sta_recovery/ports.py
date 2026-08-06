"""Dependency inversion boundaries used by the workflow."""

from datetime import datetime
from typing import Protocol

from langgraph_sta_recovery.schemas import (
    BoxMatchingProgress,
    DeliveryProgress,
    ExternalTaskStatus,
    NewStaContext,
    OldStaContext,
    PublishedMessage,
    RemovalRepairPlan,
    RepairExecutionResult,
    RepairSnapshot,
    UploadProgress,
)


class StaRecoveryQueryPort(Protocol):
    def load_old_sta_context(self, *, tenant_id: str, old_sta_name: str) -> OldStaContext: ...

    def load_repair_snapshot(
        self,
        *,
        tenant_id: str,
        inbound_plan_id: str,
        target_skus: tuple[str, ...],
    ) -> RepairSnapshot: ...

    def load_upload_progress(
        self,
        *,
        tenant_id: str,
        wave_picking_no: str,
        new_inbound_plan_id: str,
        baseline_task_id: str | None,
    ) -> UploadProgress: ...

    def load_box_matching_progress(
        self,
        *,
        tenant_id: str,
        wave_picking_no: str,
        new_shipment_ids: frozenset[str],
    ) -> BoxMatchingProgress: ...

    def load_delivery_progress(
        self,
        *,
        tenant_id: str,
        wave_picking_no: str,
        new_shipment_ids: frozenset[str],
        delivery_triggered_at: datetime,
    ) -> DeliveryProgress: ...


class LingxingStaQueryPort(Protocol):
    def find_new_sta_by_exact_name(
        self,
        *,
        sid: int,
        inbound_plan_name: str,
    ) -> NewStaContext: ...

    def list_shipment_ids(self, *, sid: int, inbound_plan_id: str) -> frozenset[str]: ...

    def get_task_status(self, *, sid: int, task_id: str) -> ExternalTaskStatus: ...


class StaRepairRepository(Protocol):
    def execute_remove_skus(
        self,
        *,
        tenant_id: str,
        plan: RemovalRepairPlan,
        approved_snapshot_hash: str,
        idempotency_key: str,
    ) -> RepairExecutionResult: ...

    def verify_repair(self, *, tenant_id: str, plan: RemovalRepairPlan) -> tuple[str, ...]: ...


class StaRecoveryEventPublisher(Protocol):
    def publish_upload_packing(
        self,
        *,
        wave_picking_no: str,
        idempotency_key: str,
    ) -> PublishedMessage: ...

    def publish_upload_delivery(
        self,
        *,
        wave_picking_no: str,
        inbound_plan_id: str,
        idempotency_key: str,
    ) -> PublishedMessage: ...


class PlanExplainer(Protocol):
    def explain(self, plan: RemovalRepairPlan) -> str: ...

