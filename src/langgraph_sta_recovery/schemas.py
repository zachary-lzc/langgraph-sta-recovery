"""Immutable domain values shared by graph nodes and integration adapters."""

from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class FrozenModel(BaseModel):
    """Base value object with immutable fields."""

    model_config = ConfigDict(frozen=True)


class ApprovalStatus(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    REVISION_REQUIRED = "revision_required"


class WorkflowStage(StrEnum):
    INTAKE = "intake"
    INVESTIGATION = "investigation"
    APPROVAL = "approval"
    REPAIR = "repair"
    UPLOAD_WAIT = "upload_wait"
    DELIVERY_WAIT = "delivery_wait"
    MANUAL = "manual"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


class ProgressStatus(StrEnum):
    NOT_STARTED = "not_started"
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class MatchingStatus(StrEnum):
    NOT_STARTED = "not_started"
    PENDING = "pending"
    MATCHED = "matched"
    FAILED = "failed"


class RepairStatus(StrEnum):
    NOT_STARTED = "not_started"
    APPLIED = "applied"
    STALE_SNAPSHOT = "stale_snapshot"
    FAILED = "failed"


class RepairMode(StrEnum):
    REMOVE_SKUS = "remove_skus"
    FULL_STA_MIGRATION = "full_sta_migration"


class WarehouseOperationStatus(StrEnum):
    COMPLETED = "completed"
    NOT_STARTED = "not_started"
    UNKNOWN = "unknown"


class ManualReasonCode(StrEnum):
    WAREHOUSE_STATUS_CONFIRMATION_REQUIRED = (
        "warehouse_operation_status_confirmation_required"
    )


class OldStaContext(FrozenModel):
    wave_id: int
    wave_picking_no: str
    inbound_plan_id: str
    inbound_plan_name: str
    sid: int
    sta_rule_compliant: int
    task_id: str | None = None
    upload: int | None = None


class NewStaContext(FrozenModel):
    inbound_plan_id: str
    inbound_plan_name: str
    sid: int
    packing_group_id: str
    status: str


class ProductSnapshot(FrozenModel):
    id: int
    sku: str
    inbound_plan_id: str
    inbound_plan_name: str
    packing_group_id: str | None = None
    shipment_plan_quantity: int
    sid: int


class PickingDetailSnapshot(FrozenModel):
    id: int
    shipments_plan_product_id: int
    wave_picking_no: str
    picking_list_no: str
    picking_box_no: str
    serial_number: int
    total_number: int


class BoxSnapshot(FrozenModel):
    id: int
    wave_picking_no: str
    picking_list_no: str
    picking_box_no: str
    serial_number: int
    fba_shipment_id: str | None = None
    fba_box_id: str | None = None
    fba_box_packing_id: str | None = None
    fba_shipment_box_no: str | None = None
    local_box_id: str | None = None
    update_weight_flag: int = 0


class RepairSnapshot(FrozenModel):
    old_sta: OldStaContext
    products: tuple[ProductSnapshot, ...]
    target_products: tuple[ProductSnapshot, ...]
    target_details: tuple[PickingDetailSnapshot, ...]
    boxes: tuple[BoxSnapshot, ...]
    empty_box_ids: tuple[int, ...] = ()


class RemovalRepairPlan(FrozenModel):
    exception_id: str
    proposal_version: int
    snapshot_hash: str
    old_sta: OldStaContext
    new_sta: NewStaContext
    target_skus: tuple[str, ...]
    delete_product_ids: tuple[int, ...]
    delete_detail_ids: tuple[int, ...]
    delete_empty_box_ids: tuple[int, ...]
    retained_product_ids: tuple[int, ...]
    reset_box_ids: tuple[int, ...]
    repair_mode: RepairMode = RepairMode.REMOVE_SKUS


class SqlAffectedIds(FrozenModel):
    delete_product_ids: tuple[int, ...]
    delete_detail_ids: tuple[int, ...]
    delete_empty_box_ids: tuple[int, ...]
    retained_product_ids: tuple[int, ...]
    reset_box_ids: tuple[int, ...]


class SqlPreview(FrozenModel):
    mode: Literal["simulation_preview"] = "simulation_preview"
    proposal_version: int
    snapshot_hash: str
    affected_ids: SqlAffectedIds
    logic_summary: tuple[str, ...]
    parameterized_sql: str
    parameters: dict[str, Any]
    expanded_sql: str
    statement_count: int
    warnings: tuple[str, ...]


class ValidationResult(FrozenModel):
    valid: bool
    errors: tuple[str, ...] = ()


class RepairExecutionResult(FrozenModel):
    idempotency_key: str
    status: RepairStatus
    deleted_product_count: int = 0
    deleted_detail_count: int = 0
    deleted_box_count: int = 0
    migrated_product_count: int = 0
    reset_box_count: int = 0
    message: str = ""


class ExternalTaskStatus(FrozenModel):
    task_id: str
    status: ProgressStatus
    inbound_plan_id: str | None = None
    error: str | None = None


class UploadProgress(FrozenModel):
    status: ProgressStatus
    task_id: str | None = None
    error: str | None = None


class BoxMatchingProgress(FrozenModel):
    status: MatchingStatus
    expected_count: int
    matched_count: int
    new_shipment_ids: frozenset[str] = Field(default_factory=frozenset)
    invalid_box_ids: tuple[int, ...] = ()


class DeliveryProgress(FrozenModel):
    status: ProgressStatus
    expected_count: int
    completed_count: int
    failed_box_ids: tuple[int, ...] = ()


class PublishedMessage(FrozenModel):
    topic: str
    message_id: str
    idempotency_key: str


class WaitRequest(FrozenModel):
    kind: str
    exception_id: str
    next_check_at: datetime
    attempts: int
    message: str
