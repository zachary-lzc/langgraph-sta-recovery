"""Pydantic values persisted by the production-isolated simulation runtime."""

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Self

from pydantic import BaseModel, Field, field_validator, model_validator

from langgraph_sta_recovery.schemas import (
    BoxSnapshot,
    NewStaContext,
    OldStaContext,
    PickingDetailSnapshot,
    ProductSnapshot,
    ProgressStatus,
    PublishedMessage,
    RepairExecutionResult,
    RepairMode,
    WarehouseOperationStatus,
)


class SimulationProfile(StrEnum):
    SUCCESS = "success"
    SNAPSHOT_CHANGE = "snapshot_change"
    UPLOAD_RETRY = "upload_retry"
    MATCHING_DELAY = "matching_delay"
    DELIVERY_FAILURE = "delivery_failure"


class ConfirmedSimulationInput(BaseModel):
    """Operator-confirmed business keys used to seed one synthetic case."""

    old_sta_name: str
    new_sta_name: str
    target_skus: tuple[str, ...]
    reason: str
    repair_mode: RepairMode = RepairMode.REMOVE_SKUS
    warehouse_operation_status: WarehouseOperationStatus = WarehouseOperationStatus.UNKNOWN
    profile: SimulationProfile = SimulationProfile.SUCCESS

    @field_validator("old_sta_name", "new_sta_name", "reason")
    @classmethod
    def require_text(cls, value: str, info) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError(f"{info.field_name} is required")
        return normalized

    @field_validator("target_skus")
    @classmethod
    def normalize_target_skus(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(dict.fromkeys(sku.strip() for sku in value if sku.strip()))

    @model_validator(mode="after")
    def require_different_sta_names(self) -> Self:
        if self.old_sta_name == self.new_sta_name:
            raise ValueError("old and new STA names must differ")
        if self.repair_mode is RepairMode.REMOVE_SKUS and not self.target_skus:
            raise ValueError("remove_skus requires at least one target SKU")
        if self.repair_mode is RepairMode.FULL_STA_MIGRATION and self.target_skus:
            raise ValueError("full_sta_migration must not include target SKUs")
        return self


class SimulationIntakeDraft(BaseModel):
    """Untrusted model extraction that may intentionally contain missing fields."""

    old_sta_name: str | None = None
    new_sta_name: str | None = None
    target_skus: tuple[str, ...] = ()
    reason: str | None = None
    repair_mode: RepairMode | None = None
    warehouse_operation_status: WarehouseOperationStatus | None = None
    profile: SimulationProfile = SimulationProfile.SUCCESS

    @field_validator("old_sta_name", "new_sta_name", "reason")
    @classmethod
    def normalize_optional_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return value.strip() or None

    @field_validator("target_skus", mode="before")
    @classmethod
    def normalize_optional_skus(cls, value: Any) -> tuple[str, ...]:
        if value is None:
            return ()
        if isinstance(value, (str, dict)):
            value = (value,)
        normalized: list[str] = []
        for item in value:
            raw_sku = item.get("sku") if isinstance(item, dict) else item
            if raw_sku is None:
                continue
            sku = str(raw_sku).strip()
            if sku and sku not in normalized:
                normalized.append(sku)
        return tuple(normalized)

    @field_validator("profile", mode="before")
    @classmethod
    def default_missing_profile(cls, value):
        return value or SimulationProfile.SUCCESS

    def missing_fields(self) -> tuple[str, ...]:
        missing: list[str] = []
        if not self.old_sta_name:
            missing.append("old_sta_name")
        if not self.new_sta_name:
            missing.append("new_sta_name")
        if self.repair_mode is None:
            missing.append("repair_mode")
        if self.repair_mode is RepairMode.REMOVE_SKUS and not self.target_skus:
            missing.append("target_skus")
        if self.warehouse_operation_status is None:
            missing.append("warehouse_operation_status")
        if not self.reason:
            missing.append("reason")
        return tuple(missing)

    def to_confirmed(self) -> ConfirmedSimulationInput:
        missing = self.missing_fields()
        if missing:
            raise ValueError(f"Missing simulation fields: {', '.join(missing)}")
        return ConfirmedSimulationInput(
            old_sta_name=self.old_sta_name or "",
            new_sta_name=self.new_sta_name or "",
            target_skus=self.target_skus,
            reason=self.reason or "",
            repair_mode=self.repair_mode or RepairMode.REMOVE_SKUS,
            warehouse_operation_status=(
                self.warehouse_operation_status or WarehouseOperationStatus.UNKNOWN
            ),
            profile=self.profile,
        )


class SimulationBehavior(BaseModel):
    """Deterministic external-system behavior selected for one exercise."""

    mutate_snapshot_after_approval: bool = False
    upload_failures_before_success: int = 0
    upload_pending_checks: int = 0
    matching_pending_checks: int = 0
    delivery_failures_before_success: int = 0
    delivery_pending_checks: int = 0


class SimulationEvent(BaseModel):
    kind: str
    details: dict[str, Any] = Field(default_factory=dict)
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class GraphProgressEvent(BaseModel):
    """Safe, compact progress emitted after a graph node or interrupt."""

    node_name: str
    stage: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)


class SimulationWorld(BaseModel):
    """Mutable synthetic business world backing all simulation ports."""

    thread_id: str
    case_input: ConfirmedSimulationInput
    old_sta: OldStaContext
    new_sta: NewStaContext
    current_wave_inbound_plan_id: str
    behavior: SimulationBehavior = Field(default_factory=SimulationBehavior)
    products: list[ProductSnapshot] = Field(default_factory=list)
    picking_details: list[PickingDetailSnapshot] = Field(default_factory=list)
    boxes: list[BoxSnapshot] = Field(default_factory=list)
    initial_data: dict[str, Any] = Field(default_factory=dict)
    shipment_ids: set[str] = Field(default_factory=set)
    upload_status: ProgressStatus = ProgressStatus.NOT_STARTED
    upload_task_id: str | None = None
    upload_error: str | None = None
    upload_publish_count: int = 0
    upload_check_count: int = 0
    matching_check_count: int = 0
    delivery_status: ProgressStatus = ProgressStatus.NOT_STARTED
    delivery_publish_count: int = 0
    delivery_check_count: int = 0
    published_messages: list[PublishedMessage] = Field(default_factory=list)
    repair_executions: dict[str, RepairExecutionResult] = Field(default_factory=dict)
    snapshot_load_count: int = 0
    snapshot_mutation_applied: bool = False
    timeline: list[SimulationEvent] = Field(default_factory=list)
