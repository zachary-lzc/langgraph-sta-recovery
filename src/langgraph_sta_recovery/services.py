"""Runtime dependency container injected into workflow node factories."""

from dataclasses import dataclass

from langgraph_sta_recovery.ports import (
    LingxingStaQueryPort,
    PlanExplainer,
    StaRecoveryEventPublisher,
    StaRecoveryQueryPort,
    StaRepairRepository,
)


@dataclass(frozen=True)
class RecoveryServices:
    queries: StaRecoveryQueryPort
    lingxing: LingxingStaQueryPort
    repair: StaRepairRepository
    publisher: StaRecoveryEventPublisher
    explainer: PlanExplainer
