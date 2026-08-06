from pathlib import Path

import pytest
from pydantic import ValidationError

from langgraph_sta_recovery.schemas import NewStaContext, OldStaContext
from langgraph_sta_recovery.simulation.config import SimulationSettings
from langgraph_sta_recovery.simulation.models import (
    ConfirmedSimulationInput,
    SimulationEvent,
    SimulationWorld,
)


def test_simulation_settings_need_no_production_configuration(tmp_path: Path) -> None:
    settings = SimulationSettings(
        _env_file=None,
        zhipu_api_key="test-key",
        zhipu_base_url="https://example.com/v1/",
        zhipu_chat_model="glm-test",
        simulation_root=tmp_path,
    )

    assert not hasattr(settings, "mysql_url")
    assert not hasattr(settings, "lingxing_base_url")
    assert not hasattr(settings, "pulsar_service_url")
    assert settings.checkpoint_path == tmp_path / "checkpoints.sqlite"


def test_confirmed_case_requires_different_sta_names() -> None:
    with pytest.raises(ValidationError, match="must differ"):
        ConfirmedSimulationInput(
            old_sta_name="SAME",
            new_sta_name="SAME",
            target_skus=("SKU-A",),
            reason="remove invalid sku",
        )


@pytest.mark.parametrize(
    ("target_skus", "reason", "expected_message"),
    [
        ((), "remove", "target SKU"),
        (("SKU-A",), "", "reason"),
    ],
)
def test_confirmed_case_rejects_missing_business_fields(
    target_skus: tuple[str, ...],
    reason: str,
    expected_message: str,
) -> None:
    with pytest.raises(ValidationError, match=expected_message):
        ConfirmedSimulationInput(
            old_sta_name="OLD",
            new_sta_name="NEW",
            target_skus=target_skus,
            reason=reason,
        )


def test_simulation_world_round_trips_without_sharing_mutable_defaults() -> None:
    case = ConfirmedSimulationInput(
        old_sta_name="OLD",
        new_sta_name="NEW",
        target_skus=("SKU-A",),
        reason="remove",
    )
    old_sta = OldStaContext(
        wave_id=1,
        wave_picking_no="SIM-WP-1",
        inbound_plan_id="SIM-OLD-ID",
        inbound_plan_name="OLD",
        sid=1001,
        sta_rule_compliant=1,
    )
    new_sta = NewStaContext(
        inbound_plan_id="SIM-NEW-ID",
        inbound_plan_name="NEW",
        sid=1001,
        packing_group_id="SIM-GROUP",
        status="WORKING",
    )
    left = SimulationWorld(
        thread_id="SIM-1",
        case_input=case,
        old_sta=old_sta,
        new_sta=new_sta,
        current_wave_inbound_plan_id=old_sta.inbound_plan_id,
    )
    right = SimulationWorld(
        thread_id="SIM-2",
        case_input=case,
        old_sta=old_sta,
        new_sta=new_sta,
        current_wave_inbound_plan_id=old_sta.inbound_plan_id,
    )

    left.timeline.append(SimulationEvent(kind="case_created"))

    assert right.timeline == []
    assert SimulationWorld.model_validate_json(left.model_dump_json()) == left
