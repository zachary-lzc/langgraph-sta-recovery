from pathlib import Path

import pytest
from pydantic import ValidationError

from langgraph_sta_recovery.schemas import NewStaContext, OldStaContext
from langgraph_sta_recovery.simulation.config import SimulationSettings
from langgraph_sta_recovery.simulation.factory import build_simulation_world
from langgraph_sta_recovery.simulation.models import (
    ConfirmedSimulationInput,
    SimulationEvent,
    SimulationProfile,
    SimulationWorld,
)
from langgraph_sta_recovery.simulation.store import SimulationCaseStore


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


def test_factory_generates_target_retained_rows_and_boxes() -> None:
    world = build_simulation_world(
        thread_id="SIM-1",
        case_input=ConfirmedSimulationInput(
            old_sta_name="OLD",
            new_sta_name="NEW",
            target_skus=("SKU-A", "SKU-B"),
            reason="remove invalid products",
        ),
    )

    assert {product.sku for product in world.products} == {
        "SKU-A",
        "SKU-B",
        "SIM-RETAINED-SKU",
    }
    assert len(world.picking_details) == 3
    assert len(world.boxes) == 3
    assert all(product.inbound_plan_id == "SIM-OLD-PLAN-SIM-1" for product in world.products)
    assert world.initial_data["products"] == [
        product.model_dump(mode="json") for product in world.products
    ]
    assert world.timeline[0].kind == "case_created"


@pytest.mark.parametrize(
    ("profile", "expected_field", "expected_value"),
    [
        (SimulationProfile.SNAPSHOT_CHANGE, "mutate_snapshot_after_approval", True),
        (SimulationProfile.UPLOAD_RETRY, "upload_failures_before_success", 1),
        (SimulationProfile.MATCHING_DELAY, "matching_pending_checks", 1),
        (SimulationProfile.DELIVERY_FAILURE, "delivery_failures_before_success", 3),
    ],
)
def test_factory_maps_profiles_to_deterministic_behavior(
    profile: SimulationProfile,
    expected_field: str,
    expected_value: object,
) -> None:
    world = build_simulation_world(
        thread_id=f"SIM-{profile.value}",
        case_input=ConfirmedSimulationInput(
            old_sta_name="OLD",
            new_sta_name="NEW",
            target_skus=("SKU-A",),
            reason="exercise",
            profile=profile,
        ),
    )

    assert getattr(world.behavior, expected_field) == expected_value


def test_case_store_round_trips_and_lists_isolated_worlds(tmp_path: Path) -> None:
    store = SimulationCaseStore(tmp_path)
    first = build_simulation_world(
        thread_id="SIM-2",
        case_input=ConfirmedSimulationInput(
            old_sta_name="OLD-2",
            new_sta_name="NEW-2",
            target_skus=("SKU-B",),
            reason="second",
        ),
    )
    second = build_simulation_world(
        thread_id="SIM-1",
        case_input=ConfirmedSimulationInput(
            old_sta_name="OLD-1",
            new_sta_name="NEW-1",
            target_skus=("SKU-A",),
            reason="first",
        ),
    )

    store.save(first)
    store.save(second)

    assert store.load("SIM-1") == second
    assert [world.thread_id for world in store.list_cases()] == ["SIM-1", "SIM-2"]
    assert list((tmp_path / "cases").glob("*.tmp")) == []
