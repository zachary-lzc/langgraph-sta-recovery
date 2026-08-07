from pathlib import Path
from types import SimpleNamespace

from langgraph_sta_recovery.schemas import WarehouseOperationStatus
from langgraph_sta_recovery.simulation.config import SimulationSettings
from langgraph_sta_recovery.simulation.console import run_simulation_console
from langgraph_sta_recovery.simulation.models import ConfirmedSimulationInput
from langgraph_sta_recovery.simulation.store import SimulationCaseStore


class FakeZhipuModel:
    def bind(self, **kwargs):
        return self

    def invoke(self, prompt):
        return SimpleNamespace(content="这是只基于确定性计划生成的模拟说明。")


def test_simulation_runtime_never_constructs_production_adapters(
    tmp_path: Path,
    monkeypatch,
) -> None:
    def forbidden(*args, **kwargs):
        raise AssertionError("production adapter constructed")

    monkeypatch.setattr(
        "langgraph_sta_recovery.adapters.mysql.SqlAlchemyStaRepository.from_url",
        forbidden,
    )
    monkeypatch.setattr(
        "langgraph_sta_recovery.adapters.lingxing.LingxingGatewayClient.__init__",
        forbidden,
    )
    monkeypatch.setattr(
        "langgraph_sta_recovery.adapters.pulsar.PulsarEventPublisher.__init__",
        forbidden,
    )
    monkeypatch.setattr(
        "langgraph_sta_recovery.runtime.open_runtime_resources",
        forbidden,
    )
    monkeypatch.setattr(
        "langgraph_sta_recovery.simulation.console.build_zhipu_chat_model",
        lambda **kwargs: FakeZhipuModel(),
    )

    def run_one_case(console) -> None:
        result = console.runner.start(
            case_input=ConfirmedSimulationInput(
                old_sta_name="OLD",
                new_sta_name="NEW",
                target_skus=("SKU-A",),
                reason="safety exercise",
                warehouse_operation_status=WarehouseOperationStatus.COMPLETED,
            ),
            thread_id="SIM-SAFETY",
        )
        assert result.interrupt_kind == "approval"

    monkeypatch.setattr(
        "langgraph_sta_recovery.simulation.console.SimulationConsole.run",
        run_one_case,
    )
    settings = SimulationSettings(
        _env_file=None,
        zhipu_api_key="secret-must-not-be-persisted",
        zhipu_base_url="https://example.com/v1/",
        zhipu_chat_model="glm-test",
        simulation_root=tmp_path,
    )

    run_simulation_console(settings)

    case_text = SimulationCaseStore(tmp_path).case_path("SIM-SAFETY").read_text(encoding="utf-8")
    assert "secret-must-not-be-persisted" not in case_text
    assert settings.checkpoint_path.exists()
