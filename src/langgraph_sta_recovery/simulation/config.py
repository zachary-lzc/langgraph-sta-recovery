"""Settings for simulation mode, intentionally excluding production integrations."""

from pathlib import Path

from pydantic import AnyHttpUrl, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class SimulationSettings(BaseSettings):
    """Only the model and local paths available to the simulation runtime."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    zhipu_api_key: SecretStr
    zhipu_base_url: AnyHttpUrl
    zhipu_chat_model: str
    simulation_root: Path = Path(".data/simulation")
    simulation_operator: str = "simulation-operator"

    @property
    def checkpoint_path(self) -> Path:
        return self.simulation_root / "checkpoints.sqlite"


def load_simulation_settings() -> SimulationSettings:
    """Load only the fields required by the local simulation console."""

    return SimulationSettings()
