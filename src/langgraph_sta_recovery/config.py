"""Runtime configuration loaded from a local, untracked ``.env`` file."""

from pathlib import Path

from pydantic import AnyHttpUrl, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class RuntimeSettings(BaseSettings):
    """Real integration settings.

    Tests instantiate this class with ``_env_file=None`` so they can never
    discover a developer's local database or service credentials implicitly.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    mysql_url: SecretStr
    lingxing_base_url: AnyHttpUrl
    lingxing_forwarded_for: str | None = None
    lingxing_auth_token: SecretStr | None = None
    pulsar_service_url: str
    pulsar_auth_token: SecretStr | None = None
    pulsar_upload_topic: str = "sta_upload_packing"
    pulsar_delivery_topic: str = "upload_sta_delivery"
    zhipu_api_key: SecretStr
    zhipu_base_url: AnyHttpUrl
    zhipu_chat_model: str
    checkpoint_db_path: Path = Path(".data/checkpoints.sqlite")
    conversation_db_path: Path = Path(".data/conversations.sqlite")
    api_host: str = "127.0.0.1"
    api_port: int = 8091
    allow_database_writes: bool = False
    live_write_allowed_thread_ids: str = ""
    observability_enabled: bool = False
    observability_include_payloads: bool = False
    langfuse_public_key: SecretStr | None = None
    langfuse_secret_key: SecretStr | None = None
    langfuse_base_url: AnyHttpUrl = "http://127.0.0.1:3000"
    langfuse_tracing_environment: str = "development"
    langfuse_project_id: str | None = None
    langfuse_viewer_base_url: AnyHttpUrl | None = None

    @property
    def live_write_allowed_threads(self) -> frozenset[str]:
        """Return normalized case ids that may cross the live-write gate."""

        return frozenset(
            item.strip() for item in self.live_write_allowed_thread_ids.split(",") if item.strip()
        )


def load_runtime_settings() -> RuntimeSettings:
    """Load real runtime settings from environment variables and ``.env``."""

    return RuntimeSettings()
