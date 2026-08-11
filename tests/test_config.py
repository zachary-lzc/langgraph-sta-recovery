from pathlib import Path

import pytest
from pydantic import ValidationError

from langgraph_sta_recovery.config import RuntimeSettings
from langgraph_sta_recovery.observability.langsmith import configure_langsmith


def valid_values() -> dict[str, object]:
    return {
        "mysql_url": "mysql+pymysql://user:password@127.0.0.1:3306/storage",
        "lingxing_base_url": "http://127.0.0.1:8080",
        "pulsar_service_url": "pulsar://127.0.0.1:6650",
        "zhipu_api_key": "test-secret",
        "zhipu_base_url": "https://open.bigmodel.cn/api/paas/v4/",
        "zhipu_chat_model": "glm-4-flash",
        "checkpoint_db_path": Path(".data/test.sqlite"),
    }


def test_runtime_settings_require_real_integration_values() -> None:
    with pytest.raises(ValidationError):
        RuntimeSettings(_env_file=None)


def test_secret_values_are_not_in_repr() -> None:
    settings = RuntimeSettings(_env_file=None, **valid_values())

    assert "test-secret" not in repr(settings)
    assert "password" not in repr(settings)


def test_database_writes_are_disabled_by_default() -> None:
    settings = RuntimeSettings(_env_file=None, **valid_values())

    assert settings.allow_database_writes is False


def test_observability_is_safe_and_disabled_by_default() -> None:
    settings = RuntimeSettings(_env_file=None, **valid_values())

    assert settings.observability_enabled is False
    assert settings.observability_include_payloads is False


def test_enabling_langsmith_requires_api_key() -> None:
    settings = RuntimeSettings(
        _env_file=None,
        **valid_values(),
        observability_enabled=True,
    )

    with pytest.raises(ValueError, match="LANGSMITH_API_KEY"):
        configure_langsmith(settings)


def test_langsmith_configuration_hides_payloads_by_default(monkeypatch) -> None:
    for name in (
        "LANGSMITH_TRACING",
        "LANGSMITH_API_KEY",
        "LANGSMITH_PROJECT",
        "LANGSMITH_ENDPOINT",
        "LANGSMITH_HIDE_INPUTS",
        "LANGSMITH_HIDE_OUTPUTS",
    ):
        monkeypatch.delenv(name, raising=False)
    settings = RuntimeSettings(
        _env_file=None,
        **valid_values(),
        observability_enabled=True,
        langsmith_api_key="trace-secret",
        langsmith_project="sta-recovery-test",
    )
    environment: dict[str, str] = {}

    observability = configure_langsmith(settings, environment=environment)

    assert observability.status["enabled"] is True
    assert observability.status["payload_capture"] == "hidden"
    assert observability.status.get("api_key") is None
    assert environment["LANGSMITH_HIDE_INPUTS"] == "true"
    assert environment["LANGSMITH_HIDE_OUTPUTS"] == "true"
    assert "LANGSMITH_TRACING" not in __import__("os").environ
