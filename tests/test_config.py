from pathlib import Path

import pytest
from pydantic import ValidationError

from langgraph_sta_recovery.config import RuntimeSettings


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
