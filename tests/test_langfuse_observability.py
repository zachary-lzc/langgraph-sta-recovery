from contextlib import contextmanager
from pathlib import Path

from langgraph_sta_recovery.config import RuntimeSettings
from langgraph_sta_recovery.observability.langfuse import (
    configure_langfuse,
    mask_span_attributes,
)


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


class FakeClient:
    def __init__(self) -> None:
        self.flush_count = 0

    def flush(self) -> None:
        self.flush_count += 1


class FakeSdkFactory:
    def __init__(self) -> None:
        self.client = FakeClient()
        self.handler = object()
        self.settings = None
        self.scopes: list[dict] = []

    def __call__(self, settings):
        self.settings = settings

        @contextmanager
        def propagate_attributes(**attributes):
            self.scopes.append(attributes)
            yield

        return self.client, self.handler, propagate_attributes


def test_default_span_mask_removes_business_payload_but_keeps_node_identity() -> None:
    replacements = mask_span_attributes(
        {
            "langfuse.observation.name": "build_sql_preview",
            "langfuse.observation.metadata.langgraph_node": "build_sql_preview",
            "langfuse.observation.metadata.langgraph_step": 6,
            "input.value": '{"old_sta_name":"RP-SECRET","sku":"SKU-SECRET"}',
            "output.value": '{"sql":"DELETE FROM secret_table"}',
            "langfuse.observation.metadata": '{"approval_comment":"secret"}',
            "langfuse.observation.metadata.thread_id": "CASE-SECRET",
            "exception.type": "RepositoryError",
            "exception.message": "database row contained RP-SECRET",
        }
    )

    assert "langfuse.observation.name" not in replacements
    assert "langfuse.observation.metadata.langgraph_node" not in replacements
    assert "langfuse.observation.metadata.langgraph_step" not in replacements
    assert "exception.type" not in replacements
    assert replacements["input.value"] == "[REDACTED]"
    assert replacements["output.value"] == "[REDACTED]"
    assert replacements["langfuse.observation.metadata"] == "[REDACTED]"
    assert replacements["langfuse.observation.metadata.thread_id"] == "[REDACTED]"
    assert replacements["exception.message"] == "[REDACTED]"
    assert "RP-SECRET" not in repr(replacements)


def test_provider_groups_start_and_resume_under_case_session() -> None:
    factory = FakeSdkFactory()
    settings = RuntimeSettings(
        _env_file=None,
        **valid_values(),
        observability_enabled=True,
        langfuse_public_key="pk-test",
        langfuse_secret_key="sk-test",
        langfuse_tracing_environment="test",
    )
    provider = configure_langfuse(settings, sdk_factory=factory)

    with provider.trace_scope("CASE-1", "start"):
        start_config = provider.invocation_config("CASE-1", "start")
    with provider.trace_scope("CASE-1", "resume"):
        resume_config = provider.invocation_config("CASE-1", "resume")

    assert [scope["session_id"] for scope in factory.scopes] == ["CASE-1", "CASE-1"]
    assert [scope["metadata"]["operation"] for scope in factory.scopes] == [
        "start",
        "resume",
    ]
    assert start_config["callbacks"] == [factory.handler]
    assert resume_config["metadata"]["thread_id"] == "CASE-1"
    assert provider.status["payload_capture"] == "hidden"
    assert "secret_key" not in provider.status

    provider.close()
    assert factory.client.flush_count == 1
