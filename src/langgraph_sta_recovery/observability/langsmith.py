"""Secure LangSmith configuration and LangGraph run metadata."""

import os
from collections.abc import Iterator, MutableMapping
from contextlib import contextmanager
from typing import Any

from langgraph_sta_recovery.config import RuntimeSettings
from langgraph_sta_recovery.observability import DisabledObservability


class LangSmithObservability:
    """Describe and enrich LangGraph runs traced by the LangSmith integration."""

    def __init__(self, settings: RuntimeSettings) -> None:
        self._project = settings.langsmith_project
        self._viewer_url = str(settings.langsmith_viewer_url)
        self._include_payloads = settings.observability_include_payloads

    @property
    def status(self) -> dict[str, Any]:
        return {
            "provider": "langsmith",
            "enabled": True,
            "project": self._project,
            "payload_capture": "full" if self._include_payloads else "hidden",
            "viewer_url": self._viewer_url,
            "thread_grouping": "thread_id",
        }

    @contextmanager
    def trace_scope(self, thread_id: str, operation: str) -> Iterator[None]:
        del thread_id, operation
        yield

    def invocation_config(self, thread_id: str, operation: str) -> dict[str, Any]:
        return {
            "run_name": f"sta-recovery.{operation}",
            "tags": ["sta-recovery", "langgraph", operation],
            "metadata": {
                "thread_id": thread_id,
                "operation": operation,
                "service": "sta-recovery",
                "framework": "langgraph",
            },
        }


def configure_langsmith(
    settings: RuntimeSettings,
    *,
    environment: MutableMapping[str, str] | None = None,
):
    """Configure LangSmith from validated settings without exposing credentials."""

    target_environment = os.environ if environment is None else environment
    if not settings.observability_enabled:
        target_environment["LANGSMITH_TRACING"] = "false"
        return DisabledObservability(provider="langsmith")
    if settings.langsmith_api_key is None:
        raise ValueError("LANGSMITH_API_KEY is required when observability is enabled")

    include_payloads = settings.observability_include_payloads
    target_environment.update(
        {
            "LANGSMITH_TRACING": "true",
            "LANGSMITH_API_KEY": settings.langsmith_api_key.get_secret_value(),
            "LANGSMITH_PROJECT": settings.langsmith_project,
            "LANGSMITH_ENDPOINT": str(settings.langsmith_endpoint),
            "LANGSMITH_HIDE_INPUTS": "false" if include_payloads else "true",
            "LANGSMITH_HIDE_OUTPUTS": "false" if include_payloads else "true",
        }
    )
    return LangSmithObservability(settings)
