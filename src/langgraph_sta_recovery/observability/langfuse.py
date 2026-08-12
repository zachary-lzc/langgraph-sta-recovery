"""Self-hosted Langfuse integration with safe-by-default trace export."""

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from langgraph_sta_recovery.config import RuntimeSettings
from langgraph_sta_recovery.observability import DisabledObservability

_REDACTED = "[REDACTED]"
_SENSITIVE_ATTRIBUTE_PARTS = (
    "input",
    "output",
    "prompt",
    "completion",
    "message",
    "metadata",
    "sql",
    "statement",
    "query",
    "request.body",
    "response.body",
    "exception.message",
    "exception.stacktrace",
)
_SAFE_STRUCTURAL_METADATA_ATTRIBUTES = frozenset(
    {
        # Langfuse needs these non-business values to rebuild the Agent Graph.
        # All other metadata remains hidden by default.
        "langfuse.observation.metadata.langgraph_node",
        "langfuse.observation.metadata.langgraph_step",
    }
)


def mask_span_attributes(attributes: Mapping[str, Any]) -> dict[str, str]:
    """Return sparse OTEL replacements for fields that can contain business data."""

    return {
        key: _REDACTED
        for key in attributes
        if key.lower() not in _SAFE_STRUCTURAL_METADATA_ATTRIBUTES
        and any(part in key.lower() for part in _SENSITIVE_ATTRIBUTE_PARTS)
    }


class LangfuseObservability:
    """Inject a Langfuse callback and group runs by the existing case thread id."""

    def __init__(
        self,
        settings: RuntimeSettings,
        *,
        client: Any,
        handler: Any,
        propagate_attributes: Callable[..., Any],
    ) -> None:
        self._client = client
        self._handler = handler
        self._propagate_attributes = propagate_attributes
        self._environment = settings.langfuse_tracing_environment
        self._viewer_url = str(settings.langfuse_base_url)
        self._include_payloads = settings.observability_include_payloads

    @property
    def status(self) -> dict[str, Any]:
        return {
            "provider": "langfuse",
            "enabled": True,
            "environment": self._environment,
            "payload_capture": "full" if self._include_payloads else "hidden",
            "viewer_url": self._viewer_url,
            "thread_grouping": "session_id",
        }

    @contextmanager
    def trace_scope(self, thread_id: str, operation: str) -> Iterator[None]:
        with self._propagate_attributes(
            trace_name=f"STA recovery {operation}",
            session_id=thread_id,
            tags=["sta-recovery", "langgraph", operation],
            metadata={
                "thread_id": thread_id,
                "operation": operation,
                "service": "sta-recovery",
                "framework": "langgraph",
            },
        ):
            yield

    def invocation_config(self, thread_id: str, operation: str) -> dict[str, Any]:
        return {
            "callbacks": [self._handler],
            "run_name": f"sta-recovery.{operation}",
            "tags": ["sta-recovery", "langgraph", operation],
            "metadata": {
                "thread_id": thread_id,
                "operation": operation,
                "service": "sta-recovery",
                "framework": "langgraph",
            },
        }

    def close(self) -> None:
        self._client.flush()


def configure_langfuse(
    settings: RuntimeSettings,
    *,
    sdk_factory: Callable[[RuntimeSettings], tuple[Any, Any, Callable[..., Any]]] | None = None,
):
    """Build a lazy Langfuse provider from validated local settings."""

    if not settings.observability_enabled:
        return DisabledObservability(provider="langfuse")
    if settings.langfuse_public_key is None or settings.langfuse_secret_key is None:
        raise ValueError(
            "LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY are required when observability is enabled"
        )
    factory = sdk_factory or _create_sdk_resources
    client, handler, propagate_attributes = factory(settings)
    return LangfuseObservability(
        settings,
        client=client,
        handler=handler,
        propagate_attributes=propagate_attributes,
    )


def _create_sdk_resources(settings: RuntimeSettings):
    """Import and initialize the optional SDK only when tracing is enabled."""

    from langfuse import Langfuse, propagate_attributes
    from langfuse.langchain import CallbackHandler
    from langfuse.types import MaskOtelSpansResult, OtelSpanPatch

    def mask_otel_spans(*, params):
        patches = {}
        for identifier, span in params.spans.items():
            replacements = mask_span_attributes(span.attributes)
            if replacements:
                patches[identifier] = OtelSpanPatch(set_attributes=replacements)
        return MaskOtelSpansResult(span_patches=patches) if patches else None

    public_key = settings.langfuse_public_key.get_secret_value()
    client = Langfuse(
        public_key=public_key,
        secret_key=settings.langfuse_secret_key.get_secret_value(),
        base_url=str(settings.langfuse_base_url),
        environment=settings.langfuse_tracing_environment,
        mask_otel_spans=None if settings.observability_include_payloads else mask_otel_spans,
    )
    handler = CallbackHandler(public_key=public_key)
    return client, handler, propagate_attributes
