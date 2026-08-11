"""Provider-neutral tracing boundary for LangGraph invocations."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, Protocol


class GraphObservability(Protocol):
    """Minimal behavior needed by the durable graph runtime."""

    @property
    def status(self) -> dict[str, Any]: ...

    @contextmanager
    def trace_scope(self, thread_id: str, operation: str) -> Iterator[None]: ...

    def invocation_config(self, thread_id: str, operation: str) -> dict[str, Any]: ...

    def close(self) -> None: ...


class DisabledObservability:
    """No-op provider used when tracing is intentionally disabled."""

    def __init__(self, *, provider: str = "disabled") -> None:
        self._provider = provider

    @property
    def status(self) -> dict[str, Any]:
        return {
            "provider": self._provider,
            "enabled": False,
            "payload_capture": "hidden",
        }

    @contextmanager
    def trace_scope(self, thread_id: str, operation: str) -> Iterator[None]:
        del thread_id, operation
        yield

    def invocation_config(self, thread_id: str, operation: str) -> dict[str, Any]:
        del thread_id, operation
        return {}

    def close(self) -> None:
        return None
