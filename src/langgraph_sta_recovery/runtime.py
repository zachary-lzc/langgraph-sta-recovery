"""Factories for real runtime adapters and the durable SQLite checkpointer."""

import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.types import Command

from langgraph_sta_recovery.adapters.lingxing import LingxingGatewayClient
from langgraph_sta_recovery.adapters.mysql import SqlAlchemyStaRepository
from langgraph_sta_recovery.adapters.pulsar import PulsarEventPublisher
from langgraph_sta_recovery.config import RuntimeSettings
from langgraph_sta_recovery.model import build_plan_explainer
from langgraph_sta_recovery.observability import DisabledObservability, GraphObservability
from langgraph_sta_recovery.services import RecoveryServices


class PersistentGraphRuntime:
    """Thread-safe start, resume, and inspect operations for one compiled graph."""

    def __init__(
        self,
        graph,
        checkpointer: SqliteSaver,
        *,
        observability: GraphObservability | None = None,
    ) -> None:
        self._graph = graph
        self._checkpointer = checkpointer
        self._locks: dict[str, threading.Lock] = {}
        self._locks_guard = threading.Lock()
        self._observability = observability or DisabledObservability()

    def start(self, thread_id: str, initial_state: dict) -> dict:
        with self._thread_lock(thread_id):
            if self.exists(thread_id):
                raise ValueError(f"checkpoint already exists for thread_id={thread_id}")
            with self._observability.trace_scope(thread_id, "start"):
                return self._graph.invoke(
                    initial_state,
                    config=self._invocation_config(thread_id, "start"),
                )

    def resume(self, thread_id: str, payload: dict) -> dict:
        with self._thread_lock(thread_id):
            if not self.exists(thread_id):
                raise LookupError(f"checkpoint not found for thread_id={thread_id}")
            with self._observability.trace_scope(thread_id, "resume"):
                return self._graph.invoke(
                    Command(resume=payload),
                    config=self._invocation_config(thread_id, "resume"),
                )

    def inspect(self, thread_id: str) -> dict:
        with self._thread_lock(thread_id):
            if not self.exists(thread_id):
                raise LookupError(f"checkpoint not found for thread_id={thread_id}")
            snapshot = self._graph.get_state(self._checkpoint_config(thread_id))
            result = dict(snapshot.values)
            interrupts = tuple(
                interrupt
                for task in snapshot.tasks
                for interrupt in getattr(task, "interrupts", ())
            )
            if interrupts:
                result["__interrupt__"] = interrupts
            return result

    def exists(self, thread_id: str) -> bool:
        return self._checkpointer.get_tuple(self._checkpoint_config(thread_id)) is not None

    def _thread_lock(self, thread_id: str) -> threading.Lock:
        with self._locks_guard:
            return self._locks.setdefault(thread_id, threading.Lock())

    @staticmethod
    def _checkpoint_config(thread_id: str) -> dict[str, dict[str, str]]:
        return {"configurable": {"thread_id": thread_id}}

    def _invocation_config(self, thread_id: str, operation: str) -> dict:
        config: dict = self._checkpoint_config(thread_id)
        config.update(self._observability.invocation_config(thread_id, operation))
        return config


@dataclass(frozen=True)
class RuntimeResources:
    """Owned real integration resources for one CLI command."""

    services: RecoveryServices
    repository: SqlAlchemyStaRepository
    lingxing: LingxingGatewayClient
    publisher: PulsarEventPublisher

    def close(self) -> None:
        self.publisher.close()
        self.lingxing.close()
        self.repository.engine.dispose()


@contextmanager
def open_runtime_resources(settings: RuntimeSettings) -> Iterator[RuntimeResources]:
    """Create real adapters only when an operator explicitly runs a command."""

    repository = SqlAlchemyStaRepository.from_url(
        settings.mysql_url.get_secret_value(),
        allow_database_writes=settings.allow_database_writes,
    )
    lingxing = LingxingGatewayClient(
        base_url=str(settings.lingxing_base_url),
        forwarded_for=settings.lingxing_forwarded_for,
        auth_token=(
            settings.lingxing_auth_token.get_secret_value()
            if settings.lingxing_auth_token
            else None
        ),
    )
    publisher = PulsarEventPublisher(
        service_url=settings.pulsar_service_url,
        upload_topic=settings.pulsar_upload_topic,
        delivery_topic=settings.pulsar_delivery_topic,
        auth_token=(
            settings.pulsar_auth_token.get_secret_value() if settings.pulsar_auth_token else None
        ),
    )
    resources = RuntimeResources(
        services=RecoveryServices(
            queries=repository,
            lingxing=lingxing,
            repair=repository,
            publisher=publisher,
            explainer=build_plan_explainer(settings),
        ),
        repository=repository,
        lingxing=lingxing,
        publisher=publisher,
    )
    try:
        yield resources
    finally:
        resources.close()


@contextmanager
def open_sqlite_checkpointer(path: Path) -> Iterator[SqliteSaver]:
    """Open a durable local checkpoint database for thread-based resume."""

    resolved = path.expanduser().resolve()
    resolved.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(resolved, check_same_thread=False)
    try:
        yield SqliteSaver(connection)
    finally:
        connection.close()
