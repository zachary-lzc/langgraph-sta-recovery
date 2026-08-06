"""Factories for real runtime adapters and the durable SQLite checkpointer."""

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from langgraph.checkpoint.sqlite import SqliteSaver

from langgraph_sta_recovery.adapters.lingxing import LingxingGatewayClient
from langgraph_sta_recovery.adapters.mysql import SqlAlchemyStaRepository
from langgraph_sta_recovery.adapters.pulsar import PulsarEventPublisher
from langgraph_sta_recovery.config import RuntimeSettings
from langgraph_sta_recovery.model import build_plan_explainer
from langgraph_sta_recovery.services import RecoveryServices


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
