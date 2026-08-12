"""Operator CLI for starting, inspecting, and resuming STA recovery cases."""

import json
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Any

import typer
from langgraph.types import Command

from langgraph_sta_recovery.adapters.mysql import (
    SqlAlchemyStaRepository,
    initialize_execution_schema,
)
from langgraph_sta_recovery.config import RuntimeSettings, load_runtime_settings
from langgraph_sta_recovery.conversation.reconcile import reconcile_case_index
from langgraph_sta_recovery.conversation.store import ConversationStore
from langgraph_sta_recovery.graph import build_graph
from langgraph_sta_recovery.runtime import open_runtime_resources, open_sqlite_checkpointer
from langgraph_sta_recovery.schemas import RepairMode, WarehouseOperationStatus
from langgraph_sta_recovery.simulation.config import load_simulation_settings
from langgraph_sta_recovery.simulation.console import run_simulation_console

app = typer.Typer(
    no_args_is_help=True,
    help="Human-approved LangGraph workflow for STA exception recovery.",
)
demo_app = typer.Typer(help="Production-isolated local simulation tools.")
app.add_typer(demo_app, name="demo")


class ResumeAction(StrEnum):
    APPROVE = "approve"
    REVISE = "revise"
    REJECT = "reject"
    CHECK = "check"
    RETRY_AFTER_CORRECTION = "retry_after_correction"
    TERMINATE = "terminate"


def ensure_resume_is_safe(
    settings: RuntimeSettings,
    *,
    action: str,
    confirm_live_write: bool,
) -> None:
    """Require independent configuration and operator consent before DB repair."""

    if action != ResumeAction.APPROVE.value:
        return
    if not settings.allow_database_writes:
        raise ValueError("ALLOW_DATABASE_WRITES must be true before approval can execute")
    if not confirm_live_write:
        raise ValueError("--confirm-live-write is required for approval")


def ensure_manual_resume_has_operator(*, action: str, resumed_by: str | None) -> None:
    """Require the authenticated actor for auditable manual decisions."""

    if action not in {
        ResumeAction.RETRY_AFTER_CORRECTION.value,
        ResumeAction.TERMINATE.value,
    }:
        return
    if not str(resumed_by or "").strip():
        raise ValueError("--resumed-by is required for manual intervention actions")


def _json_default(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    if hasattr(value, "value"):
        return value.value
    return str(value)


def _print_result(result: Any) -> None:
    typer.echo(json.dumps(result, ensure_ascii=False, indent=2, default=_json_default))


def _config(thread_id: str) -> dict[str, dict[str, str]]:
    return {"configurable": {"thread_id": thread_id}}


@app.command()
def start(
    exception_id: Annotated[str, typer.Option(help="Unique case and checkpoint thread id.")],
    tenant_id: Annotated[str, typer.Option(help="Logical tenant label for the audit record.")],
    submitted_by: Annotated[str, typer.Option(help="Operator creating the recovery case.")],
    old_sta_name: Annotated[str, typer.Option()],
    new_sta_name: Annotated[str, typer.Option()],
    reason: Annotated[str, typer.Option(help="Why the STA mapping must be repaired.")],
    repair_mode: Annotated[RepairMode, typer.Option()] = RepairMode.REMOVE_SKUS,
    warehouse_operation_status: Annotated[
        WarehouseOperationStatus, typer.Option()
    ] = WarehouseOperationStatus.UNKNOWN,
    target_sku: Annotated[
        list[str] | None,
        typer.Option("--target-sku", help="Repeat for each SKU in remove_skus mode."),
    ] = None,
) -> None:
    """Start a real read/investigation run and pause for approval."""

    settings = load_runtime_settings()
    initial_state = {
        "exception_id": exception_id,
        "tenant_id": tenant_id,
        "submitted_by": submitted_by,
        "old_sta_name": old_sta_name,
        "new_sta_name": new_sta_name,
        "target_skus": target_sku or [],
        "repair_mode": repair_mode.value,
        "warehouse_operation_status": warehouse_operation_status.value,
        "reason": reason,
        "messages": [],
        "audit_events": [],
    }
    with (
        open_runtime_resources(settings) as resources,
        open_sqlite_checkpointer(settings.checkpoint_db_path) as checkpointer,
    ):
        graph = build_graph(services=resources.services, checkpointer=checkpointer)
        _print_result(graph.invoke(initial_state, config=_config(exception_id)))


@app.command()
def resume(
    thread_id: Annotated[str, typer.Option(help="The exception_id used by start.")],
    action: Annotated[ResumeAction, typer.Option()],
    approved_by: Annotated[str | None, typer.Option()] = None,
    comment: Annotated[str, typer.Option()] = "",
    warehouse_operation_status: Annotated[
        WarehouseOperationStatus | None,
        typer.Option(help="Corrected warehouse status for a manual-intervention retry."),
    ] = None,
    resumed_by: Annotated[
        str | None,
        typer.Option(help="Authenticated operator making a manual-intervention decision."),
    ] = None,
    confirm_live_write: Annotated[bool, typer.Option("--confirm-live-write")] = False,
) -> None:
    """Resume an approval, wait, or manual-intervention interrupt."""

    settings = load_runtime_settings()
    try:
        ensure_resume_is_safe(
            settings,
            action=action.value,
            confirm_live_write=confirm_live_write,
        )
        ensure_manual_resume_has_operator(
            action=action.value,
            resumed_by=resumed_by,
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    payload: dict[str, Any] = {"action": action.value, "comment": comment}
    if approved_by:
        payload["approved_by"] = approved_by
    if warehouse_operation_status:
        payload["warehouse_operation_status"] = warehouse_operation_status.value
    if resumed_by:
        payload["operator"] = resumed_by.strip()
    with open_sqlite_checkpointer(settings.checkpoint_db_path) as checkpointer:
        if checkpointer.get_tuple(_config(thread_id)) is None:
            raise typer.BadParameter(f"No checkpoint found for thread_id={thread_id}")
        with open_runtime_resources(settings) as resources:
            graph = build_graph(services=resources.services, checkpointer=checkpointer)
            result = graph.invoke(Command(resume=payload), config=_config(thread_id))
            _print_result(result)


@app.command()
def inspect(
    thread_id: Annotated[str, typer.Option()],
    checkpoint_db: Annotated[Path, typer.Option()] = Path(".data/checkpoints.sqlite"),
) -> None:
    """Inspect durable state without loading .env or creating external connections."""

    with open_sqlite_checkpointer(checkpoint_db) as checkpointer:
        checkpoint = checkpointer.get_tuple(_config(thread_id))
    if checkpoint is None:
        raise typer.BadParameter(f"No checkpoint found for thread_id={thread_id}")
    _print_result(
        {
            "config": checkpoint.config,
            "state": checkpoint.checkpoint.get("channel_values", {}),
            "metadata": checkpoint.metadata,
            "pending_writes": checkpoint.pending_writes,
        }
    )


@demo_app.command("console")
def demo_console() -> None:
    """Start one long-running natural-language simulation console."""

    settings = load_simulation_settings()
    run_simulation_console(settings)


@app.command("db-init")
def db_init(
    confirm_schema_write: Annotated[bool, typer.Option("--confirm-schema-write")] = False,
) -> None:
    """Create only the workflow idempotency table in the configured database."""

    if not confirm_schema_write:
        raise typer.BadParameter("--confirm-schema-write is required")
    settings = load_runtime_settings()
    repository = SqlAlchemyStaRepository.from_url(
        settings.mysql_url.get_secret_value(),
        allow_database_writes=settings.allow_database_writes,
    )
    schema_path = Path(__file__).resolve().parents[2] / "sql" / "001_recovery_execution.sql"
    try:
        initialize_execution_schema(repository.engine, schema_path.read_text(encoding="utf-8"))
    finally:
        repository.engine.dispose()
    typer.echo("Initialized langgraph_sta_recovery_execution.")


@app.command("reconcile-case-index")
def reconcile_case_index_command(
    dry_run: Annotated[bool, typer.Option("--dry-run")] = False,
    apply: Annotated[bool, typer.Option("--apply")] = False,
) -> None:
    """Backfill the query-only case index from durable local checkpoints."""

    if dry_run and apply:
        raise typer.BadParameter("choose either --dry-run or --apply")
    settings = load_runtime_settings()
    with (
        open_sqlite_checkpointer(settings.checkpoint_db_path) as checkpointer,
        ConversationStore(settings.conversation_db_path) as store,
    ):
        report = reconcile_case_index(checkpointer, store, apply=apply)
    _print_result(report.__dict__)


@app.command()
def serve() -> None:
    """Run the persistent HTTP service used by Feishu and other channels."""

    import uvicorn

    settings = load_runtime_settings()
    uvicorn.run(
        "langgraph_sta_recovery.api:app",
        host=settings.api_host,
        port=settings.api_port,
        reload=False,
    )


if __name__ == "__main__":
    app()
