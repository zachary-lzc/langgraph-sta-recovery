"""FastAPI entry point for channel-neutral STA recovery conversations."""

from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from langgraph_sta_recovery.config import load_runtime_settings
from langgraph_sta_recovery.conversation.intake import ProductionIssueParser
from langgraph_sta_recovery.conversation.models import (
    CaseListResponse,
    CaseStatisticsResponse,
    ConversationAction,
    ConversationMessage,
    ConversationResponse,
)
from langgraph_sta_recovery.conversation.service import (
    ConversationConflictError,
    ConversationNotFoundError,
    RecoveryConversationService,
)
from langgraph_sta_recovery.conversation.store import ConversationStore
from langgraph_sta_recovery.graph import build_graph
from langgraph_sta_recovery.observability import DisabledObservability
from langgraph_sta_recovery.observability.langfuse import configure_langfuse
from langgraph_sta_recovery.runtime import (
    PersistentGraphRuntime,
    open_runtime_resources,
    open_sqlite_checkpointer,
)


def create_app(
    *,
    service: RecoveryConversationService | None = None,
    observability_status: dict | None = None,
) -> FastAPI:
    """Create an app with an injected test service or real lifespan resources."""

    application = FastAPI(
        title="STA Recovery Service",
        lifespan=None if service is not None else _real_lifespan,
    )
    if service is not None:
        application.state.conversation_service = service
    application.state.observability_status = (
        observability_status or DisabledObservability(provider="langfuse").status
    )

    @application.exception_handler(ConversationNotFoundError)
    async def not_found_handler(_request: Request, _exc: ConversationNotFoundError):
        return JSONResponse(status_code=404, content={"detail": "STA recovery case not found"})

    @application.exception_handler(ConversationConflictError)
    async def conflict_handler(_request: Request, _exc: ConversationConflictError):
        return JSONResponse(
            status_code=409,
            content={"detail": "STA recovery action conflicts with current state"},
        )

    @application.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "checkpoint": "available"}

    @application.get("/api/v1/observability")
    def observability_status(request: Request) -> dict:
        return request.app.state.observability_status

    @application.post(
        "/api/v1/conversations/messages",
        response_model=ConversationResponse,
    )
    def receive_message(request: Request, message: ConversationMessage):
        return _service(request).handle_message(message)

    @application.get(
        "/api/v1/cases/statistics",
        response_model=CaseStatisticsResponse,
    )
    def case_statistics(
        request: Request,
        from_value: str | None = Query(default=None, alias="from"),
        to_value: str | None = Query(default=None, alias="to"),
    ):
        start_utc, end_utc = _normalize_range(from_value, to_value)
        return _service(request).case_statistics(start_utc, end_utc)

    @application.get(
        "/api/v1/cases",
        response_model=CaseListResponse,
    )
    def list_cases(
        request: Request,
        from_value: str | None = Query(default=None, alias="from"),
        to_value: str | None = Query(default=None, alias="to"),
        stage: str | None = Query(default=None),
        cursor: str | None = Query(default=None),
        limit: int = Query(default=20, ge=1, le=100),
    ):
        start_utc, end_utc = _normalize_range(from_value, to_value)
        try:
            return _service(request).list_cases(
                start_utc=start_utc,
                end_utc=end_utc,
                stage=stage,
                limit=limit,
                cursor=cursor,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="Invalid case query") from exc

    @application.post(
        "/api/v1/cases/{thread_id}/actions",
        response_model=ConversationResponse,
    )
    def resume_case(request: Request, thread_id: str, action: ConversationAction):
        return _service(request).handle_action(thread_id, action)

    @application.get(
        "/api/v1/cases/{thread_id}",
        response_model=ConversationResponse,
    )
    def inspect_case(request: Request, thread_id: str):
        return _service(request).inspect(thread_id)

    return application


@asynccontextmanager
async def _real_lifespan(application: FastAPI) -> AsyncIterator[None]:
    settings = load_runtime_settings()
    observability = configure_langfuse(settings)
    application.state.observability_status = observability.status
    async with AsyncExitStack() as stack:
        stack.callback(observability.close)
        store = ConversationStore(settings.conversation_db_path)
        stack.callback(store.close)
        resources = stack.enter_context(open_runtime_resources(settings))
        checkpointer = stack.enter_context(open_sqlite_checkpointer(settings.checkpoint_db_path))
        graph = build_graph(services=resources.services, checkpointer=checkpointer)
        runtime = PersistentGraphRuntime(graph, checkpointer, observability=observability)
        parser = ProductionIssueParser(resources.services.explainer.llm)
        application.state.conversation_service = RecoveryConversationService(
            store=store,
            parser=parser,
            runtime=runtime,
            allow_database_writes=settings.allow_database_writes,
            live_write_allowed_threads=settings.live_write_allowed_threads,
            langfuse_viewer_base_url=(
                str(settings.langfuse_viewer_base_url)
                if settings.langfuse_viewer_base_url
                else None
            ),
            langfuse_project_id=settings.langfuse_project_id,
        )
        yield


def _service(request: Request) -> RecoveryConversationService:
    return request.app.state.conversation_service


def _normalize_range(
    start: str | None,
    end: str | None,
) -> tuple[str | None, str | None]:
    try:
        start_value = datetime.fromisoformat(start) if start else None
        end_value = datetime.fromisoformat(end) if end else None
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Invalid UTC time range") from exc
    if start_value is not None and start_value.tzinfo is None:
        raise HTTPException(status_code=422, detail="Invalid UTC time range")
    if end_value is not None and end_value.tzinfo is None:
        raise HTTPException(status_code=422, detail="Invalid UTC time range")
    if start_value is not None and end_value is not None and start_value >= end_value:
        raise HTTPException(status_code=422, detail="Invalid UTC time range")
    return (
        start_value.astimezone(UTC).isoformat() if start_value else None,
        end_value.astimezone(UTC).isoformat() if end_value else None,
    )


app = create_app()
