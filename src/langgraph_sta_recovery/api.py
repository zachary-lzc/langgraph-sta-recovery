"""FastAPI entry point for channel-neutral STA recovery conversations."""

from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from langgraph_sta_recovery.config import load_runtime_settings
from langgraph_sta_recovery.conversation.intake import ProductionIssueParser
from langgraph_sta_recovery.conversation.models import (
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
        )
        yield


def _service(request: Request) -> RecoveryConversationService:
    return request.app.state.conversation_service


app = create_app()
