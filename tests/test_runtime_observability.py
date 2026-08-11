from contextlib import contextmanager
from types import SimpleNamespace

from langgraph_sta_recovery.runtime import PersistentGraphRuntime


class FakeObservability:
    def __init__(self) -> None:
        self.scopes: list[tuple[str, str]] = []
        self.handler = object()

    @contextmanager
    def trace_scope(self, thread_id: str, operation: str):
        self.scopes.append((thread_id, operation))
        yield

    def invocation_config(self, thread_id: str, operation: str) -> dict:
        return {
            "callbacks": [self.handler],
            "run_name": f"sta-recovery.{operation}",
            "metadata": {"thread_id": thread_id, "operation": operation},
        }


class FakeCheckpointer:
    def __init__(self, *, exists: bool) -> None:
        self.exists = exists
        self.configs: list[dict] = []

    def get_tuple(self, config: dict):
        self.configs.append(config)
        return object() if self.exists else None


class FakeGraph:
    def __init__(self) -> None:
        self.invocations: list[tuple[object, dict]] = []
        self.state_configs: list[dict] = []

    def invoke(self, value, *, config: dict):
        self.invocations.append((value, config))
        return {"workflow_stage": "approval"}

    def get_state(self, config: dict):
        self.state_configs.append(config)
        return SimpleNamespace(values={"workflow_stage": "approval"}, tasks=())


def test_start_and_resume_inject_callback_with_same_thread_id() -> None:
    start_graph = FakeGraph()
    resume_graph = FakeGraph()
    observability = FakeObservability()
    PersistentGraphRuntime(
        start_graph,
        FakeCheckpointer(exists=False),
        observability=observability,
    ).start("CASE-1", {"exception_id": "CASE-1"})
    PersistentGraphRuntime(
        resume_graph,
        FakeCheckpointer(exists=True),
        observability=observability,
    ).resume("CASE-1", {"action": "check"})

    start_config = start_graph.invocations[0][1]
    resume_config = resume_graph.invocations[0][1]
    assert start_config["configurable"] == {"thread_id": "CASE-1"}
    assert resume_config["configurable"] == {"thread_id": "CASE-1"}
    assert start_config["callbacks"] == [observability.handler]
    assert resume_config["metadata"]["operation"] == "resume"
    assert observability.scopes == [("CASE-1", "start"), ("CASE-1", "resume")]


def test_inspect_does_not_create_langfuse_trace() -> None:
    graph = FakeGraph()
    observability = FakeObservability()
    runtime = PersistentGraphRuntime(
        graph,
        FakeCheckpointer(exists=True),
        observability=observability,
    )

    assert runtime.inspect("CASE-1") == {"workflow_stage": "approval"}

    assert observability.scopes == []
    assert graph.state_configs == [{"configurable": {"thread_id": "CASE-1"}}]
