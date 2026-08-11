from contextlib import contextmanager
from types import SimpleNamespace

from langgraph_sta_recovery.runtime import PersistentGraphRuntime


class FakeObservability:
    def __init__(self) -> None:
        self.scopes: list[tuple[str, str]] = []

    @contextmanager
    def trace_scope(self, thread_id: str, operation: str):
        self.scopes.append((thread_id, operation))
        yield

    def invocation_config(self, thread_id: str, operation: str) -> dict:
        return {
            "run_name": f"sta-recovery.{operation}",
            "metadata": {"thread_id": thread_id, "operation": operation},
            "tags": ["sta-recovery"],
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


def test_start_adds_trace_metadata_without_changing_checkpoint_identity() -> None:
    graph = FakeGraph()
    checkpointer = FakeCheckpointer(exists=False)
    observability = FakeObservability()
    runtime = PersistentGraphRuntime(graph, checkpointer, observability=observability)

    runtime.start("CASE-1", {"exception_id": "CASE-1"})

    config = graph.invocations[0][1]
    assert config["configurable"] == {"thread_id": "CASE-1"}
    assert config["metadata"] == {"thread_id": "CASE-1", "operation": "start"}
    assert config["run_name"] == "sta-recovery.start"
    assert observability.scopes == [("CASE-1", "start")]
    assert checkpointer.configs == [{"configurable": {"thread_id": "CASE-1"}}]


def test_resume_uses_same_thread_metadata_and_resume_operation() -> None:
    graph = FakeGraph()
    observability = FakeObservability()
    runtime = PersistentGraphRuntime(
        graph,
        FakeCheckpointer(exists=True),
        observability=observability,
    )

    runtime.resume("CASE-1", {"action": "check"})

    config = graph.invocations[0][1]
    assert config["metadata"]["thread_id"] == "CASE-1"
    assert config["metadata"]["operation"] == "resume"
    assert observability.scopes == [("CASE-1", "resume")]


def test_inspect_reads_checkpoint_without_opening_trace_scope() -> None:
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
