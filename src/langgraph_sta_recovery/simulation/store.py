"""Atomic JSON persistence for isolated simulation cases."""

import re
from pathlib import Path

from langgraph_sta_recovery.simulation.models import SimulationWorld


class SimulationCaseNotFoundError(LookupError):
    pass


class SimulationCaseStore:
    """Persist each synthetic business world independently by thread id."""

    _SAFE_THREAD_ID = re.compile(r"^[A-Za-z0-9_.-]+$")

    def __init__(self, root: Path) -> None:
        self.root = root
        self.cases_path = root / "cases"

    def case_path(self, thread_id: str) -> Path:
        if not self._SAFE_THREAD_ID.fullmatch(thread_id):
            raise ValueError("thread_id contains unsafe path characters")
        return self.cases_path / f"{thread_id}.json"

    def save(self, world: SimulationWorld) -> None:
        target = self.case_path(world.thread_id)
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(".json.tmp")
        temporary.write_text(world.model_dump_json(indent=2), encoding="utf-8")
        temporary.replace(target)

    def load(self, thread_id: str) -> SimulationWorld:
        target = self.case_path(thread_id)
        if not target.exists():
            raise SimulationCaseNotFoundError(thread_id)
        return SimulationWorld.model_validate_json(target.read_text(encoding="utf-8"))

    def list_cases(self) -> list[SimulationWorld]:
        if not self.cases_path.exists():
            return []
        return [
            SimulationWorld.model_validate_json(path.read_text(encoding="utf-8"))
            for path in sorted(self.cases_path.glob("*.json"))
        ]
