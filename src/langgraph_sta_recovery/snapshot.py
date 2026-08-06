"""Canonical snapshot serialization used for approval conflict detection."""

import hashlib
import json
from typing import Any

from langgraph_sta_recovery.schemas import NewStaContext, RepairSnapshot


def _sorted_models(values: tuple[Any, ...]) -> list[dict[str, Any]]:
    dumped = [value.model_dump(mode="json") for value in values]
    return sorted(dumped, key=lambda item: (item.get("id", 0), json.dumps(item, sort_keys=True)))


def canonical_snapshot(
    snapshot: RepairSnapshot,
    new_sta: NewStaContext | None = None,
) -> dict[str, Any]:
    """Return a stable representation independent of database row order."""

    return {
        "old_sta": snapshot.old_sta.model_dump(mode="json"),
        "new_sta": new_sta.model_dump(mode="json") if new_sta else None,
        "products": _sorted_models(snapshot.products),
        "target_products": _sorted_models(snapshot.target_products),
        "target_details": _sorted_models(snapshot.target_details),
        "boxes": _sorted_models(snapshot.boxes),
        "empty_box_ids": sorted(snapshot.empty_box_ids),
    }


def calculate_snapshot_hash(
    snapshot: RepairSnapshot,
    new_sta: NewStaContext | None = None,
) -> str:
    """Calculate a deterministic SHA-256 approval hash."""

    payload = json.dumps(
        canonical_snapshot(snapshot, new_sta),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()

