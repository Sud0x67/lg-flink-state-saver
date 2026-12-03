"""Select recoverable checkpoints before mutating managed state."""

from __future__ import annotations

from collections.abc import Mapping

from ._types import CheckpointKey, CheckpointRecord


def _recovery_ancestors(
    key: CheckpointKey, rows: Mapping[CheckpointKey, CheckpointRecord]
) -> set[CheckpointKey]:
    """Retain delta history and legacy parents needed to recover this state."""
    row = rows[key]
    channels = set(row["metadata"].get("counters_since_delta_snapshot", {}))
    channels.intersection_update(row["checkpoint"]["channel_versions"])
    channels.difference_update(row["blob_channels"], row["checkpoint"]["channel_values"])
    # Unknown cross-language delta layouts must keep their full chain.
    full_chain = "delta_writes_versioned" in row["metadata"]
    kept: set[CheckpointKey] = set()
    parent = row["parent"]
    while parent is not None and (channels or full_chain):
        ancestor = CheckpointKey(key.namespace, parent)
        if ancestor == key or ancestor in kept:
            raise RuntimeError("Checkpoint parent chain contains a cycle")
        if ancestor not in rows:
            raise RuntimeError("Delta checkpoint references a missing ancestor")
        kept.add(ancestor)
        row = rows[ancestor]
        channels.difference_update(row["blob_channels"], row["checkpoint"]["channel_values"])
        parent = row["parent"]
    # Older checkpoint formats may read pending sends from the direct parent.
    row = rows[key]
    if row["checkpoint"]["v"] < 4 and row["parent"] is not None:
        legacy_parent = CheckpointKey(key.namespace, row["parent"])
        if legacy_parent not in rows:
            raise RuntimeError("Legacy checkpoint references a missing parent")
        kept.add(legacy_parent)
    return kept


def retained_checkpoints(
    rows: Mapping[CheckpointKey, CheckpointRecord], heads: Mapping[str, str]
) -> set[CheckpointKey]:
    """Select latest states, live subgraph calls, and their recovery dependencies."""
    latest = {
        namespace: CheckpointKey(namespace, checkpoint_id)
        for namespace, checkpoint_id in heads.items()
    }
    if any(key not in rows for key in latest.values()):
        raise RuntimeError("Checkpoint head references a missing checkpoint")

    roots: set[CheckpointKey] = set()
    calls: dict[CheckpointKey, CheckpointKey] = {}
    for namespace, key in latest.items():
        root_id = rows[key]["metadata"].get("parents", {}).get("")
        # LangGraph call namespaces contain node:task_id. Persistent
        # checkpointer=True subgraphs have stable names without a task suffix.
        if ":" not in namespace or root_id is None:
            roots.add(key)
        else:
            calls[key] = CheckpointKey("", root_id)

    kept = set(roots)
    for key in roots:
        kept.update(_recovery_ancestors(key, rows))
    for key, root in calls.items():
        # Missing root metadata can come from previously imported state. Keep
        # that namespace conservatively rather than guessing it is disposable.
        if root in kept or root not in rows:
            kept.add(key)
            kept.update(_recovery_ancestors(key, rows))

    return kept
