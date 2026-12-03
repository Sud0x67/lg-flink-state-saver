import json
from concurrent.futures import ThreadPoolExecutor
from typing import TypedDict

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.graph import END, START, StateGraph

from tests.state_backend import ManagedGraph, make_saver


def checkpoint(number, values, versions):
    result = empty_checkpoint()
    result.update(id=f"{number:08d}", channel_values=values, channel_versions=versions)
    return result


def config(checkpoint_id=None, ns=""):
    result = {"configurable": {"thread_id": "a", "checkpoint_ns": ns}}
    if checkpoint_id is not None:
        result["configurable"]["checkpoint_id"] = checkpoint_id
    return result


def test_normal_io_is_independent_of_history_and_reuses_unchanged_blob():
    saver, storage = make_saver()
    profile = {"large_profile": "x" * 100_000}
    previous = config()
    try:
        # Keep a large complex channel unchanged across 1,000 checkpoints.
        for number in range(1000):
            saver.bind("a")
            previous = saver.run(
                lambda previous=previous, number=number: saver.put(
                    previous,
                    checkpoint(
                        number,
                        {"profile": profile, "counter": number},
                        {"profile": 1, "counter": number},
                    ),
                    {"source": "loop", "step": number},
                    {"profile": 1, "counter": number} if number == 0 else {"counter": number},
                )
            )
        assert len(storage.maps["blobs"].data) == 1
        assert sum(row[0] == "blobs" for row in storage.writes) == 1
        assert not storage.scans

        saver.bind("a")
        storage.clear_counts()
        result = saver.run(lambda: saver.get_tuple(config()))
        assert result.checkpoint["channel_values"]["profile"] == profile
        assert result.checkpoint["channel_values"]["counter"] == 999
        assert len(storage.reads) == 4  # head, one checkpoint, one blob, one write index
        assert not storage.writes and not storage.scans

        saver.bind("a")
        storage.clear_counts()
        saver.run(
            lambda: saver.put(
                previous,
                checkpoint(
                    1000, {"profile": profile, "counter": 1000}, {"profile": 1, "counter": 1000}
                ),
                {"source": "loop", "step": 1000},
                {"counter": 1000},
            )
        )
        assert [row[0] for row in storage.writes] == ["checkpoints", "heads"]
        assert sum(row[2] for row in storage.writes) < 2000
        assert not storage.scans
    finally:
        saver.close()


def test_pending_write_idempotency_order_and_namespaces_survive_restore():
    saver, storage = make_saver()
    try:
        for ns in ("", "child"):
            cp = checkpoint(1, {"value": [ns]}, {"value": 1})
            saved = saver.put(config(ns=ns), cp, {"source": "loop", "step": 1}, {"value": 1})
            saver.put_writes(saved, [("value", "first")], "task-a", "z")
            saver.put_writes(saved, [("value", "must-not-overwrite")], "task-a", "z")
            saver.put_writes(saved, [("value", "second")], "task-b", "a")
            saver.put_writes(saved, [("__error__", "old")], "failed")
            saver.put_writes(saved, [("__error__", "new")], "failed")
        restored, _ = make_saver(snapshot=storage.snapshot())
        try:
            for ns in ("", "child"):
                row = restored.run(lambda ns=ns: restored.get_tuple(config(ns=ns)))
                assert row.checkpoint["channel_values"]["value"] == [ns]
                assert row.pending_writes == [
                    ("failed", "__error__", "new"),
                    ("task-b", "value", "second"),
                    ("task-a", "value", "first"),
                ]
        finally:
            restored.close()
    finally:
        saver.close()


def test_lazy_state_reads_from_parallel_nodes_are_serviced_on_operator_thread():
    saver, storage = make_saver()
    saved = saver.put(
        config(),
        checkpoint(1, {"value": [42]}, {"value": 1}),
        {"source": "input", "step": -1},
        {"value": 1},
    )
    saver.bind("a")
    storage.clear_counts()
    try:

        def concurrent_reads():
            with ThreadPoolExecutor(max_workers=4) as pool:
                return list(pool.map(lambda _: saver.get_tuple(saved), range(4)))

        rows = saver.run(concurrent_reads)
        assert all(row.checkpoint["channel_values"]["value"] == [42] for row in rows)
        assert len(storage.reads) == 3  # shared per-record cache across the readers
        assert not storage.scans
    finally:
        saver.close()


def test_subgraph_can_lazily_resume_its_own_namespace():
    class State(TypedDict):
        value: int

    child = StateGraph(State)
    child.add_node("increment", lambda state: {"value": state["value"] + 1})
    child.add_edge(START, "increment")
    child.add_edge("increment", END)
    parent = StateGraph(State)
    parent.add_node("child", child.compile())
    parent.add_edge(START, "child")
    parent.add_edge("child", END)
    saver, storage = make_saver()
    try:
        graph = ManagedGraph(parent.compile(checkpointer=saver), saver)
        assert graph.invoke({"value": 1}, config())["value"] == 2
        restored, _ = make_saver(snapshot=storage.snapshot())
        try:
            graph = ManagedGraph(parent.compile(checkpointer=restored), restored)
            assert graph.invoke({"value": 5}, config())["value"] == 6
            assert any(json.loads(key)[0] for key in storage.maps["checkpoints"].data)
        finally:
            restored.close()
    finally:
        saver.close()


def test_clear_key_discards_all_tables_and_allows_a_fresh_thread():
    saver, storage = make_saver()
    try:
        saver.put(
            config(),
            checkpoint(1, {"value": [1]}, {"value": 1}),
            {"source": "loop", "step": 1},
            {"value": 1},
        )
        saver.clear_key()
        assert storage.identity.value() is None
        assert all(not state.data for state in storage.maps.values())
        saver.bind("new-thread")
        assert saver.get_tuple({"configurable": {"thread_id": "new-thread"}}) is None
    finally:
        saver.close()


def test_missing_referenced_blob_is_a_failure_not_silent_context_loss():
    saver, storage = make_saver()
    try:
        saver.put(
            config(),
            checkpoint(1, {"value": [1]}, {"value": 1}),
            {"source": "loop", "step": 1},
            {"value": 1},
        )
        storage.maps["blobs"].data.clear()
        saver.bind("a")
        with pytest.raises(RuntimeError, match="missing channel blob"):
            saver.run(lambda: saver.get_tuple(config()))
    finally:
        saver.close()
