"""Latest checkpoint retention must preserve actual graph recovery semantics."""

import json
from typing import Annotated, TypedDict

import pytest
from langgraph.channels import DeltaChannel
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from tests.state_backend import make_saver
from tests.test_api import graph_for
from tests.test_incremental_state import checkpoint as legacy_checkpoint
from tests.test_incremental_state import config


def checkpoint(number, values, versions):
    result = legacy_checkpoint(number, values, versions)
    result["v"] = 4  # LangGraph 1.2 writes v4; base.empty_checkpoint is legacy v2.
    return result


def assert_no_orphans(saver, storage):
    referenced_blobs = set()
    referenced_writes = set()
    checkpoint_keys = set(storage.maps["checkpoints"].data)
    for key in checkpoint_keys:
        namespace, _ = json.loads(key)
        row = saver._read("checkpoints", key)
        for channel in row["blob_channels"]:
            version = row["checkpoint"]["channel_versions"][channel]
            referenced_blobs.add(json.dumps([namespace, channel, version], separators=(",", ":")))
        referenced_writes.update(saver._read("write_index", key) or [])
    assert set(storage.maps["blobs"].data) == referenced_blobs
    assert set(storage.maps["writes"].data) == referenced_writes
    assert set(storage.maps["write_index"].data).issubset(checkpoint_keys)
    for namespace in storage.maps["heads"].data:
        checkpoint_id = saver._read("heads", namespace)
        assert json.dumps([namespace, checkpoint_id], separators=(",", ":")) in checkpoint_keys


def test_invoke_automatically_keeps_latest_and_restores_keyed_values():
    saver, storage = make_saver()
    try:
        graph = graph_for(saver)
        for amount in range(1, 41):
            assert saver.invoke(graph, {"amount": amount}, thread_id="a")["total"] == sum(
                range(1, amount + 1)
            )
            assert len(storage.maps["checkpoints"].data) == 1
            assert saver.get_tuple(config()).parent_config is None
            assert_no_orphans(saver, storage)
        alice_snapshot = storage.snapshot()
        storage.current_key = "b"
        assert saver.invoke(graph, {"amount": 5}, thread_id="b")["total"] == 5
        storage.current_key = "a"
        assert storage.snapshot()["maps"]["a"] == alice_snapshot["maps"]["a"]
        restored, restored_storage = make_saver(snapshot=storage.snapshot())
        try:
            assert (
                restored.invoke(graph_for(restored), {"amount": 1}, thread_id="a")["total"] == 821
            )
            assert_no_orphans(restored, restored_storage)
        finally:
            restored.close()
    finally:
        saver.close()


def test_shared_old_blob_survives_until_last_reference_is_removed():
    saver, storage = make_saver()
    try:
        previous = config()
        profile = {"name": "Alice", "large": "x" * 10_000}
        for number in range(1, 6):
            previous = saver.put(
                previous,
                checkpoint(number, {"profile": profile}, {"profile": "v1"}),
                {"source": "loop", "step": number},
                {"profile": "v1"} if number == 1 else {},
            )
            saver.prune(["a"])
            assert len(storage.maps["checkpoints"].data) == 1
            assert len(storage.maps["blobs"].data) == 1
            assert saver.get_tuple(config()).checkpoint["channel_values"]["profile"] == profile
        old_blob_keys = set(storage.maps["blobs"].data)
        saver.put(
            previous,
            checkpoint(6, {"profile": {"name": "Bob"}}, {"profile": "v2"}),
            {"source": "loop", "step": 6},
            {"profile": "v2"},
        )
        saver.prune(["a"])
        assert not old_blob_keys.intersection(storage.maps["blobs"].data)
        assert_no_orphans(saver, storage)
        before = storage.snapshot()
        saver.prune(["a"])
        assert storage.snapshot() == before
    finally:
        saver.close()


def test_failure_keeps_successful_node_writes_for_retry_after_restore():
    class State(TypedDict, total=False):
        a: int
        b: int

    calls = {"good": 0, "flaky": 0}

    def good(state):
        calls["good"] += 1
        return {"a": 1}

    def flaky(state):
        calls["flaky"] += 1
        if calls["flaky"] == 1:
            raise RuntimeError("retry me")
        return {"b": 2}

    builder = StateGraph(State)
    builder.add_node("good", good)
    builder.add_node("flaky", flaky)
    for node in ("good", "flaky"):
        builder.add_edge(START, node)
        builder.add_edge(node, END)
    saver, storage = make_saver()
    try:
        with pytest.raises(RuntimeError, match="retry me"):
            saver.invoke(builder.compile(checkpointer=saver), {}, thread_id="a")
        assert saver.get_tuple(config()).pending_writes
        assert len(storage.maps["checkpoints"].data) > 1
        restored, restored_storage = make_saver(snapshot=storage.snapshot())
        try:
            assert restored.invoke(
                builder.compile(checkpointer=restored),
                None,
                thread_id="a",
            ) == {"a": 1, "b": 2}
            assert calls == {"good": 1, "flaky": 2}
            assert len(restored_storage.maps["checkpoints"].data) == 1
            assert_no_orphans(restored, restored_storage)
        finally:
            restored.close()
    finally:
        saver.close()


@pytest.mark.parametrize("persistent", [False, True])
def test_subgraphs_keep_persistent_state_and_collect_finished_calls(persistent):
    class ParentState(TypedDict):
        amount: int

    class ChildState(ParentState):
        count: int

    child = StateGraph(ChildState)
    child.add_node("count", lambda s: {"count": s.get("count", 0) + 1})
    child.add_edge(START, "count")
    child.add_edge("count", END)
    parent = StateGraph(ParentState)
    parent.add_node("child", child.compile(checkpointer=True if persistent else None))
    parent.add_edge(START, "child")
    parent.add_edge("child", END)
    saver, storage = make_saver()
    try:
        graph = parent.compile(checkpointer=saver)
        for number in range(1, 21):
            assert saver.invoke(graph, {"amount": number}, thread_id="a")["amount"] == number
            assert set(storage.maps["heads"].data) == ({"", "child"} if persistent else {""})
            assert len(storage.maps["checkpoints"].data) == (2 if persistent else 1)
            if persistent:
                child_config = {"configurable": {"thread_id": "a", "checkpoint_ns": "child"}}
                assert saver.get_tuple(child_config).checkpoint["channel_values"]["count"] == number
            assert_no_orphans(saver, storage)
    finally:
        saver.close()


@pytest.mark.parametrize("nested", [False, True])
def test_interrupted_subgraph_survives_pruning_and_process_restore(nested):
    class State(TypedDict):
        value: str

    child = StateGraph(State)
    child.add_node("approve", lambda s: {"value": interrupt("approve?")})
    child.add_edge(START, "approve")
    child.add_edge("approve", END)
    if nested:
        middle = StateGraph(State)
        middle.add_node("child", child.compile())
        middle.add_edge(START, "child")
        middle.add_edge("child", END)
        subgraph = middle.compile(checkpointer=True)
    else:
        subgraph = child.compile()
    parent = StateGraph(State)
    parent.add_node("review", subgraph)
    parent.add_edge(START, "review")
    parent.add_edge("review", END)
    saver, storage = make_saver()
    try:
        interrupted = saver.invoke(
            parent.compile(checkpointer=saver),
            {"value": "pending"},
            thread_id="a",
        )
        assert interrupted["__interrupt__"]
        state = saver.run(
            lambda: parent.compile(checkpointer=saver).get_state(config(), subgraphs=True)
        )
        assert state.tasks[0].state
        assert_no_orphans(saver, storage)
        restored, restored_storage = make_saver(snapshot=storage.snapshot())
        try:
            result = restored.invoke(
                parent.compile(checkpointer=restored),
                Command(resume="approved"),
                thread_id="a",
            )
            assert result["value"] == "approved"
            assert not any(":" in name for name in restored_storage.maps["heads"].data)
            assert_no_orphans(restored, restored_storage)
        finally:
            restored.close()
    finally:
        saver.close()


def collect_updates(current, writes):
    return current + [item for batch in writes for item in batch]


def test_delta_channels_keep_only_required_ancestors_and_resume_from_snapshots():
    class State(TypedDict):
        event: str
        fast: Annotated[list[str], DeltaChannel(collect_updates, snapshot_frequency=3)]
        slow: Annotated[list[str], DeltaChannel(collect_updates, snapshot_frequency=5)]

    builder = StateGraph(State)
    builder.add_node("append", lambda s: {"fast": [s["event"]], "slow": [s["event"]]})
    builder.add_edge(START, "append")
    builder.add_edge("append", END)
    saver, storage = make_saver()
    expected = []
    try:
        graph = builder.compile(checkpointer=saver)
        for number in range(1, 21):
            expected.append(str(number))
            result = saver.invoke(graph, {"event": str(number)}, thread_id="a")
            assert result["fast"] == result["slow"] == expected
            assert len(storage.maps["checkpoints"].data) <= 16
            assert_no_orphans(saver, storage)
        restored, restored_storage = make_saver(snapshot=storage.snapshot())
        try:
            graph = builder.compile(checkpointer=restored)
            state = restored.run(lambda: graph.get_state(config()))
            assert state.values["fast"] == state.values["slow"] == expected
            result = restored.invoke(graph, {"event": "restored"}, thread_id="a")
            assert result["fast"] == result["slow"] == [*expected, "restored"]
            assert_no_orphans(restored, restored_storage)
        finally:
            restored.close()
    finally:
        saver.close()


def test_prune_validates_before_deleting_and_is_restricted_to_idle_bound_key():
    saver, storage = make_saver()
    try:
        graph = graph_for(saver)
        saver.run(lambda: graph.invoke({"amount": 1}, config(), durability="sync"))
        before = storage.snapshot()
        with pytest.raises(ValueError, match="currently bound"):
            saver.prune(["a", "other"])
        with pytest.raises(ValueError, match="strategy"):
            saver.prune(["a"], strategy="unknown")
        with pytest.raises(RuntimeError, match="operator thread"):
            saver.run(lambda: saver.prune(["a"]))
        with pytest.raises(RuntimeError, match="idle operator"):
            saver.run(lambda: saver.io.run_on_operator_thread(lambda: saver.prune(["a"])))
        assert storage.snapshot() == before
        saver.prune(["a"], strategy="delete")
        assert all(not state.data for state in storage.maps.values())
        assert saver.get_tuple(config()) is None
        assert saver.invoke(graph, {"amount": 4}, thread_id="a")["total"] == 4
    finally:
        saver.close()


def test_missing_live_blob_aborts_pruning_without_deleting_history():
    saver, storage = make_saver()
    try:
        previous = saver.put(
            config(),
            checkpoint(1, {"value": [1]}, {"value": 1}),
            {"source": "loop", "step": 1},
            {"value": 1},
        )
        saver.put(
            previous,
            checkpoint(2, {"value": [2]}, {"value": 2}),
            {"source": "loop", "step": 2},
            {"value": 2},
        )
        storage.maps["blobs"].remove(json.dumps(["", "value", 2], separators=(",", ":")))
        before = storage.snapshot()
        with pytest.raises(RuntimeError, match="missing channel blob"):
            saver.prune(["a"])
        assert storage.snapshot() == before
    finally:
        saver.close()


def test_missing_live_write_aborts_pruning_without_deleting_history():
    saver, storage = make_saver()
    try:
        saved = saver.put(
            config(),
            checkpoint(1, {"value": 1}, {"value": 1}),
            {"source": "loop", "step": 1},
            {"value": 1},
        )
        saver.put_writes(saved, [("value", 2)], "task")
        storage.maps["writes"].data.clear()
        before = storage.snapshot()
        with pytest.raises(RuntimeError, match="missing pending write"):
            saver.prune(["a"])
        assert storage.snapshot() == before
    finally:
        saver.close()


def test_backend_remove_failure_can_be_retried_without_dangling_live_heads(monkeypatch):
    class State(TypedDict):
        value: int

    child = StateGraph(State)
    child.add_node("increment", lambda s: {"value": s["value"] + 1})
    child.add_edge(START, "increment")
    child.add_edge("increment", END)
    parent = StateGraph(State)
    parent.add_node("child", child.compile())
    parent.add_edge(START, "child")
    parent.add_edge("child", END)
    saver, storage = make_saver()
    try:
        graph = parent.compile(checkpointer=saver)
        saver.run(lambda: graph.invoke({"value": 1}, config(), durability="sync"))
        original = storage.maps["checkpoints"].remove

        def fail(key):
            storage.check()
            raise RuntimeError("backend unavailable")

        monkeypatch.setattr(storage.maps["checkpoints"], "remove", fail)
        with pytest.raises(RuntimeError, match="backend unavailable"):
            saver.prune(["a"])
        assert saver.get_tuple(config()).checkpoint["channel_values"]["value"] == 2
        monkeypatch.setattr(storage.maps["checkpoints"], "remove", original)
        saver.prune(["a"])
        assert len(storage.maps["checkpoints"].data) == 1
        assert_no_orphans(saver, storage)
    finally:
        saver.close()


def test_prune_checks_backend_identity_when_flink_key_changes_without_bind():
    saver, storage = make_saver()
    try:
        graph = graph_for(saver)
        saver.invoke(graph, {"amount": 1}, thread_id="a")
        storage.current_key = "b"
        saver.invoke(graph, {"amount": 10}, thread_id="b")
        storage.current_key = "a"  # Saver still remembers b; caller forgot bind().
        before = storage.snapshot()
        with pytest.raises(ValueError, match="currently bound"):
            saver.prune(["b"])
        assert storage.snapshot() == before
    finally:
        saver.close()


def test_explicit_deleted_checkpoint_cannot_silently_start_a_new_conversation():
    saver, storage = make_saver()
    try:
        graph = graph_for(saver)
        saver.invoke(graph, {"amount": 1}, thread_id="a")
        old = saver.get_tuple(config()).config
        saver.invoke(graph, {"amount": 2}, thread_id="a")
        before = storage.snapshot()
        with pytest.raises(ValueError, match="latest checkpoint_id"):
            saver.invoke(graph, {"amount": 100}, thread_id="a", config=old)
        assert storage.snapshot() == before
        latest = saver.get_tuple(config()).config
        assert saver.invoke(graph, {"amount": 3}, thread_id="a", config=latest)["total"] == 6
    finally:
        saver.close()


def sum_updates(current, writes):
    return current + sum(writes)


def test_persistent_delta_subgraph_resumes_after_root_history_is_collected():
    class ParentState(TypedDict):
        amount: int

    class ChildState(ParentState):
        count: Annotated[int, DeltaChannel(sum_updates, snapshot_frequency=3)]

    child = StateGraph(ChildState)
    child.add_node("count", lambda s: {"count": 1})
    child.add_edge(START, "count")
    child.add_edge("count", END)
    parent = StateGraph(ParentState)
    parent.add_node("child", child.compile(checkpointer=True))
    parent.add_edge(START, "child")
    parent.add_edge("child", END)
    saver, storage = make_saver()
    child_config = {"configurable": {"thread_id": "a", "checkpoint_ns": "child"}}
    try:
        graph = parent.compile(checkpointer=saver)
        for number in range(1, 11):
            saver.invoke(graph, {"amount": number}, thread_id="a")
            child_state = saver.run(lambda: graph.get_state(child_config))
            assert child_state.values["count"] == number
            assert len(storage.maps["checkpoints"].data) <= 12
        restored, restored_storage = make_saver(snapshot=storage.snapshot())
        try:
            graph = parent.compile(checkpointer=restored)
            restored.invoke(graph, {"amount": 11}, thread_id="a")
            child_state = restored.run(lambda: graph.get_state(child_config))
            assert child_state.values["count"] == 11
            assert_no_orphans(restored, restored_storage)
        finally:
            restored.close()
    finally:
        saver.close()


def test_delta_history_survives_interrupt_resume_after_restore():
    class State(TypedDict):
        event: str
        log: Annotated[list[str], DeltaChannel(collect_updates, snapshot_frequency=3)]
        approval: str

    builder = StateGraph(State)
    builder.add_node("append", lambda s: {"log": [s["event"]]})
    builder.add_node("approve", lambda s: {"approval": interrupt("approve?")})
    builder.add_edge(START, "append")
    builder.add_edge("append", "approve")
    builder.add_edge("approve", END)
    saver, storage = make_saver()
    try:
        result = saver.invoke(
            builder.compile(checkpointer=saver), {"event": "first"}, thread_id="a"
        )
        assert result["__interrupt__"]
        restored, restored_storage = make_saver(snapshot=storage.snapshot())
        try:
            result = restored.invoke(
                builder.compile(checkpointer=restored),
                Command(resume="approved"),
                thread_id="a",
            )
            assert result["log"] == ["first"]
            assert result["approval"] == "approved"
            assert_no_orphans(restored, restored_storage)
        finally:
            restored.close()
    finally:
        saver.close()


def test_restore_with_slower_clock_advances_head(monkeypatch):
    import time

    from langgraph.checkpoint.base import id as checkpoint_ids

    saver, storage = make_saver()
    try:
        saver.invoke(graph_for(saver), {"amount": 10}, thread_id="a")
        snapshot = storage.snapshot()
    finally:
        saver.close()

    # Simulate a fresh UUID generator on a machine with an earlier clock.
    earlier = time.time_ns() - 60_000_000_000
    monkeypatch.setattr(checkpoint_ids, "_last_v6_timestamp", None)
    monkeypatch.setattr(time, "time_ns", lambda: earlier)
    restored, _ = make_saver(snapshot=snapshot)
    try:
        graph = graph_for(restored)
        for amount, total in [(2, 12), (3, 15)]:
            assert restored.invoke(graph, {"amount": amount}, thread_id="a")["total"] == total
            assert restored.get_tuple(config()).checkpoint["channel_values"]["total"] == total
    finally:
        restored.close()


def test_replaying_ancestor_does_not_move_head_back_after_clock_skew():
    saver, _ = make_saver()
    try:
        old = checkpoint(9, {}, {})
        new = checkpoint(1, {}, {})
        metadata = {"source": "loop", "step": 1}
        parent = saver.put(config(), old, metadata, {})
        saver.put(parent, new, metadata, {})
        saver.put(config(), old, metadata, {})
        saver.prune(["a"])
        assert saver.get_tuple(config()).checkpoint["id"] == new["id"]
        assert saver.get_tuple(parent) is None
    finally:
        saver.close()


def test_missing_head_record_fails_before_graph_can_replace_it():
    saver, storage = make_saver()
    try:
        graph = graph_for(saver)
        saver.invoke(graph, {"amount": 10}, thread_id="a")
        latest = saver.get_tuple(config()).config
        storage.maps["checkpoints"].clear()
        before = storage.snapshot()
        for requested in [None, latest]:
            with pytest.raises(RuntimeError, match="head references a missing checkpoint"):
                saver.invoke(graph, {"amount": 1}, thread_id="a", config=requested)
            assert storage.snapshot() == before
    finally:
        saver.close()


def test_delete_thread_rejects_stale_binding_on_operator_and_worker():
    saver, storage = make_saver()
    try:
        graph = graph_for(saver)
        saver.invoke(graph, {"amount": 1}, thread_id="a")
        storage.current_key = "b"
        saver.invoke(graph, {"amount": 2}, thread_id="b")
        storage.current_key = "a"
        before = storage.snapshot()
        with pytest.raises(ValueError, match="currently bound"):
            saver.delete_thread("b")
        with pytest.raises(ValueError, match="currently bound"):
            saver.run(lambda: saver.delete_thread("b"))
        assert storage.snapshot() == before
        saver.bind("a")
        saver.run(lambda: saver.delete_thread("a"))
        assert saver.get_tuple(config()) is None
    finally:
        saver.close()


def test_nonempty_top_level_namespace_rejected_before_binding():
    saver, storage = make_saver()
    try:
        storage.current_key = "b"
        before = storage.snapshot()
        with pytest.raises(ValueError, match="checkpoint_ns"):
            saver.invoke(
                graph_for(saver),
                {"amount": 5},
                thread_id="b",
                config={"configurable": {"checkpoint_ns": "other"}},
            )
        assert storage.snapshot() == before
    finally:
        saver.close()
