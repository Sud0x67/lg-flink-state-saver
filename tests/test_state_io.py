"""Verify backend visibility and read-cache coherence while a graph is still running."""

import pytest
from langgraph.checkpoint.base import empty_checkpoint

from lg_flink_state_saver.state_io import StateIO, StateTable
from tests.state_backend import MemoryState, make_saver


def test_checkpoint_and_writes_reach_backend_before_graph_operation_returns():
    saver, storage = make_saver()
    try:

        def operation():
            cp = empty_checkpoint()
            cp.update(channel_values={"value": [42]}, channel_versions={"value": 1})
            config = {"configurable": {"thread_id": "a", "checkpoint_ns": ""}}
            saved = saver.put(config, cp, {"source": "loop", "step": 1}, {"value": 1})
            saver.put_writes(saved, [("value", [43])], "task")
            # Inspect the underlying state on its owner thread while operation()
            # is still running. A saver-local write set cannot satisfy this check.
            snapshot = saver.io.run_on_operator_thread(storage.snapshot)
            for name in ("checkpoints", "blobs", "writes", "write_index", "heads"):
                assert snapshot["maps"]["a"].get(name), name
            assert snapshot["values"]["a"]["identity"] == "a"

        saver.run(operation)
    finally:
        saver.close()


def test_direct_put_and_clear_keep_read_cache_coherent():
    storage = MemoryState()
    state = storage.maps["blobs"]
    state.put("existing", b"old")
    io = StateIO()
    table = StateTable(state, io)
    try:

        def operation():
            assert table.get("existing") == b"old"
            assert table.get("existing") == b"old"
            assert len(storage.reads) == 1
            assert table.get("new") is None
            table.put("existing", b"updated")
            table.put("new", b"created")
            # Direct state inspection bypasses the StateTable read cache.
            assert io.run_on_operator_thread(lambda: dict(state.data)) == {
                "existing": b"updated",
                "new": b"created",
            }
            assert table.get("existing") == b"updated"
            assert table.get("new") == b"created"
            assert len(storage.reads) == 2
            assert table.keys() == {"existing", "new"}
            table.clear()
            assert io.run_on_operator_thread(lambda: dict(state.data)) == {}
            assert table.keys() == set()
            assert table.get("existing") is None
            table.put("existing", b"recreated")
            assert table.get("existing") == b"recreated"
            assert table.keys() == {"existing"}

        io.run_graph_callback(operation)
    finally:
        io.close()


@pytest.mark.parametrize("method", ["put", "clear", "remove"])
def test_failed_state_mutation_does_not_poison_read_cache(monkeypatch, method):
    storage = MemoryState()
    state = storage.maps["blobs"]
    state.put("key", b"old")
    io = StateIO()
    table = StateTable(state, io)
    assert table.get("key") == b"old"

    def fail(*args):
        storage.check()
        raise RuntimeError("state service unavailable")

    monkeypatch.setattr(state, method, fail)
    try:
        with pytest.raises(RuntimeError, match="state service unavailable"):
            operations = {
                "put": lambda: table.put("key", b"unwritten"),
                "clear": table.clear,
                "remove": lambda: table.remove("key"),
            }
            io.run_graph_callback(operations[method])
        assert io.run_graph_callback(lambda: table.get("key")) == b"old"
        assert state.data["key"] == b"old"
    finally:
        io.close()


@pytest.mark.parametrize("after_run", [False, True])
def test_worker_access_outside_run_fails_instead_of_hanging(after_run):
    from queue import Queue
    from threading import Thread

    io = StateIO()
    errors = Queue()

    def access():
        try:
            io.run_on_operator_thread(lambda: 42)
        except RuntimeError as exc:
            errors.put(str(exc))

    try:
        if after_run:
            assert io.run_graph_callback(lambda: io.run_on_operator_thread(lambda: 42)) == 42
        worker = Thread(target=access, daemon=True)
        worker.start()
        worker.join(timeout=2)
        assert not worker.is_alive(), "Unserviced state request hung outside run()"
        assert "active saver.run()" in errors.get_nowait()
    finally:
        io.close()


def test_nested_run_and_close_during_run_fail_without_breaking_service():
    io = StateIO()
    try:
        for operation, message in (
            (lambda: io.run_graph_callback(lambda: None), "cannot be nested"),
            (io.close, "during run"),
        ):
            with pytest.raises(RuntimeError, match=message):
                io.run_graph_callback(
                    lambda operation=operation: io.run_on_operator_thread(operation)
                )
            assert io.run_graph_callback(lambda: io.run_on_operator_thread(lambda: 42)) == 42
    finally:
        io.close()
    with pytest.raises(RuntimeError, match="closed"):
        io.run_graph_callback(lambda: None)


def test_remove_reaches_backend_and_invalidates_cached_rows():
    storage = MemoryState()
    io = StateIO()
    table = StateTable(storage.maps["blobs"], io)
    try:
        table.put("key", b"stored")
        assert table.get("key") == b"stored"
        io.run_graph_callback(lambda: table.remove("key"))
        assert not storage.maps["blobs"].data
        assert table.get("key") is None
        table.remove("key")  # Removing an absent row is idempotent.
    finally:
        io.close()
