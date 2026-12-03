from concurrent.futures import ThreadPoolExecutor
from typing import TypedDict

import pytest
from langgraph.graph import END, START, StateGraph

from lg_flink_state_saver import FlinkStateSaver
from tests.state_backend import make_saver


class State(TypedDict):
    amount: int
    total: int


def graph_for(saver):
    graph = StateGraph(State)
    graph.add_node("add", lambda s: {"total": s.get("total", 0) + s["amount"]})
    graph.add_edge(START, "add")
    graph.add_edge("add", END)
    return graph.compile(checkpointer=saver)


def test_invoke_isolates_keys_and_recovers_from_snapshot():
    saver, storage = make_saver()
    try:
        graph = graph_for(saver)
        assert saver.invoke(graph, {"amount": 2}, thread_id="a")["total"] == 2
        storage.current_key = "b"
        assert saver.invoke(graph, {"amount": 10}, thread_id="b")["total"] == 10
        storage.current_key = "a"
        assert saver.invoke(graph, {"amount": 3}, thread_id="a")["total"] == 5
        restored, _ = make_saver(snapshot=storage.snapshot())
        try:
            assert restored.invoke(graph_for(restored), {"amount": 4}, thread_id="a")["total"] == 9
        finally:
            restored.close()
    finally:
        saver.close()


def test_invoke_preserves_config_and_rejects_mismatched_or_invalid_thread():
    saver, _ = make_saver()
    cfg = {"configurable": {"checkpoint_ns": ""}, "metadata": {"tenant": "demo"}}
    try:
        graph = graph_for(saver)
        saver.invoke(graph, {"amount": 1}, thread_id="a", config=cfg)
        assert cfg == {"configurable": {"checkpoint_ns": ""}, "metadata": {"tenant": "demo"}}
        row = saver.get_tuple({"configurable": {"thread_id": "a"}})
        assert row.metadata["tenant"] == "demo"
        for thread in (1, None, ""):
            with pytest.raises(ValueError, match="non-empty string"):
                saver.invoke(graph, {}, thread_id=thread)
        with pytest.raises(ValueError, match="does not match"):
            saver.invoke(graph, {}, thread_id="a", config={"configurable": {"thread_id": "b"}})
        with pytest.raises(ValueError, match="durability"):
            saver.invoke(graph, {}, thread_id="a", durability="async")
    finally:
        saver.close()


def test_bind_cannot_silently_move_state_ownership_to_worker_thread():
    saver, _ = make_saver()
    try:
        with ThreadPoolExecutor(1) as pool, pytest.raises(RuntimeError, match="operator thread"):
            pool.submit(saver.bind, "a").result(timeout=5)
    finally:
        saver.close()


def test_failed_operation_does_not_break_next_invocation():
    saver, _ = make_saver()
    try:

        def fail():
            raise RuntimeError("node failed")

        with pytest.raises(RuntimeError, match="node failed"):
            saver.run(fail)
        assert saver.invoke(graph_for(saver), {"amount": 1}, thread_id="a")["total"] == 1
    finally:
        saver.close()


def test_basic_import_does_not_require_pyflink():
    import subprocess
    import sys

    code = """
import sys
class Block:
    def find_spec(self, fullname, *args):
        if fullname == "pyflink" or fullname.startswith("pyflink."):
            raise ImportError("PyFlink intentionally unavailable")
sys.meta_path.insert(0, Block())
from lg_flink_state_saver import FlinkStateSaver
assert FlinkStateSaver
assert "pyflink" not in sys.modules
"""
    subprocess.run([sys.executable, "-c", code], check=True, timeout=20)


def test_runtime_context_factory_registers_versioned_descriptors():
    pytest.importorskip("pyflink")

    class Context:
        def __init__(self):
            self.names = []

        def get_map_state(self, descriptor):
            self.names.append(descriptor.get_name())
            return object()

        def get_state(self, descriptor):
            self.names.append(descriptor.get_name())
            return object()

    ctx = Context()
    saver = FlinkStateSaver.from_runtime_context(ctx, state_prefix="custom-v1")
    try:
        assert set(ctx.names) == {
            f"custom-v1-{name}"
            for name in ("checkpoints", "blobs", "writes", "write_index", "heads", "thread")
        }
    finally:
        saver.close()


def test_failed_bind_invalidates_previous_thread():
    saver, storage = make_saver()
    try:
        graph = graph_for(saver)
        saver.invoke(graph, {"amount": 1}, thread_id="a")
        storage.current_key = "b"
        saver.invoke(graph, {"amount": 10}, thread_id="b")
        storage.current_key = "a"
        with pytest.raises(ValueError, match="do not match"):
            saver.bind("b")
        with pytest.raises(ValueError, match="Bind the current Flink key"):
            saver.get_tuple({"configurable": {"thread_id": "b"}})
        with pytest.raises(ValueError, match="Bind the current Flink key"):
            list(saver.list(None))
        assert saver.invoke(graph, {"amount": 2}, thread_id="a")["total"] == 3
    finally:
        saver.close()


def test_native_callback_handoff_between_records_is_safe_but_not_during_run():
    from threading import get_ident

    saver, storage = make_saver()
    saver._allow_callback_handoff = True
    graph = graph_for(saver)
    try:
        assert saver.invoke(graph, {"amount": 1}, thread_id="a")["total"] == 1

        def next_bundle():
            storage.owner = get_ident()
            assert saver.invoke(graph, {"amount": 2}, thread_id="a")["total"] == 3
            with pytest.raises(RuntimeError, match="execution is active"):
                saver.run(saver.io.adopt_current_thread)
            saver.close()

        with ThreadPoolExecutor(1) as pool:
            pool.submit(next_bundle).result(timeout=10)
    finally:
        storage.owner = get_ident()
        saver.close()  # close is idempotent even on the final callback thread.
