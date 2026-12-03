from typing import TypedDict

import pytest
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from tests.state_backend import ManagedGraph, make_saver


def test_forks_keep_independent_channel_values_after_restore():
    class State(TypedDict):
        value: list[str]

    builder = StateGraph(State)
    builder.add_node("echo", lambda state: {"value": state["value"]})
    builder.add_edge(START, "echo")
    builder.add_edge("echo", END)
    saver, storage = make_saver("a")
    config = {"configurable": {"thread_id": "a"}}
    graph = ManagedGraph(builder.compile(checkpointer=saver), saver)
    try:
        graph.invoke({"value": ["root"]}, config)
        root = graph.get_state(config).config
        graph.invoke({"value": ["branch-a"]}, root)
        branch_a = graph.get_state(config).config
        graph.invoke({"value": ["branch-b"]}, root)
        branch_b = graph.get_state(config).config
        restored, _ = make_saver("a", storage.snapshot())
        try:
            graph = ManagedGraph(builder.compile(checkpointer=restored), restored)
            assert graph.get_state(root).values["value"] == ["root"]
            assert graph.get_state(branch_a).values["value"] == ["branch-a"]
            assert graph.get_state(branch_b).values["value"] == ["branch-b"]
        finally:
            restored.close()
    finally:
        saver.close()


def test_pending_writes_survive_failure_and_restore():
    class State(TypedDict, total=False):
        a: int
        b: int

    calls = {"a": 0, "b": 0}

    def successful(state):
        calls["a"] += 1
        return {"a": 1}

    def flaky(state):
        calls["b"] += 1
        if calls["b"] == 1:
            raise RuntimeError("transient infrastructure failure")
        return {"b": 2}

    def compile_graph(saver):
        builder = StateGraph(State)
        builder.add_node("successful", successful)
        builder.add_node("flaky", flaky)
        for node in ("successful", "flaky"):
            builder.add_edge(START, node)
            builder.add_edge(node, END)
        return ManagedGraph(builder.compile(checkpointer=saver), saver)

    saver, storage = make_saver("thread")
    try:
        config = {"configurable": {"thread_id": "thread"}}
        with pytest.raises(RuntimeError, match="transient"):
            compile_graph(saver).invoke({}, config, durability="sync")
        assert saver.get_tuple(config).pending_writes
        restored, _ = make_saver("thread", storage.snapshot())
        try:
            result = compile_graph(restored).invoke(None, config, durability="sync")
            assert result == {"a": 1, "b": 2}
            assert calls == {"a": 1, "b": 2}
        finally:
            restored.close()
    finally:
        saver.close()


def test_interrupt_resume_namespace_and_metadata():
    class State(TypedDict):
        value: str

    builder = StateGraph(State)
    builder.add_node("approve", lambda state: {"value": interrupt("approve?")})
    builder.add_edge(START, "approve")
    builder.add_edge("approve", END)
    saver, storage = make_saver("a")
    try:
        config = {
            "configurable": {"thread_id": "a", "checkpoint_ns": ""},
            "metadata": {"tenant": "demo"},
        }
        ManagedGraph(builder.compile(checkpointer=saver), saver).invoke(
            {"value": "initial"}, config
        )
        restored, _ = make_saver("a", storage.snapshot())
        try:
            result = ManagedGraph(builder.compile(checkpointer=restored), restored).invoke(
                Command(resume="approved"), config
            )
            assert result["value"] == "approved"
            checkpoints = list(restored.list(config, filter={"tenant": "demo"}))
            assert checkpoints
            assert len(list(restored.list(config, limit=1))) == 1
            assert list(restored.list(config, limit=0)) == []
            assert (
                next(restored.list(config, before=checkpoints[0].config)).config
                == checkpoints[1].config
            )
            restored.delete_thread("a")
            assert restored.get_tuple(config) is None
        finally:
            restored.close()
    finally:
        saver.close()
