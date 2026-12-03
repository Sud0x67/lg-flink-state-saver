"""Offline LangGraph smoke demo: keyed sums, no model or API key required."""

import sys
from typing import TypedDict

from langgraph.graph import END, START, StateGraph
from pyflink.common import Configuration, Types
from pyflink.datastream import StreamExecutionEnvironment

from lg_flink_state_saver import LangGraphProcessFunction


class State(TypedDict):
    amount: int
    total: int


def build_graph(saver):
    graph = StateGraph(State)
    graph.add_node("add", lambda s: {"total": s.get("total", 0) + s["amount"]})
    graph.add_edge(START, "add")
    graph.add_edge("add", END)
    return graph.compile(checkpointer=saver)


def main():
    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    env.enable_checkpointing(1000)
    (
        env.from_collection(
            [("alice", 1), ("bob", 10), ("alice", 2)],
            type_info=Types.TUPLE([Types.STRING(), Types.INT()]),
        )
        .key_by(lambda row: row[0], key_type=Types.STRING())
        .process(
            LangGraphProcessFunction(
                build_graph,
                input_mapper=lambda row: {"amount": row[1]},
                output_mapper=lambda row, result: f"{row[0]}:{result['total']}",
            ),
            output_type=Types.STRING(),
        )
        .uid("keyed-sum-v1")
        .print()
    )
    env.execute("minimal-langgraph")


if __name__ == "__main__":
    main()
