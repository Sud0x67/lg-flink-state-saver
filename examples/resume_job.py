"""Pause an approval graph and resume it from later keyed PyFlink events."""

import json
import sys
from typing import Any, Literal, NotRequired, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import Command, interrupt
from pyflink.common import Configuration, Types
from pyflink.datastream import StreamExecutionEnvironment

from lg_flink_state_saver import FlinkStateSaver, LangGraphProcessFunction


class Event(TypedDict):
    """Submit an amount or provide an approval for the current session."""

    session_id: str
    action: Literal["submit", "resume"]
    amount: NotRequired[int]
    approved: NotRequired[bool]


class State(TypedDict):
    """Keep the submitted amount and its eventual approval decision."""

    amount: int
    approved: NotRequired[bool]
    status: NotRequired[str]


def request_approval(state: State) -> dict[str, bool]:
    """Suspend until a later event supplies the approval decision."""
    # On resume, this node starts again and interrupt() returns the supplied value.
    approved = interrupt({"question": "Approve this amount?", "amount": state["amount"]})
    if not isinstance(approved, bool):
        raise ValueError("The resume value must be a boolean")
    return {"approved": approved}


def finish(state: State) -> dict[str, str]:
    """Record the decision after approval resumes; perform no external side effects."""
    return {"status": "approved" if state["approved"] else "rejected"}


def build_graph(saver: FlinkStateSaver) -> CompiledStateGraph[State, Any, State, State]:
    """Compile the approval graph using Flink managed checkpoint state."""
    graph = StateGraph(State)
    graph.add_node("request_approval", request_approval)
    graph.add_node("finish", finish)
    graph.add_edge(START, "request_approval")
    graph.add_edge("request_approval", "finish")
    graph.add_edge("finish", END)
    return graph.compile(checkpointer=saver)


def graph_input(event: Event) -> dict[str, int] | Command[Any]:
    """Convert a new request to graph input, or an approval to a resume command."""
    if event["action"] == "submit":
        return {"amount": event["amount"]}
    return Command(resume=event["approved"])


def graph_output(event: Event, result: dict[str, Any]) -> str:
    """Emit either the pending approval request or the final decision as JSON."""
    pending = result.get("__interrupt__")
    if pending:
        return json.dumps(
            {"session_id": event["session_id"], "status": "pending", "request": pending[0].value}
        )
    return json.dumps(
        {
            "session_id": event["session_id"],
            "status": result["status"],
            "amount": result["amount"],
        }
    )


def main() -> None:
    """Run interleaved requests and approvals in a bounded local Flink job."""
    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    config.set_integer("python.fn-execution.bundle.size", 1)
    config.set_string("restart-strategy.type", "none")
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    env.enable_checkpointing(1000)
    events: list[Event] = [
        {"session_id": "alice", "action": "submit", "amount": 120},
        {"session_id": "bob", "action": "submit", "amount": 80},
        {"session_id": "bob", "action": "resume", "approved": False},
        {"session_id": "alice", "action": "resume", "approved": True},
    ]
    (
        env.from_collection(events)
        .key_by(lambda event: event["session_id"], key_type=Types.STRING())
        .process(
            LangGraphProcessFunction(
                build_graph,
                input_mapper=graph_input,
                output_mapper=graph_output,
            ),
            output_type=Types.STRING(),
        )
        .uid("approval-resume-v1")
        .print()
    )
    env.execute("minimal-langgraph-resume")


if __name__ == "__main__":
    main()
