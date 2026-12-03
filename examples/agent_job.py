"""A LangChain tool-calling agent as a PyFlink operator. Requires agent,flink extras."""

import json
import os
import sys
from pathlib import Path
from typing import Annotated, Any

from dotenv import load_dotenv
from langchain.agents import create_agent
from langchain.tools import tool
from langchain_openai import ChatOpenAI
from langgraph.graph.state import CompiledStateGraph
from pydantic import BaseModel, ConfigDict, StringConstraints
from pyflink.common import Configuration, Types
from pyflink.datastream import StreamExecutionEnvironment

from lg_flink_state_saver import FlinkStateSaver, LangGraphProcessFunction


class ShippingFeeArgs(BaseModel):
    """Validate and normalize the model's shipping-tool arguments."""

    model_config = ConfigDict(extra="forbid")
    city: Annotated[str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)]


@tool(args_schema=ShippingFeeArgs)
def shipping_fee(city: str) -> str:
    """Look up the shipping fee in yuan for a Chinese city."""
    fee = {"北京": 10, "上海": 12, "杭州": 8}.get(city, 15)
    return f"{city}运费：{fee}元"


def build_agent(saver: FlinkStateSaver) -> CompiledStateGraph[Any, Any, Any, Any]:
    """Create the model and tool-calling agent inside a Flink worker."""
    return create_agent(
        ChatOpenAI(
            model=os.environ["OPENAI_MODEL"],
            temperature=0,
            timeout=60,
            max_retries=2,
        ),
        tools=[shipping_fee],
        system_prompt="你是快递助手。查询运费时调用工具，回答简短，并记住用户的城市。",
        checkpointer=saver,
    )


def agent_input(row: tuple[str, str]) -> dict[str, list[dict[str, str]]]:
    """Convert a session record to a LangChain user message."""
    return {"messages": [{"role": "user", "content": row[1]}]}


def agent_output(row: tuple[str, str], result: dict[str, Any]) -> str:
    """Serialize the session identifier and final model response."""
    return json.dumps(
        {"session_id": row[0], "answer": result["messages"][-1].content},
        ensure_ascii=False,
    )


def main() -> None:
    """Load local model settings and execute the bounded PyFlink demo."""
    env_file = Path(__file__).resolve().parents[1] / ".env"
    load_dotenv(env_file, override=False)
    missing = [name for name in ("OPENAI_API_KEY", "OPENAI_MODEL") if not os.getenv(name)]
    if missing:
        raise SystemExit(f"Set {', '.join(missing)} in {env_file} or environment variables")
    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    env.enable_checkpointing(10_000)
    (
        env.from_collection(
            [
                ("alice", "我住杭州，运费多少？"),
                ("bob", "上海运费多少？"),
                ("alice", "我刚才说住哪个城市？"),
            ],
            type_info=Types.TUPLE([Types.STRING(), Types.STRING()]),
        )
        .key_by(lambda row: row[0], key_type=Types.STRING())
        .process(
            LangGraphProcessFunction(
                build_agent,
                input_mapper=agent_input,
                output_mapper=agent_output,
            ),
            output_type=Types.STRING(),
        )
        .uid("shipping-agent-v1")
        .print()
    )
    env.execute("minimal-langchain-agent")


if __name__ == "__main__":
    main()
