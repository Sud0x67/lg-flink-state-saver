"""Continuous keyed sum job used by the real checkpoint/rescale test."""

import argparse
import json
import sys
from typing import TypedDict

from langgraph.graph import END, START, StateGraph
from pyflink.common import Configuration, Duration, Encoder, Types, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.checkpoint_config import ExternalizedCheckpointRetention
from pyflink.datastream.connectors.file_system import (
    FileSink,
    FileSource,
    RollingPolicy,
    StreamFormat,
)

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


class SumOperator(LangGraphProcessFunction):
    def process_element(self, value, ctx):
        for result in super().process_element(value, ctx):
            config = {"configurable": {"thread_id": ctx.get_current_key()}}
            assert len(list(self.saver.list(config))) == 1
            yield result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("source")
    parser.add_argument("output")
    parser.add_argument("checkpoints")
    parser.add_argument("--parallelism", type=int, default=1)
    parser.add_argument("--restore")
    args = parser.parse_args()
    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    config.set_integer("python.fn-execution.bundle.size", 1)
    config.set_string("execution.checkpointing.dir", args.checkpoints)
    if args.restore:
        config.set_string("execution.savepoint.path", args.restore)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(args.parallelism)
    env.enable_checkpointing(1000)
    env.get_checkpoint_config().set_externalized_checkpoint_retention(
        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION
    )
    source = (
        FileSource.for_record_stream_format(StreamFormat.text_line_format(), args.source)
        .monitor_continuously(Duration.of_millis(200))
        .build()
    )
    result = (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "files", Types.STRING())
        .uid("files-v1")
        .key_by(lambda s: json.loads(s)["key"], key_type=Types.STRING())
        .process(
            SumOperator(
                build_graph,
                input_mapper=lambda s: {"amount": json.loads(s)["amount"]},
                output_mapper=lambda s, r: json.dumps(
                    {"id": json.loads(s)["id"], "total": r["total"]}
                ),
            ),
            output_type=Types.STRING(),
        )
        .uid("sum-v1")
    )
    sink = (
        FileSink.for_row_format(args.output, Encoder.simple_string_encoder("UTF-8"))
        .with_rolling_policy(RollingPolicy.on_checkpoint_rolling_policy())
        .build()
    )
    result.sink_to(sink).uid("sink-v1")
    env.execute("latest-state-restore-test")


if __name__ == "__main__":
    main()
