"""A keyed PyFlink operator for synchronous LangGraph graphs and LangChain agents."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Any

from langchain_core.runnables import RunnableConfig
from pyflink.datastream import KeyedProcessFunction

from ._types import InvokableGraph
from .saver import FlinkStateSaver

if TYPE_CHECKING:
    from pyflink.datastream.functions import RuntimeContext


class LangGraphProcessFunction(KeyedProcessFunction):
    """Build a graph once per worker, and invoke it once per input.

    graph_factory(saver) must compile the graph / create the agent with the supplied
    checkpointer. Factories and mappers must be serializable; construct clients
    inside the factory, never on the submission machine. Use string Flink keys.
    Each successful invocation prunes old checkpoints and unreferenced blobs.
    """

    def __init__(
        self,
        graph_factory: Callable[[FlinkStateSaver], InvokableGraph],
        *,
        input_mapper: Callable[[Any], Any] | None = None,
        output_mapper: Callable[[Any, Any], Any] | None = None,
        state_prefix: str = "lg-flink-v1",
        config: RunnableConfig | None = None,
    ) -> None:
        self.graph_factory = graph_factory
        self.input_mapper = input_mapper
        self.output_mapper = output_mapper
        self.state_prefix = state_prefix
        self.config = config

    def open(self, runtime_context: RuntimeContext) -> None:
        """Create managed state and build the graph in the worker process."""
        self.saver = FlinkStateSaver.from_runtime_context(
            runtime_context,
            state_prefix=self.state_prefix,
        )
        try:
            self.graph = self.graph_factory(self.saver)
        except BaseException:
            self.saver.close()
            raise

    def process_element(self, value: Any, ctx: KeyedProcessFunction.Context) -> Iterator[Any]:
        """Invoke the graph for the current key and emit its mapped result."""
        graph_input = self.input_mapper(value) if self.input_mapper else value
        result = self.saver.invoke(
            self.graph,
            graph_input,
            thread_id=ctx.get_current_key(),
            config=self.config,
        )
        yield self.output_mapper(value, result) if self.output_mapper else result

    def close(self) -> None:
        """Release the saver executor when the worker closes."""
        if hasattr(self, "saver"):
            self.saver.close()
