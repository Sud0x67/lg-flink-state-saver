"""A keyed PyFlink operator for synchronous LangGraph graphs and LangChain agents."""

from pyflink.datastream import KeyedProcessFunction

from .saver import FlinkStateSaver


class LangGraphProcessFunction(KeyedProcessFunction):
    """Build a graph once per worker, and invoke it once per input.

    graph_factory(saver) must compile the graph / create the agent with the supplied
    checkpointer. Factories and mappers must be serializable; construct clients
    inside the factory, never on the submission machine. Use string Flink keys.
    """

    def __init__(
        self,
        graph_factory,
        *,
        input_mapper=None,
        output_mapper=None,
        state_prefix="lg-flink-v1",
        config=None,
    ):
        self.graph_factory = graph_factory
        self.input_mapper = input_mapper
        self.output_mapper = output_mapper
        self.state_prefix = state_prefix
        self.config = config

    def open(self, runtime_context):
        self.saver = FlinkStateSaver.from_runtime_context(
            runtime_context,
            state_prefix=self.state_prefix,
        )
        try:
            self.graph = self.graph_factory(self.saver)
        except BaseException:
            self.saver.close()
            raise

    def process_element(self, value, ctx):
        graph_input = self.input_mapper(value) if self.input_mapper else value
        result = self.saver.invoke(
            self.graph,
            graph_input,
            thread_id=ctx.get_current_key(),
            config=self.config,
        )
        yield self.output_mapper(value, result) if self.output_mapper else result

    def close(self):
        if hasattr(self, "saver"):
            self.saver.close()
