"""Marshal state reads and writes onto the operator thread, with record-local read caches."""

from concurrent.futures import Future, ThreadPoolExecutor
from contextvars import copy_context
from queue import Queue
from threading import get_ident


class StateIO:
    """Run synchronous LangGraph while the operator thread services state requests.

    Nodes/subgraphs and persistence workers may request historical rows. Only the
    operator thread touches PyFlink state, including consuming its iterators.
    """

    def __init__(self):
        self.owner = get_ident()
        self.requests = Queue()
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="langgraph")

    def assert_owner(self):
        if get_ident() != self.owner:
            raise RuntimeError("Flink state access must run on the operator thread")

    def call(self, operation):
        if get_ident() == self.owner:
            return operation()
        response = Future()
        self.requests.put((operation, response))
        return response.result()

    def run(self, operation):
        self.assert_owner()
        result = self.executor.submit(copy_context().run, operation)
        result.add_done_callback(lambda _: self.requests.put(None))
        while True:
            request = self.requests.get()
            if request is None:
                return result.result()
            operation, response = request
            try:
                response.set_result(operation())
            except BaseException as exc:  # noqa: BLE001 - propagate every RPC failure to its caller
                response.set_exception(exc)

    def close(self):
        self.executor.shutdown(wait=True)


class StateTable:
    """A read cache over MapState; mutations synchronously run on its owner thread."""

    def __init__(self, state, io: StateIO):
        self.state = state
        self.io = io
        self.reset()

    def reset(self):
        self.cache = {}

    def get(self, key):
        if key not in self.cache:
            raw = self.io.call(lambda: self.state.get(key))
            self.cache[key] = bytes(raw) if raw is not None else None
        return self.cache[key]

    def put(self, key, value):
        self.io.call(lambda: self.state.put(key, value))
        self.cache[key] = value

    def keys(self):
        # Consume the backend iterator on its owner thread as well.
        return set(self.io.call(lambda: list(self.state.keys())))

    def clear(self):
        self.io.call(self.state.clear)
        self.reset()
