"""Marshal state reads and writes onto the operator thread, with record-local read caches."""

from concurrent.futures import Future, ThreadPoolExecutor
from contextvars import copy_context
from queue import Queue
from threading import Lock, get_ident


class StateIO:
    """Run synchronous LangGraph while the operator thread services state requests.

    Nodes/subgraphs and persistence workers may request historical rows. Only the
    operator thread touches PyFlink state, including consuming its iterators.
    """

    def __init__(self):
        self.owner = get_ident()
        self.requests = Queue()
        self._lifecycle = Lock()
        self._running = False
        self._accepting = False
        self._closed = False
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="langgraph")

    def assert_owner(self):
        if get_ident() != self.owner:
            raise RuntimeError("Flink state access must run on the operator thread")

    def call(self, operation):
        with self._lifecycle:
            if self._closed:
                raise RuntimeError("StateIO is closed")
            if get_ident() != self.owner:
                if not self._accepting:
                    raise RuntimeError("Worker state access requires an active saver.run()")
                response = Future()
                self.requests.put((operation, response))
            else:
                response = None
        return operation() if response is None else response.result()

    def _finish(self, _):
        # Queue the completion marker while excluding new requests. Requests
        # already accepted stay ahead of the marker and are always serviced.
        with self._lifecycle:
            self._accepting = False
            self.requests.put(None)

    def run(self, operation):
        self.assert_owner()
        with self._lifecycle:
            if self._closed:
                raise RuntimeError("StateIO is closed")
            if self._running:
                raise RuntimeError("StateIO.run() cannot be nested")
            self._running = self._accepting = True
        try:
            result = self.executor.submit(copy_context().run, operation)
            result.add_done_callback(self._finish)
            while True:
                request = self.requests.get()
                if request is None:
                    return result.result()
                operation, response = request
                try:
                    response.set_result(operation())
                except BaseException as exc:  # noqa: BLE001 - propagate RPC failures
                    response.set_exception(exc)
        finally:
            with self._lifecycle:
                self._running = self._accepting = False

    def close(self):
        self.assert_owner()
        with self._lifecycle:
            if self._running:
                raise RuntimeError("Cannot close StateIO during run()")
            self._closed = True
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
