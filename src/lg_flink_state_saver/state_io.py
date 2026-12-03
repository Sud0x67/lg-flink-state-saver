"""Marshal state reads and writes onto the operator thread, with record-local read caches."""

from __future__ import annotations

from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from contextvars import copy_context
from queue import Queue
from threading import Lock, get_ident
from typing import Any, TypeVar

from ._types import StateMap, StateRequest

T = TypeVar("T")


class StateIO:
    """Run synchronous LangGraph while the operator thread services state requests.

    Nodes/subgraphs and persistence workers may request historical rows. Only the
    operator thread touches PyFlink state, including consuming its iterators.
    """

    def __init__(self) -> None:
        self.owner = get_ident()
        self.requests: Queue[StateRequest[Any] | None] = Queue()
        self._lifecycle = Lock()
        self._running = False
        self._accepting = False
        self._closed = False
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="langgraph")

    def assert_owner(self) -> None:
        """Reject state access from a thread other than the operator thread."""
        if get_ident() != self.owner:
            raise RuntimeError("Flink state access must run on the operator thread")

    def adopt_current_thread(self) -> None:
        """Accept a PyFlink callback-thread handoff between graph invocations."""
        with self._lifecycle:
            if self._running:
                raise RuntimeError("Cannot hand off state while graph execution is active")
            self.owner = get_ident()

    def assert_idle(self) -> None:
        """Reject maintenance while graph execution can still access state."""
        self.assert_owner()
        with self._lifecycle:
            if self._closed:
                raise RuntimeError("StateIO is closed")
            if self._running:
                raise RuntimeError("State maintenance requires an idle operator thread")

    def call(self, operation: Callable[[], T]) -> T:
        """Execute an operation on the owner thread and return its result."""
        response: Future[T] | None = None
        with self._lifecycle:
            if self._closed:
                raise RuntimeError("StateIO is closed")
            if get_ident() != self.owner:
                if not self._accepting:
                    raise RuntimeError("Worker state access requires an active saver.run()")
                pending: Future[T] = Future()
                self.requests.put(StateRequest(operation, pending))
                response = pending
        return operation() if response is None else response.result()

    def _finish(self, _: Future[Any]) -> None:
        # Queue the completion marker while excluding new requests. Requests
        # already accepted stay ahead of the marker and are always serviced.
        with self._lifecycle:
            self._accepting = False
            self.requests.put(None)

    def run(self, operation: Callable[[], T]) -> T:
        """Run a graph operation while servicing its managed-state requests."""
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
                try:
                    request.response.set_result(request.operation())
                except BaseException as exc:  # noqa: BLE001 - propagate RPC failures
                    request.response.set_exception(exc)
        finally:
            with self._lifecycle:
                self._running = self._accepting = False

    def close(self) -> None:
        """Release the graph executor after the active invocation has finished."""
        self.assert_owner()
        with self._lifecycle:
            if self._running:
                raise RuntimeError("Cannot close StateIO during run()")
            self._closed = True
        self.executor.shutdown(wait=True)


class StateTable:
    """A read cache over MapState; mutations synchronously run on its owner thread."""

    def __init__(self, state: StateMap, io: StateIO) -> None:
        self.state = state
        self.io = io
        self.reset()

    def reset(self) -> None:
        """Discard cached rows without changing managed state."""
        self.cache: dict[str, bytes | None] = {}

    def get(self, key: str) -> bytes | None:
        """Read a row, reusing a successful read within the current invocation."""
        if key not in self.cache:
            raw = self.io.call(lambda: self.state.get(key))
            self.cache[key] = bytes(raw) if raw is not None else None
        return self.cache[key]

    def put(self, key: str, value: bytes) -> None:
        """Persist a row before updating its cached value."""
        self.io.call(lambda: self.state.put(key, value))
        self.cache[key] = value

    def remove(self, key: str) -> None:
        """Remove a managed row before invalidating its cached value."""
        self.io.call(lambda: self.state.remove(key))
        self.cache[key] = None

    def keys(self) -> set[str]:
        """Materialize managed-state keys on the operator thread."""
        # Consume the backend iterator on its owner thread as well.
        return set(self.io.call(lambda: list(self.state.keys())))

    def clear(self) -> None:
        """Clear both managed rows and cached reads for the current key."""
        self.io.call(self.state.clear)
        self.reset()
