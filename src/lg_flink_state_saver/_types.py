"""Structural interfaces for managed state and graph invocation."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from concurrent.futures import Future
from typing import Any, Generic, Literal, NamedTuple, Protocol, TypedDict, TypeVar

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import Checkpoint, CheckpointMetadata

T = TypeVar("T")

TableName = Literal["checkpoints", "blobs", "writes", "write_index", "heads"]


class CheckpointKey(NamedTuple):
    """The namespace and checkpoint ID identifying a stored checkpoint."""

    namespace: str
    checkpoint_id: str


class CheckpointRecord(TypedDict):
    """Stored checkpoint row, before referenced channel blobs are restored."""

    checkpoint: Checkpoint
    blob_channels: list[str]
    metadata: CheckpointMetadata
    parent: str | None


class PendingWrite(NamedTuple):
    """A decoded task write; persisted as a plain list for compatibility."""

    task_id: str
    channel: str
    value: Any
    task_path: str
    write_index: int


class StateRequest(NamedTuple, Generic[T]):
    """An owner-thread operation paired with its result future."""

    state_operation: Callable[[], T]
    response: Future[T]


class StateMap(Protocol):
    """The MapState operations used by the checkpoint store."""

    def get(self, key: str) -> bytes | bytearray | None:
        """Read a serialized row, or return None when absent."""
        ...

    def put(self, key: str, value: bytes) -> None:
        """Write a serialized row."""
        ...

    def keys(self) -> Iterable[str]:
        """Iterate the current key's row identifiers."""
        ...

    def remove(self, key: str) -> None:
        """Remove one row for the current Flink key, if present."""
        ...

    def clear(self) -> None:
        """Remove all rows for the current Flink key."""
        ...


class ThreadIdentity(Protocol):
    """The ValueState operations used to bind a LangGraph thread."""

    def value(self) -> str | None:
        """Read the current key's stored thread identity."""
        ...

    def update(self, value: str) -> None:
        """Store the current key's thread identity."""
        ...

    def clear(self) -> None:
        """Remove the current key's thread identity."""
        ...


class InvokableGraph(Protocol):
    """A synchronous LangGraph graph or LangChain agent."""

    def invoke(self, input: Any, config: RunnableConfig | None = None, **kwargs: Any) -> Any:
        """Execute a graph with the supplied input and configuration."""
        ...
