"""Structural interfaces for managed state and graph invocation."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Protocol

from langchain_core.runnables import RunnableConfig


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
