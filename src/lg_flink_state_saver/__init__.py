"""LangGraph persistence in Flink managed keyed state."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .saver import FlinkStateSaver as FlinkStateSaver

if TYPE_CHECKING:
    from .operator import LangGraphProcessFunction as LangGraphProcessFunction

__version__ = "0.1.0"
__all__ = ["FlinkStateSaver", "LangGraphProcessFunction"]


def __getattr__(name: str) -> type[LangGraphProcessFunction]:
    """Load the optional PyFlink operator only when it is requested."""
    if name == "LangGraphProcessFunction":
        from .operator import LangGraphProcessFunction

        return LangGraphProcessFunction
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
