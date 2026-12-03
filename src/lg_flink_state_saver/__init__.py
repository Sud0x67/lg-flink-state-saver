"""LangGraph persistence in Flink managed keyed state."""

from .saver import FlinkStateSaver

__version__ = "0.1.0"
__all__ = ["FlinkStateSaver", "LangGraphProcessFunction"]


def __getattr__(name):
    if name == "LangGraphProcessFunction":
        from .operator import LangGraphProcessFunction

        return LangGraphProcessFunction
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
