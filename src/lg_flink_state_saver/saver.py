"""Flink managed-state saver with versioned records, cached reads and direct state writes."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping, Sequence
from threading import RLock
from typing import TYPE_CHECKING, Any, Self, TypeVar
from uuid import uuid4

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    get_checkpoint_metadata,
    writes_sort_key,
)
from langgraph.checkpoint.serde.base import SerializerProtocol
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

from ._retention import retained_checkpoints
from ._types import (
    CheckpointKey,
    CheckpointRecord,
    InvokableGraph,
    PendingWrite,
    StateMap,
    TableName,
    ThreadIdentity,
)
from .state_io import StateIO, StateTable

if TYPE_CHECKING:
    from pyflink.datastream.functions import RuntimeContext

T = TypeVar("T")

TABLES: tuple[TableName, ...] = ("checkpoints", "blobs", "writes", "write_index", "heads")


def _key(*parts: str | int | float) -> str:
    return json.dumps(parts, ensure_ascii=False, separators=(",", ":"))


class FlinkStateSaver(BaseCheckpointSaver[str]):
    """One LangGraph thread ID per Flink key; namespaces and channel versions are separate rows.

    Call bind() before each input and run() around graph execution. State reads
    and mutations are serviced on the operator thread; mutations reach the
    PyFlink state API before returning. run() discards read caches when graph
    execution ends. invoke() prunes history after successful execution; list()
    and prune() scan records for the currently bound key.
    """

    def __init__(
        self,
        states: Mapping[str, StateMap],
        identity_state: ThreadIdentity,
        *,
        serde: SerializerProtocol | None = None,
    ) -> None:
        super().__init__(
            serde=serde if serde is not None else JsonPlusSerializer(allowed_msgpack_modules=[])
        )
        self.io = StateIO()
        self.tables: dict[TableName, StateTable] = {
            name: StateTable(states[name], self.io) for name in TABLES
        }
        self.identity_state = identity_state
        self._lock = RLock()
        self._thread_id: str | None = None
        self._allow_callback_handoff = False

    @classmethod
    def from_runtime_context(
        cls,
        runtime_context: RuntimeContext,
        *,
        state_prefix: str = "lg-flink-v1",
        serde: SerializerProtocol | None = None,
    ) -> Self:
        """Create managed state in a keyed operator's open() method.

        Keep state_prefix and the operator UID stable across restore. Do not add
        per-entry TTL: checkpoints may reference older, unchanged channel blobs.
        Native callback threads may change between bundles; ownership handoff
        is permitted only when no graph invocation is active.
        """
        from pyflink.common import Types
        from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor

        if not isinstance(state_prefix, str) or not state_prefix.strip():
            raise ValueError("state_prefix must be a non-empty string")
        states: dict[str, StateMap] = {
            name: runtime_context.get_map_state(
                MapStateDescriptor(
                    f"{state_prefix}-{name}",
                    Types.STRING(),
                    Types.PRIMITIVE_ARRAY(Types.BYTE()),
                )
            )
            for name in TABLES
        }
        identity = runtime_context.get_state(
            ValueStateDescriptor(f"{state_prefix}-thread", Types.STRING())
        )
        saver = cls(states, identity, serde=serde)
        # PyFlink can dispatch successive bundles (and close) on different
        # harness threads. Hand off only at quiescent operator API boundaries.
        saver._allow_callback_handoff = True
        return saver

    def invoke(
        self,
        graph: InvokableGraph,
        value: Any,
        *,
        thread_id: str,
        config: RunnableConfig | None = None,
        **kwargs: Any,
    ) -> Any:
        """Bind the current key and synchronously invoke a graph or agent.

        Call on the operator thread after key_by(). thread_id must map one-to-one
        to the Flink key. After successful execution, prune to latest recoverable
        state. Execution failures retain their checkpoints and pending writes.
        """
        if not isinstance(thread_id, str) or not thread_id:
            raise ValueError("thread_id must be a non-empty string")
        merged: RunnableConfig = {**(config or {})}
        configurable = dict(merged.get("configurable", {}))
        if configurable.get("thread_id", thread_id) != thread_id:
            raise ValueError("config thread_id does not match the current Flink key")
        if configurable.get("checkpoint_ns"):
            raise ValueError("Top-level invoke requires an empty checkpoint_ns")
        if kwargs.get("durability", "sync") != "sync":
            raise ValueError("Flink invocation requires durability='sync'")
        configurable["thread_id"] = thread_id
        merged["configurable"] = configurable
        self.bind(thread_id)
        requested = configurable.get("checkpoint_id")
        if requested is not None and requested != self._read("heads", ""):
            raise ValueError("latest retention can invoke only the latest checkpoint_id")
        kwargs["durability"] = "sync"
        result = self.run(lambda: graph.invoke(value, merged, **kwargs))
        self.prune([thread_id], strategy="keep_latest")
        return result

    def _enter_callback(self) -> None:
        """Follow native callback handoffs while keeping custom backends strict."""
        if self._allow_callback_handoff:
            self.io.adopt_current_thread()
        self.io.assert_owner()

    def bind(self, thread_id: str) -> None:
        """Bind the graph thread ID to the current Flink key and discard cached reads."""
        self._enter_callback()
        self._thread_id = None
        for table in self.tables.values():
            table.reset()
        if not isinstance(thread_id, str) or not thread_id:
            raise ValueError("thread_id must be a non-empty string")
        stored = self.identity_state.value()
        if stored is not None and stored != thread_id:
            raise ValueError("Flink key and LangGraph thread_id do not match")
        if stored is None:
            for table in self.tables.values():
                table.clear()
            self.identity_state.update(thread_id)
        self._thread_id = thread_id

    def run(self, graph_callback: Callable[[], T]) -> T:
        """Service managed-state access while executing a synchronous callback."""
        self.io.assert_owner()
        try:
            return self.io.run_graph_callback(graph_callback)
        finally:
            for table in self.tables.values():
                table.reset()

    def clear_key(self) -> None:
        """Expire a whole key on its operator thread, retaining no dangling blobs."""
        self._enter_callback()
        for table in self.tables.values():
            table.clear()
        self.identity_state.clear()
        self._thread_id = None

    def close(self) -> None:
        """Shut down the graph executor on the operator thread."""
        self._enter_callback()
        self.io.close()

    def _decode(self, raw: bytes) -> Any:
        """Deserialize a payload, which may contain arbitrary channel values."""
        kind, separator, payload = raw.partition(b"\0")
        if not separator:
            raise ValueError("Invalid serialized state entry")
        return self.serde.loads_typed((kind.decode("utf-8"), payload))

    def _read(self, table: TableName, key: str) -> Any:
        """Read a decoded row; its schema depends on the selected table."""
        raw = self.tables[table].get(key)
        return self._decode(raw) if raw is not None else None

    def _write(self, table: TableName, key: str, value: Any) -> None:
        """Serialize and persist a row on the operator thread."""
        kind, payload = self.serde.dumps_typed(value)
        # MapState accepts bytes directly; there is no JSON document constraint.
        self.tables[table].put(key, kind.encode("utf-8") + b"\0" + payload)

    def _read_pending_write(self, key: str) -> PendingWrite:
        """Give a stored write's positional fields names for in-memory use."""
        row = self._read("writes", key)
        if row is None:
            raise RuntimeError("Checkpoint references a missing pending write")
        return PendingWrite(*row)

    def get_next_version(self, current: str | None, channel: None) -> str:
        """Generate a monotonic channel version that is unique across forks."""
        # Two forks from the same checkpoint must never share the same blob key.
        counter = int(current.split(".", 1)[0]) if current is not None else 0
        return f"{counter + 1:032}.{uuid4().hex}"

    def _parse_checkpoint_config(self, config: RunnableConfig) -> tuple[str, str, str | None]:
        cfg = config["configurable"]
        thread = str(cfg["thread_id"])
        if thread != self._thread_id:
            raise ValueError("Bind the current Flink key before accessing its checkpointer")
        return thread, cfg.get("checkpoint_ns", ""), cfg.get("checkpoint_id")

    @staticmethod
    def _make_checkpoint_config(thread: str, ns: str, checkpoint_id: str) -> RunnableConfig:
        return {
            "configurable": {
                "thread_id": thread,
                "checkpoint_ns": ns,
                "checkpoint_id": checkpoint_id,
            }
        }

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        """Retrieve a checkpoint and its pending writes for the bound key."""
        with self._lock:
            thread, ns, checkpoint_id = self._parse_checkpoint_config(config)
            checkpoint_id = checkpoint_id or self._read("heads", ns)
            if checkpoint_id is None:
                return None
            row: CheckpointRecord | None = self._read("checkpoints", _key(ns, checkpoint_id))
            if row is None:
                if checkpoint_id == self._read("heads", ns):
                    raise RuntimeError("Checkpoint head references a missing checkpoint")
                return None
            checkpoint = row["checkpoint"]
            for channel in row["blob_channels"]:
                version = checkpoint["channel_versions"][channel]
                raw = self.tables["blobs"].get(_key(ns, channel, version))
                if raw is None:
                    raise RuntimeError("Checkpoint references a missing channel blob")
                checkpoint["channel_values"][channel] = self._decode(raw)
            index: list[str] = self._read("write_index", _key(ns, checkpoint_id)) or []
            writes = [self._read_pending_write(entry) for entry in index]
            writes.sort(key=lambda w: writes_sort_key(w.task_path, w.task_id, w.write_index))
            return CheckpointTuple(
                config=self._make_checkpoint_config(thread, ns, checkpoint_id),
                checkpoint=checkpoint,
                metadata=row["metadata"],
                parent_config=self._make_checkpoint_config(thread, ns, row["parent"])
                if row["parent"]
                else None,
                pending_writes=[(w.task_id, w.channel, w.value) for w in writes],
            )

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        """Persist checkpoint metadata and changed channel values."""
        with self._lock:
            thread, ns, parent = self._parse_checkpoint_config(config)
            checkpoint_id = checkpoint["id"]
            copy = checkpoint.copy()
            copy["channel_values"] = {}
            blob_channels: list[str] = []
            for channel, value in checkpoint["channel_values"].items():
                if value is None or isinstance(value, (str, int, float, bool)):
                    copy["channel_values"][channel] = value
                else:
                    blob_channels.append(channel)
                    if channel in new_versions:
                        version = checkpoint["channel_versions"][channel]
                        self._write("blobs", _key(ns, channel, version), value)
            row: CheckpointRecord = {
                "checkpoint": copy,
                "blob_channels": blob_channels,
                "metadata": get_checkpoint_metadata(config, metadata),
                "parent": parent,
            }
            record_key = _key(ns, checkpoint_id)
            head: str | None = self._read("heads", ns)
            # A restored worker's clock can trail the previous worker's clock.
            # Direct children advance the head even if their UUID sorts earlier.
            advance_head = head is None or parent == head
            if head is not None and parent != head and checkpoint_id > head:
                # A replay of an older, retained ancestor must not undo that advance.
                advance_head = self.tables["checkpoints"].get(record_key) is None
            self._write("checkpoints", record_key, row)
            if advance_head:
                self._write("heads", ns, checkpoint_id)
            return self._make_checkpoint_config(thread, ns, checkpoint_id)

    def put_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        """Persist task writes, preserving LangGraph's retry semantics."""
        with self._lock:
            _, ns, checkpoint_id = self._parse_checkpoint_config(config)
            if checkpoint_id is None:
                raise ValueError("Pending writes require checkpoint_id")
            index_key = _key(ns, checkpoint_id)
            index: list[str] = self._read("write_index", index_key) or []
            changed = False
            for position, (channel, value) in enumerate(writes):
                idx = WRITES_IDX_MAP.get(channel, position)
                key = _key(ns, checkpoint_id, task_id, idx)
                if idx >= 0 and key in index:
                    continue
                self._write("writes", key, [task_id, channel, value, task_path, idx])
                if key not in index:
                    index.append(key)
                    changed = True
            if changed:
                self._write("write_index", index_key, index)

    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        """Yield matching checkpoints for the bound key, newest first."""
        if limit is not None and limit <= 0:
            return
        thread = self._thread_id
        if thread is None:
            raise ValueError("Bind the current Flink key before listing checkpoints")
        if config is not None:
            self._parse_checkpoint_config(config)
        cfg = config["configurable"] if config else {}
        before_id = before["configurable"]["checkpoint_id"] if before else None
        with self._lock:
            checkpoint_keys = self.tables["checkpoints"].keys()
            identities = sorted(
                (json.loads(k) for k in checkpoint_keys),
                key=lambda parts: parts[1],
                reverse=True,
            )
        count = 0
        for ns, checkpoint_id in identities:
            if "checkpoint_ns" in cfg and ns != cfg["checkpoint_ns"]:
                continue
            if cfg.get("checkpoint_id") and checkpoint_id != cfg["checkpoint_id"]:
                continue
            if before_id and checkpoint_id >= before_id:
                continue
            item = self.get_tuple(self._make_checkpoint_config(thread, ns, checkpoint_id))
            if item is None:
                raise RuntimeError("Checkpoint disappeared while listing history")
            if filter and not all(item.metadata.get(k) == v for k, v in filter.items()):
                continue
            yield item
            count += 1
            if limit is not None and count >= limit:
                break

    def prune(self, thread_ids: Sequence[str], *, strategy: str = "keep_latest") -> None:
        """Prune the bound key on an idle operator thread.

        keep_latest retains recovery dependencies, including live subgraphs and
        delta ancestors. delete clears all checkpoint tables. Call outside run();
        invoke() automatically prunes only after successful graph execution.
        """
        self._enter_callback()
        self.io.assert_idle()
        if strategy not in ("keep_latest", "delete"):
            raise ValueError("strategy must be 'keep_latest' or 'delete'")
        if not thread_ids:
            return
        with self._lock:
            if (
                self._thread_id is None
                or any(t != self._thread_id for t in thread_ids)
                or not self._matches_current_key(self._thread_id)
            ):
                raise ValueError("Can only prune the currently bound Flink key")
            if strategy == "delete":
                self.delete_thread(self._thread_id)
                return
            try:
                self._prune_obsolete_state()
            finally:
                for table in self.tables.values():
                    table.reset()

    def _prune_obsolete_state(self) -> None:
        """Plan and validate reachable rows before deleting any state."""
        existing = {name: table.keys() for name, table in self.tables.items()}
        rows: dict[CheckpointKey, CheckpointRecord] = {}
        for key in existing["checkpoints"]:
            row = self._read("checkpoints", key)
            if row is None:
                raise RuntimeError("Checkpoint disappeared while planning retention")
            rows[CheckpointKey(*json.loads(key))] = row
        heads: dict[str, str] = {}
        for namespace in existing["heads"]:
            head = self._read("heads", namespace)
            if head is None:
                raise RuntimeError("Checkpoint head disappeared while planning retention")
            heads[namespace] = head
        kept = retained_checkpoints(rows, heads)
        record_keys = {_key(*key) for key in kept}
        blob_keys: set[str] = set()
        write_keys: set[str] = set()
        for checkpoint_key in kept:
            row = rows[checkpoint_key]
            for channel in row["blob_channels"]:
                version = row["checkpoint"]["channel_versions"][channel]
                blob_keys.add(_key(checkpoint_key.namespace, channel, version))
            index: list[str] = self._read("write_index", _key(*checkpoint_key)) or []
            write_keys.update(index)

        # Broken live references must fail before any state is mutated.
        if not blob_keys.issubset(existing["blobs"]):
            raise RuntimeError("Retained checkpoint references a missing channel blob")
        if not write_keys.issubset(existing["writes"]):
            raise RuntimeError("Retained checkpoint references a missing pending write")
        for checkpoint_key in kept:
            row = rows[checkpoint_key]
            parent = row["parent"]
            if parent is not None and CheckpointKey(checkpoint_key.namespace, parent) not in kept:
                self._write("checkpoints", _key(*checkpoint_key), {**row, "parent": None})
        live = {
            "checkpoints": record_keys,
            "blobs": blob_keys,
            "writes": write_keys,
            "write_index": record_keys,
            "heads": {key.namespace for key in kept},
        }
        # Remove obsolete heads before their rows, and rows before their blobs.
        # A backend error can then be retried without dangling live references.
        sweep_order: tuple[TableName, ...] = (
            "heads",
            "checkpoints",
            "write_index",
            "writes",
            "blobs",
        )
        for name in sweep_order:
            for key in existing[name] - live[name]:
                self.tables[name].remove(key)

    def _matches_current_key(self, thread_id: str) -> bool:
        """Check both the saver binding and the active backend key before deletion."""
        return (
            thread_id == self._thread_id
            and self.io.run_on_operator_thread(self.identity_state.value) == thread_id
        )

    def delete_thread(self, thread_id: str) -> None:
        """Delete all checkpoint history for the currently bound thread."""
        with self._lock:
            if not self._matches_current_key(thread_id):
                raise ValueError("Can only delete the currently bound Flink key")
            for table in self.tables.values():
                table.clear()
