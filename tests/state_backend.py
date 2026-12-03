"""Checkpointable keyed state doubles that reject every off-thread access."""

from copy import deepcopy
from threading import get_ident

from lg_flink_state_saver.saver import TABLES, FlinkStateSaver


class MemoryState:
    def __init__(self, snapshot=None):
        self.data = deepcopy(snapshot) if snapshot is not None else {"maps": {}, "values": {}}
        self.owner = get_ident()
        self.current_key = "a"
        self.reads = []
        self.writes = []
        self.scans = []
        self.maps = {name: MemoryMap(self, name) for name in TABLES}
        self.identity = MemoryValue(self, "identity")

    def check(self):
        assert get_ident() == self.owner, "off-thread state access"

    def snapshot(self):
        self.check()
        return deepcopy(self.data)

    def clear_counts(self):
        self.reads.clear()
        self.writes.clear()
        self.scans.clear()


class MemoryMap:
    def __init__(self, backend, name):
        self.backend, self.name = backend, name

    @property
    def data(self):
        self.backend.check()
        return (
            self.backend.data["maps"]
            .setdefault(self.backend.current_key, {})
            .setdefault(self.name, {})
        )

    def get(self, key):
        self.backend.reads.append((self.name, key))
        return self.data.get(key)

    def put(self, key, value):
        self.backend.writes.append((self.name, key, len(value)))
        self.data[key] = value

    def keys(self):
        self.backend.scans.append(self.name)
        for key in list(self.data):
            self.backend.check()
            yield key

    def remove(self, key):
        self.data.pop(key, None)

    def clear(self):
        self.data.clear()


class MemoryValue:
    def __init__(self, backend, name):
        self.backend, self.name = backend, name

    @property
    def values(self):
        self.backend.check()
        return self.backend.data["values"].setdefault(self.backend.current_key, {})

    def value(self):
        return self.values.get(self.name)

    def update(self, value):
        self.values[self.name] = value

    def clear(self):
        self.values.pop(self.name, None)


def make_saver(thread="a", snapshot=None, *, serde=None):
    storage = MemoryState(snapshot)
    storage.current_key = thread
    saver = FlinkStateSaver(storage.maps, storage.identity, serde=serde)
    saver.bind(thread)
    return saver, storage


class ManagedGraph:
    def __init__(self, graph, saver, storage=None):
        self.graph, self.saver, self.storage = graph, saver, storage

    def invoke(self, *args, **kwargs):
        return self.saver.run(lambda: self.graph.invoke(*args, **kwargs))

    def __getattr__(self, name):
        return getattr(self.graph, name)
