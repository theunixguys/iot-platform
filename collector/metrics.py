"""Single-process counter checkpointing. Call from the asyncio event loop."""
import storage

_base = {}
_checkpointed = {}

def initialize(counters):
    global _base, _checkpointed
    _base = storage.load_counters()
    _checkpointed = {name: 0 for name in counters}

def lifetime(counters):
    return {**_base, **{name: _base.get(name, 0) + value
                        for name, value in counters.items()}}

def checkpoint(counters):
    snapshot = dict(counters)
    deltas = {name: value - _checkpointed.get(name, 0)
              for name, value in snapshot.items()}
    if any(value < 0 for value in deltas.values()):
        raise ValueError("Process counters must not decrease")
    if any(deltas.values()):
        storage.add_counter_deltas(deltas)
    _checkpointed.update(snapshot)
