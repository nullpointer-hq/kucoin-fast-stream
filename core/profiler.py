"""stdlib stand-in for the private project's `core.profiler` module.

The private profiler streams block timings into the monitoring stack. This
shim keeps the same call surface (`with track("name"):`) and accumulates
counts and totals in a module-level dict, so hot-path costs stay observable
with zero dependencies.
"""
from __future__ import annotations

import time
from collections import defaultdict

_stats: dict = defaultdict(lambda: [0, 0])  # name -> [calls, total_ns]


class track:
    """Time a block: `with track("ws_parse"): ...`

    Same surface as the private profiler. Never raises, never swallows
    exceptions.
    """

    __slots__ = ("name", "_start")

    def __init__(self, name: str):
        self.name = name

    def __enter__(self):
        self._start = time.perf_counter_ns()
        return self

    def __exit__(self, exc_type, exc, tb):
        slot = _stats[self.name]
        slot[0] += 1
        slot[1] += time.perf_counter_ns() - self._start
        return False


def report() -> dict:
    """Snapshot of accumulated timings: {name: {"calls": n, "total_ms": ms}}."""
    return {name: {"calls": calls, "total_ms": round(ns / 1e6, 3)}
            for name, (calls, ns) in sorted(_stats.items())}
