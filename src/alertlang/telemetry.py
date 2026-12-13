"""Optional bounded-label observations for a host's Prometheus registry."""

from collections.abc import Callable
from typing import Any


def prometheus(registry: Any) -> Callable[[str, float], None]:
    from prometheus_client import Counter, Histogram

    counts = Counter("alertlang_operations", "Runtime counts", ["operation"], registry=registry)
    timing = Histogram(
        "alertlang_seconds",
        "Latency and lag",
        ["operation"],
        registry=registry,
        buckets=(0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 300),
    )

    def observe(name: str, value: float) -> None:
        if name.endswith("_seconds"):
            timing.labels(name).observe(value)
        else:
            counts.labels(name).inc(value)

    return observe
