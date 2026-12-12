"""Nearest-rank latency distributions in milliseconds."""

from math import ceil


def distribution(samples: list[float]) -> dict[str, float | int]:
    ordered = sorted(samples)
    n = len(ordered)
    if not n:
        return {"samples": 0}
    return {
        "samples": n,
        "p50": ordered[ceil(0.50 * n) - 1],
        "p95": ordered[ceil(0.95 * n) - 1],
        "p99": ordered[ceil(0.99 * n) - 1],
        "max": ordered[-1],
    }
