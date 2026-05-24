"""
cache.py — minimal in-process TTL cache.

The aggregates only change once per quarter, so caching responses for an hour
(configurable) keeps PostgreSQL round-trips negligible during a training run
(Section 6). In-memory is sufficient for a single API replica; a multi-replica
deployment would swap this for Redis behind the same interface.
"""
from __future__ import annotations

import os
import time
from threading import Lock
from typing import Any, Callable

_TTL = int(os.environ.get("API_CACHE_TTL_SECONDS", "3600"))
_store: dict[str, tuple[float, Any]] = {}
_lock = Lock()


def cached(key: str, producer: Callable[[], Any]) -> Any:
    now = time.time()
    with _lock:
        hit = _store.get(key)
        if hit and (now - hit[0]) < _TTL:
            return hit[1]
    value = producer()           # produced outside the lock
    with _lock:
        _store[key] = (now, value)
    return value


def clear() -> None:
    with _lock:
        _store.clear()
