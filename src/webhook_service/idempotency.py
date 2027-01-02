"""Bounded, TTL-based in-memory store for ``Idempotency-Key`` replay."""

from __future__ import annotations

import hashlib
import json
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from threading import Lock
from typing import Any

DEFAULT_TTL_SECONDS = 24 * 60 * 60
DEFAULT_MAX_ENTRIES = 10_000
MAX_KEY_LENGTH = 255


class IdempotencyConflict(Exception):
    """A live key was reused with a different request payload."""


@dataclass(frozen=True)
class _Entry:
    fingerprint: str
    response: dict[str, Any]
    expires_at: float


def is_valid_key(key: str) -> bool:
    return 0 < len(key) <= MAX_KEY_LENGTH and key.isascii() and key.isprintable()


def fingerprint(data: dict[str, Any]) -> str:
    """Hash a request payload independently of JSON object key order."""
    canonical = json.dumps(data, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("ascii")).hexdigest()


class IdempotencyStore:
    """Process-local store; entries are lost on restart and not shared by workers.

    The TTL is fixed from first acceptance (replays do not extend it), so
    insertion order is also expiry order. When full, the oldest entry is evicted.
    """

    def __init__(
        self,
        ttl_seconds: float = DEFAULT_TTL_SECONDS,
        max_entries: int = DEFAULT_MAX_ENTRIES,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not ttl_seconds > 0:
            raise ValueError("ttl_seconds must be positive")
        if max_entries < 1:
            raise ValueError("max_entries must be at least 1")
        self._ttl_seconds = ttl_seconds
        self._max_entries = max_entries
        self._clock = clock
        self._entries: OrderedDict[str, _Entry] = OrderedDict()
        self._lock = Lock()

    def __len__(self) -> int:
        return len(self._entries)

    def execute(
        self,
        key: str,
        request_fingerprint: str,
        operation: Callable[[], dict[str, Any]],
    ) -> tuple[dict[str, Any], bool]:
        """Run ``operation`` at most once per live key.

        Returns ``(response, replayed)``. The lock is held while ``operation``
        runs so concurrent duplicates cannot both execute it; ``operation`` must
        therefore be fast and non-blocking. If it raises, nothing is stored.
        """
        with self._lock:
            now = self._clock()
            self._purge_expired(now)
            entry = self._entries.get(key)
            if entry is not None:
                if entry.fingerprint != request_fingerprint:
                    raise IdempotencyConflict
                return dict(entry.response), True

            response = operation()
            if len(self._entries) >= self._max_entries:
                self._entries.popitem(last=False)
            self._entries[key] = _Entry(
                request_fingerprint, dict(response), now + self._ttl_seconds
            )
            return response, False

    def _purge_expired(self, now: float) -> None:
        while self._entries:
            oldest = next(iter(self._entries.values()))
            if oldest.expires_at > now:
                return
            self._entries.popitem(last=False)
