"""In-memory, bounded, TTL-based idempotency store for a single process."""

from __future__ import annotations

import hashlib
import json
import math
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Hashable
from dataclasses import dataclass
from typing import Any

DEFAULT_TTL_SECONDS = 86_400.0
DEFAULT_MAX_ENTRIES = 10_000
MAX_KEY_LENGTH = 255


class IdempotencyConflictError(Exception):
    """A live key was reused with a different payload fingerprint."""


def is_valid_key(key: str) -> bool:
    """Return True for 1-255 printable ASCII characters."""
    return 0 < len(key) <= MAX_KEY_LENGTH and all(" " <= char <= "~" for char in key)


def fingerprint_payload(payload: Any) -> str:
    """Hash a JSON-compatible value, ignoring object key order and whitespace."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("ascii")).hexdigest()


@dataclass(frozen=True)
class _Entry:
    fingerprint: str
    response: dict[str, Any]
    expires_at: float


class IdempotencyStore:
    """Remember the responses of completed operations, keyed by idempotency key.

    A single lock covers lookup, execution and storage, so a concurrent duplicate
    waits for the original and then receives its response. This suits only short,
    synchronous operations: all keyed operations are serialized.

    Entries live for ``ttl_seconds`` from completion. At capacity the oldest
    completed entry is evicted (FIFO; replays do not refresh an entry).
    """

    def __init__(
        self,
        ttl_seconds: float = DEFAULT_TTL_SECONDS,
        max_entries: int = DEFAULT_MAX_ENTRIES,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not math.isfinite(ttl_seconds) or ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be a finite number greater than 0")
        if max_entries < 1:
            raise ValueError("max_entries must be at least 1")
        self.ttl_seconds = ttl_seconds
        self.max_entries = max_entries
        self._clock = clock
        self._lock = threading.Lock()
        # Insertion order is also expiry order: the TTL is fixed and the clock
        # is monotonic and read under the lock.
        self._entries: OrderedDict[Hashable, _Entry] = OrderedDict()

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def execute(
        self,
        key: Hashable,
        fingerprint: str,
        operation: Callable[[], dict[str, Any]],
    ) -> tuple[dict[str, Any], bool]:
        """Run ``operation`` once per live key.

        Returns ``(response, replayed)``. Raises ``IdempotencyConflictError`` if
        the key is live with another fingerprint. If ``operation`` raises, nothing
        is stored and a retry runs it again.
        """
        with self._lock:
            self._purge_expired()
            entry = self._entries.get(key)
            if entry is not None:
                if entry.fingerprint != fingerprint:
                    raise IdempotencyConflictError
                return dict(entry.response), True

            response = operation()
            while len(self._entries) >= self.max_entries:
                self._entries.popitem(last=False)
            self._entries[key] = _Entry(
                fingerprint, dict(response), self._clock() + self.ttl_seconds
            )
            return response, False

    def _purge_expired(self) -> None:
        now = self._clock()
        while self._entries:
            oldest = next(iter(self._entries.values()))
            if oldest.expires_at > now:
                break
            self._entries.popitem(last=False)
