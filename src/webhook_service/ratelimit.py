"""Sliding-window rate limiting for the webhook endpoint.

Each request is checked against two buckets:

* ``(client IP, source)``: keeps one sender from using up another's quota.
* ``client IP``: a ceiling, because ``source`` is unauthenticated input and
  could otherwise be rotated to obtain unlimited fresh buckets.

A bucket is a log of admission times, so no span of ``window_seconds`` ever holds
more than the configured number of admitted requests. Memory grows with the number
of requests admitted in the current window; rejected requests store nothing.

The client IP is ``request.client``. Forwarded headers are never read here; the
ASGI server applies them for the proxies it has been configured to trust.
"""

from __future__ import annotations

import logging
import math
import os
import threading
from collections import OrderedDict, deque
from collections.abc import Mapping
from dataclasses import dataclass
from ipaddress import IPv6Address, ip_address, ip_network
from time import monotonic

from fastapi import Request
from starlette.requests import ClientDisconnect

logger = logging.getLogger(__name__)

ENV_PREFIX = "WEBHOOK_RATE_LIMIT_"
MAX_SOURCE_KEY_LENGTH = 128


@dataclass(frozen=True)
class RateLimitSettings:
    enabled: bool = True
    requests: int = 600
    ip_requests: int = 1200
    window_seconds: int = 60

    def __post_init__(self) -> None:
        for name in ("requests", "ip_requests", "window_seconds"):
            if getattr(self, name) < 1:
                raise ValueError(f"{ENV_PREFIX}{name.upper()} must be at least 1")
        if self.ip_requests < self.requests:
            raise ValueError(f"{ENV_PREFIX}IP_REQUESTS must be >= {ENV_PREFIX}REQUESTS")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> RateLimitSettings:
        """Read ``WEBHOOK_RATE_LIMIT_*`` variables; invalid values raise ValueError."""
        env = os.environ if env is None else env
        values: dict[str, bool | int] = {}

        enabled = env.get(f"{ENV_PREFIX}ENABLED")
        if enabled is not None:
            normalized = enabled.strip().lower()
            if normalized not in ("true", "false", "1", "0"):
                raise ValueError(f"{ENV_PREFIX}ENABLED must be true, false, 1 or 0")
            values["enabled"] = normalized in ("true", "1")

        for name in ("requests", "ip_requests", "window_seconds"):
            key = f"{ENV_PREFIX}{name.upper()}"
            if key in env:
                try:
                    values[name] = int(env[key])
                except ValueError:
                    raise ValueError(f"{key} must be an integer, got {env[key]!r}") from None

        return cls(**values)


def client_key(host: str) -> str:
    """Normalize a client address; IPv6 clients are grouped by /64."""
    try:
        address = ip_address(host)
    except ValueError:
        return host
    if isinstance(address, IPv6Address):
        if address.ipv4_mapped:
            return str(address.ipv4_mapped)
        return str(ip_network((int(address), 64), strict=False))
    return str(address)


class WebhookRateLimiter:
    """In-memory limiter; counts are per process and reset on restart."""

    def __init__(self, settings: RateLimitSettings) -> None:
        self._settings = settings
        # Ordered by each key's latest admission, so idle keys collect at the front.
        self._logs: OrderedDict[tuple[str, ...], deque[float]] = OrderedDict()
        self._lock = threading.Lock()

    async def check(self, request: Request) -> int | None:
        """Count the request, or return the Retry-After seconds if it is over a limit."""
        try:
            body = await request.json()  # cached, so FastAPI does not re-read it
        except (ValueError, RecursionError, ClientDisconnect):
            # FastAPI reads the body again and produces the error response.
            body = None
        source = body.get("source") if isinstance(body, dict) else None
        # Requests without a usable source share one bucket per client.
        source = source[:MAX_SOURCE_KEY_LENGTH] if isinstance(source, str) else ""
        client = client_key(request.client.host) if request.client else "unknown"

        retry_after = self._acquire(client, source)
        if retry_after is not None:
            logger.warning("Rate limited webhook from client=%s source=%r", client, source)
        return retry_after

    def _acquire(self, client: str, source: str) -> int | None:
        """Atomically record one request in both buckets, or in neither."""
        window = self._settings.window_seconds
        buckets = (
            (("sender", client, source), self._settings.requests),
            (("ip", client), self._settings.ip_requests),
        )
        with self._lock:
            # Read inside the lock so every log stays in time order.
            now = monotonic()
            cutoff = now - window
            self._evict_idle(cutoff)

            # A full log frees a slot when its oldest entry leaves the window.
            waits = [
                window - (now - log[0])
                for key, limit in buckets
                if len(log := self._live_log(key, cutoff)) >= limit
            ]
            if waits:
                # Rejected requests are not recorded, so retrying does not extend the wait.
                return max(1, math.ceil(max(waits)))

            for key, _ in buckets:
                self._logs.setdefault(key, deque()).append(now)
                self._logs.move_to_end(key)
            return None

    def _live_log(self, key: tuple[str, ...], cutoff: float) -> deque[float]:
        """Return the key's admissions after ``cutoff``, without creating the key."""
        log = self._logs.get(key, deque())
        while log and log[0] <= cutoff:
            log.popleft()
        return log

    def _evict_idle(self, cutoff: float) -> None:
        """Drop keys with no admission after ``cutoff``."""
        while self._logs and next(iter(self._logs.values()))[-1] <= cutoff:
            self._logs.popitem(last=False)
