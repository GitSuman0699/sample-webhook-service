"""Rate limiting for the webhook endpoint, built on the ``limits`` library.

Each request is checked against two fixed-window buckets:

* ``(client IP, source)``: keeps one sender from using up another's quota.
* ``client IP``: a ceiling, because ``source`` is unauthenticated input and
  could otherwise be rotated to obtain unlimited fresh buckets.

The client IP is ``request.client``. Forwarded headers are never read here; the
ASGI server applies them for the proxies it has been configured to trust.
"""

from __future__ import annotations

import logging
import math
import os
import time
from collections.abc import Mapping
from dataclasses import dataclass
from ipaddress import IPv6Address, ip_address, ip_network

from fastapi import Request
from limits import RateLimitItemPerSecond
from limits.storage import MemoryStorage
from limits.strategies import FixedWindowRateLimiter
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
        self.storage = MemoryStorage()
        # Fixed window, because MemoryStorage frees its expired keys. It never removes
        # moving-window keys, which callers could create without bound via ``source``.
        self._limiter = FixedWindowRateLimiter(self.storage)
        self._sender_limit = RateLimitItemPerSecond(settings.requests, settings.window_seconds)
        self._ip_limit = RateLimitItemPerSecond(settings.ip_requests, settings.window_seconds)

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

        # No awaits below: testing and counting must not interleave between requests.
        buckets = (
            (self._sender_limit, ("sender", client, source)),
            (self._ip_limit, ("ip", client)),
        )
        full = [(item, ids) for item, ids in buckets if not self._limiter.test(item, *ids)]
        if not full:
            for item, ids in buckets:
                self._limiter.hit(item, *ids)
            return None

        # Rejected requests are not counted, so retrying does not extend the wait.
        reset = max(self._limiter.get_window_stats(item, *ids).reset_time for item, ids in full)
        retry_after = max(1, math.ceil(reset - time.time()))
        logger.warning("Rate limited webhook from client=%s source=%r", client, source)
        return retry_after
