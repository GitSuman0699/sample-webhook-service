"""Tests for webhook rate limiting."""

from __future__ import annotations

import asyncio
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from fastapi.testclient import TestClient
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from webhook_service.app import create_app
from webhook_service.ratelimit import RateLimitSettings, WebhookRateLimiter, client_key

URL = "/webhooks/events"


class Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    fake = Clock()
    monkeypatch.setattr("webhook_service.ratelimit.monotonic", fake)
    return fake


def settings(requests: int = 2, ip_requests: int = 100) -> RateLimitSettings:
    return RateLimitSettings(requests=requests, ip_requests=ip_requests, window_seconds=60)


def make_client(app=None, ip: str = "203.0.113.1") -> TestClient:
    return TestClient(app or create_app(settings()), client=(ip, 5000))


def send(client: TestClient, source: str = "github", **headers: str):
    return client.post(URL, json={"source": source, "event_type": "push"}, headers=headers)


def test_over_limit_returns_429_without_side_effects(clock: Clock) -> None:
    app = create_app(settings())
    client = make_client(app)
    assert [send(client).status_code for _ in range(2)] == [202, 202]

    resp = send(client)

    assert resp.status_code == 429
    assert resp.json() == {"detail": "Rate limit exceeded"}
    assert resp.headers["Retry-After"] == "60"
    assert len(app.state.events) == 2


def test_retry_after_is_sufficient_and_rejections_do_not_extend_it(clock: Clock) -> None:
    client = make_client()
    send(client)
    send(client)
    clock.now += 20.5
    retry_after = int(send(client).headers["Retry-After"])
    assert retry_after == 40

    clock.now += retry_after - 1
    assert send(client).status_code == 429
    clock.now += 1
    assert send(client).status_code == 202


def test_sources_and_client_ips_have_separate_buckets() -> None:
    app = create_app(settings(requests=1))
    first = make_client(app, "203.0.113.1")
    second = make_client(app, "203.0.113.2")

    assert send(first, "github").status_code == 202
    assert send(first, "github").status_code == 429
    assert send(first, "stripe").status_code == 202
    assert send(second, "github").status_code == 202


def test_rotating_source_cannot_exceed_ip_ceiling() -> None:
    client = make_client(create_app(settings(requests=1, ip_requests=3)))
    statuses = [send(client, f"source-{i}").status_code for i in range(4)]
    assert statuses == [202, 202, 202, 429]


def test_idle_keys_are_removed(clock: Clock) -> None:
    limiter = WebhookRateLimiter(settings())
    for i in range(20):
        limiter._acquire("client", f"rotated-{i}")
    clock.now += 30
    limiter._acquire("client", "rotated-0")  # still active, so it must survive

    clock.now += 30
    limiter._acquire("client", "later")

    assert set(limiter._logs) == {
        ("sender", "client", "rotated-0"),
        ("sender", "client", "later"),
        ("ip", "client"),
    }


def test_rejected_requests_create_no_keys() -> None:
    limiter = WebhookRateLimiter(settings(requests=1, ip_requests=1))
    limiter._acquire("client", "first")
    for i in range(20):
        assert limiter._acquire("client", f"rotated-{i}") is not None
    assert len(limiter._logs) == 2


@pytest.mark.parametrize("rotate_source", [False, True])
def test_boundary_burst_cannot_exceed_allowance(clock: Clock, rotate_source: bool) -> None:
    """A fixed window opened at t=0 admits 4 at t=59 and 5 more at t=61."""
    limits = settings(requests=5, ip_requests=5 if rotate_source else 100)
    client = make_client(create_app(limits))
    start = clock.now

    def burst(at: float, count: int) -> int:
        clock.now = start + at
        sources = [f"s-{at}-{i}" if rotate_source else "github" for i in range(count)]
        return [send(client, source).status_code for source in sources].count(202)

    assert burst(0, 1) == 1
    assert burst(59, 4) == 4
    assert burst(61, 5) == 1  # only the t=0 request has left the window


def test_capacity_returns_one_request_at_a_time(clock: Clock) -> None:
    client = make_client()
    start = clock.now
    assert send(client).status_code == 202
    clock.now = start + 10
    assert send(client).status_code == 202

    clock.now = start + 59.9
    assert send(client).status_code == 429
    clock.now = start + 60
    assert [send(client).status_code for _ in range(2)] == [202, 429]
    clock.now = start + 70
    assert [send(client).status_code for _ in range(2)] == [202, 429]


def test_matches_rolling_window_model_for_random_traffic(clock: Clock) -> None:
    limiter = WebhookRateLimiter(RateLimitSettings(requests=3, ip_requests=5, window_seconds=10))
    rng = random.Random(1234)
    admitted: list[tuple[float, str]] = []

    for _ in range(2000):
        clock.now += rng.choice([0, 0.25, 0.5, 1, 3, 11])
        source = rng.choice("abc")
        recent = [s for t, s in admitted if t > clock.now - 10]
        expected = recent.count(source) < 3 and len(recent) < 5

        assert (limiter._acquire("client", source) is None) is expected
        if expected:
            admitted.append((clock.now, source))


def test_concurrent_threads_cannot_over_admit(monkeypatch: pytest.MonkeyPatch) -> None:
    limiter = WebhookRateLimiter(settings(requests=10))
    live_log = limiter._live_log

    def slow_live_log(*args):
        log = live_log(*args)
        count = list(log)
        time.sleep(0.001)  # widen the gap between checking and recording
        assert len(count) <= 10
        return log

    monkeypatch.setattr(limiter, "_live_log", slow_live_log)
    start = threading.Barrier(25)

    def attempt(_: int) -> bool:
        start.wait()
        return limiter._acquire("client", "github") is None

    with ThreadPoolExecutor(max_workers=25) as pool:
        results = list(pool.map(attempt, range(25)))

    assert results.count(True) == 10


def test_concurrent_http_requests_cannot_over_admit() -> None:
    app = create_app(settings(requests=10))

    async def fire() -> list[int]:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            event = {"source": "github", "event_type": "push"}
            responses = await asyncio.gather(*(client.post(URL, json=event) for _ in range(25)))
        return [r.status_code for r in responses]

    statuses = asyncio.run(fire())

    assert (statuses.count(202), statuses.count(429)) == (10, 15)
    assert len(app.state.events) == 10


def test_client_disconnect_mid_body_is_a_counted_400() -> None:
    app = create_app(settings(requests=1))

    def disconnect_mid_body() -> int:
        messages = iter(
            [
                {"type": "http.request", "body": b'{"sour', "more_body": True},
                {"type": "http.disconnect"},
            ]
        )
        statuses: list[int] = []

        async def receive() -> dict:
            return next(messages)

        async def respond(message: dict) -> None:
            if message["type"] == "http.response.start":
                statuses.append(message["status"])

        scope = {
            "type": "http",
            "method": "POST",
            "path": URL,
            "query_string": b"",
            "headers": [(b"content-type", b"application/json")],
            "client": ("203.0.113.1", 5000),
        }
        asyncio.run(app(scope, receive, respond))
        return statuses[0]

    assert disconnect_mid_body() == 400
    assert disconnect_mid_body() == 429


def test_rejected_sender_does_not_consume_ip_ceiling() -> None:
    client = make_client(create_app(settings(requests=1, ip_requests=2)))
    assert send(client, "noisy").status_code == 202
    for _ in range(5):
        assert send(client, "noisy").status_code == 429
    assert send(client, "quiet").status_code == 202


@pytest.mark.parametrize(
    "body",
    [b"not json", b"[1]", b'{"source": 5}', b"\xff"],
)
def test_invalid_requests_are_counted(body: bytes) -> None:
    client = make_client()
    headers = {"Content-Type": "application/json"}
    first = [client.post(URL, content=body, headers=headers).status_code for _ in range(2)]
    assert all(status in (400, 422) for status in first)
    assert client.post(URL, content=body, headers=headers).status_code == 429


def test_health_is_not_limited() -> None:
    client = make_client(create_app(settings(requests=1, ip_requests=1)))
    assert [client.get("/health").status_code for _ in range(3)] == [200, 200, 200]


def test_forwarded_header_is_ignored_without_trusted_proxy() -> None:
    client = make_client()
    statuses = [
        send(client, **{"X-Forwarded-For": f"198.51.100.{i}"}).status_code for i in range(3)
    ]
    assert statuses == [202, 202, 429]


@pytest.mark.parametrize(("peer", "expected"), [("10.0.0.5", 202), ("203.0.113.9", 429)])
def test_forwarded_ip_is_used_only_from_trusted_proxy(peer: str, expected: int) -> None:
    app = ProxyHeadersMiddleware(create_app(settings(requests=1)), trusted_hosts="10.0.0.5")
    client = make_client(app, peer)
    assert send(client, **{"X-Forwarded-For": "198.51.100.1"}).status_code == 202
    assert send(client, **{"X-Forwarded-For": "198.51.100.2"}).status_code == expected


def test_client_key_groups_ipv6_by_64_and_unmaps_ipv4() -> None:
    assert client_key("2001:db8::1") == client_key("2001:db8::ffff")
    assert client_key("2001:db8::1") != client_key("2001:db8:0:1::1")
    assert client_key("::ffff:192.0.2.1") == "192.0.2.1"
    assert client_key("testclient") == "testclient"


def test_environment_configures_the_app(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WEBHOOK_RATE_LIMIT_REQUESTS", "1")
    monkeypatch.setenv("WEBHOOK_RATE_LIMIT_WINDOW_SECONDS", "10")
    client = make_client(create_app())
    assert send(client).status_code == 202
    assert 1 <= int(send(client).headers["Retry-After"]) <= 10


def test_limiting_can_be_disabled() -> None:
    disabled = RateLimitSettings(enabled=False, requests=1, ip_requests=1)
    client = make_client(create_app(disabled))
    assert [send(client).status_code for _ in range(3)] == [202, 202, 202]


def test_defaults_and_env_parsing() -> None:
    assert RateLimitSettings.from_env({}) == RateLimitSettings(True, 600, 1200, 60)
    assert RateLimitSettings.from_env({"WEBHOOK_RATE_LIMIT_ENABLED": "False"}).enabled is False


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("ENABLED", "maybe"),
        ("REQUESTS", "0"),
        ("REQUESTS", "ten"),
        ("REQUESTS", "5000"),
        ("IP_REQUESTS", "-1"),
        ("WINDOW_SECONDS", "1.5"),
    ],
)
def test_invalid_configuration_is_rejected(name: str, value: str) -> None:
    with pytest.raises(ValueError, match="WEBHOOK_RATE_LIMIT_"):
        RateLimitSettings.from_env({f"WEBHOOK_RATE_LIMIT_{name}": value})
