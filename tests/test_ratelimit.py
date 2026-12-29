"""Tests for webhook rate limiting."""

from __future__ import annotations

import asyncio
import time

import pytest
from fastapi.testclient import TestClient
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from webhook_service.app import create_app
from webhook_service.ratelimit import RateLimitSettings, client_key

URL = "/webhooks/events"


class Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    fake = Clock()
    monkeypatch.setattr(time, "time", fake)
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


def test_expired_keys_are_removed(clock: Clock) -> None:
    app = create_app(settings())
    client = make_client(app)
    for i in range(20):
        send(client, f"rotated-{i}")
    storage = app.state.rate_limiter.storage

    def rotated_keys() -> list[str]:
        keys = [*storage.storage, *storage.expirations, *storage.events]
        return [key for key in keys if "rotated-" in key]

    assert rotated_keys()
    clock.now += 61
    send(client, "later")  # a new hit schedules the storage's expiry pass

    deadline = time.monotonic() + 2
    while rotated_keys() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert rotated_keys() == []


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
