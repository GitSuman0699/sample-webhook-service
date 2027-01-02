"""Tests for optional Idempotency-Key support on POST /webhooks/events."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, TimeoutError
from threading import Event
from typing import Any

import pytest
from fastapi.testclient import TestClient

from webhook_service.app import create_app
from webhook_service.idempotency import IdempotencyStore

EVENT = {"source": "github", "event_type": "push", "payload": {"a": 1, "b": 2}}


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def post(client: TestClient, key: str | None = None, body: dict[str, Any] = EVENT):
    headers = {} if key is None else {"Idempotency-Key": key}
    return client.post("/webhooks/events", json=body, headers=headers)


def count(client: TestClient) -> int:
    return client.get("/webhooks/count").json()["total_received"]


def test_omitted_header_records_every_request() -> None:
    app = create_app()
    client = TestClient(app)
    first, second = post(client), post(client)

    assert first.status_code == second.status_code == 202
    assert first.json()["id"] != second.json()["id"]
    assert second.json()["total_received"] == 2
    assert "Idempotent-Replayed" not in second.headers
    assert len(app.state.idempotency) == 0


def test_duplicate_replays_original_response() -> None:
    client = TestClient(create_app())
    first = post(client, "k1")
    post(client)  # advances the count after the original response
    replay = post(client, "k1")

    assert replay.status_code == first.status_code == 202
    assert replay.json() == first.json()
    assert replay.json()["total_received"] == 1
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert "Idempotent-Replayed" not in first.headers
    assert count(client) == 2


def test_json_key_order_does_not_change_the_payload() -> None:
    client = TestClient(create_app())
    first = post(client, "k1")
    reordered = {"payload": {"b": 2, "a": 1}, "event_type": "push", "source": "github"}

    assert post(client, "k1", reordered).json() == first.json()
    assert count(client) == 1


@pytest.mark.parametrize(
    "changed",
    [
        {**EVENT, "source": "gitlab"},
        {**EVENT, "event_type": "pull_request"},
        {**EVENT, "payload": {"a": 1, "b": 3}},
        {**EVENT, "payload": {"a": True, "b": 2}},
    ],
)
def test_payload_mismatch_returns_409(changed: dict[str, Any]) -> None:
    client = TestClient(create_app())
    first = post(client, "k1")

    assert post(client, "k1", changed).status_code == 409
    assert count(client) == 1
    # The conflict must not overwrite the original entry.
    assert post(client, "k1").json() == first.json()


def test_key_expires_after_ttl() -> None:
    clock = FakeClock()
    client = TestClient(create_app(idempotency_ttl_seconds=60, clock=clock))
    first = post(client, "k1")

    clock.now += 59
    assert post(client, "k1").json() == first.json()

    clock.now += 1  # exactly the TTL; the replay above did not extend it
    changed = {**EVENT, "event_type": "release"}
    fresh = post(client, "k1", changed)
    assert fresh.status_code == 202
    assert fresh.json()["id"] != first.json()["id"]
    assert count(client) == 2


def test_oldest_key_is_evicted_when_full() -> None:
    app = create_app(idempotency_max_entries=2)
    client = TestClient(app)
    originals = {key: post(client, key).json() for key in ("k1", "k2", "k3")}

    assert len(app.state.idempotency) == 2
    assert post(client, "k2").json() == originals["k2"]
    assert post(client, "k3").json() == originals["k3"]
    assert post(client, "k1").json()["id"] != originals["k1"]["id"]
    assert len(app.state.idempotency) == 2
    assert count(client) == 4


def test_concurrent_duplicates_record_one_event() -> None:
    client = TestClient(create_app())
    with ThreadPoolExecutor(max_workers=8) as pool:
        responses = list(pool.map(lambda _: post(client, "k1"), range(32)))

    assert {r.status_code for r in responses} == {202}
    assert len({r.json()["id"] for r in responses}) == 1
    assert count(client) == 1


def test_duplicate_waits_for_the_operation_in_flight() -> None:
    store = IdempotencyStore()
    started, release = Event(), Event()
    calls: list[str] = []

    def slow() -> dict[str, Any]:
        calls.append("first")
        started.set()
        assert release.wait(5)
        return {"id": "first"}

    def duplicate() -> dict[str, Any]:
        calls.append("second")
        return {"id": "second"}

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(store.execute, "k1", "f", slow)
        assert started.wait(5)
        second = pool.submit(store.execute, "k1", "f", duplicate)
        try:
            with pytest.raises(TimeoutError):
                second.result(timeout=0.2)
        finally:
            release.set()

    assert first.result() == ({"id": "first"}, False)
    assert second.result() == ({"id": "first"}, True)
    assert calls == ["first"]


def test_fingerprint_recursion_error_returns_400(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def too_deep(data: dict[str, Any]) -> str:
        raise RecursionError

    monkeypatch.setattr("webhook_service.app.fingerprint", too_deep)
    client = TestClient(create_app())

    assert post(client, "k1").status_code == 400
    assert count(client) == 0
    assert post(client).status_code == 202


@pytest.mark.parametrize("key", ["", "x" * 256, "a\tb"])
def test_invalid_key_is_rejected(key: str) -> None:
    client = TestClient(create_app())

    assert post(client, key).status_code == 400
    assert count(client) == 0


def test_maximum_length_key_is_accepted() -> None:
    client = TestClient(create_app())

    assert post(client, "x" * 255).status_code == 202


def test_invalid_body_does_not_claim_the_key() -> None:
    client = TestClient(create_app())

    assert post(client, "k1", {"source": "", "event_type": "push"}).status_code == 422
    assert post(client, "k1").status_code == 202


def post_nested(client: TestClient, depth: int, key: str | None = None):
    """Send a payload nested ``depth`` levels, built as text to avoid recursion."""
    nested = "[" * depth + "]" * depth
    body = f'{{"source": "github", "event_type": "push", "payload": {{"a": {nested}}}}}'
    headers = {"Content-Type": "application/json"}
    if key is not None:
        headers["Idempotency-Key"] = key
    return client.post("/webhooks/events", content=body, headers=headers)


@pytest.mark.parametrize("key", [None, "k1"])
def test_deeply_nested_payload_is_accepted(key: str | None) -> None:
    client = TestClient(create_app(), raise_server_exceptions=False)
    first = post_nested(client, 400, key)

    assert first.status_code == 202
    assert post_nested(client, 400, key).status_code == 202
    assert count(client) == (2 if key is None else 1)


def test_keyed_requests_never_500_near_the_nesting_limit() -> None:
    client = TestClient(create_app(), raise_server_exceptions=False)
    # The parser's limit varies by platform, so search for the deepest accepted one.
    accepted, rejected = 400, 200_000
    while rejected - accepted > 1:
        middle = (accepted + rejected) // 2
        if post_nested(client, middle).status_code == 202:
            accepted = middle
        else:
            rejected = middle

    statuses = {
        depth: post_nested(client, depth, f"k{depth}").status_code
        for depth in range(accepted - 40, accepted + 3)
    }
    assert set(statuses.values()) <= {202, 400}, statuses


@pytest.mark.parametrize(
    "options", [{"idempotency_ttl_seconds": 0}, {"idempotency_max_entries": 0}]
)
def test_invalid_limits_are_rejected(options: dict[str, int]) -> None:
    with pytest.raises(ValueError):
        create_app(**options)
