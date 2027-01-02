"""Tests for optional Idempotency-Key support."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest
from fastapi.testclient import TestClient

from webhook_service.app import create_app
from webhook_service.idempotency import IdempotencyConflictError, IdempotencyStore

EVENT = {"source": "github", "event_type": "push", "payload": {"ref": "main", "n": 1}}
OTHER = {"source": "github", "event_type": "push", "payload": {"ref": "dev", "n": 1}}


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def post(client: TestClient, key: str | None, event: dict[str, Any] = EVENT):
    headers = {} if key is None else {"Idempotency-Key": key}
    return client.post("/webhooks/events", json=event, headers=headers)


def total(client: TestClient) -> int:
    return client.get("/webhooks/count").json()["total_received"]


def test_omitted_header_records_every_request_with_unchanged_shape() -> None:
    app = create_app()
    client = TestClient(app)

    first, second = post(client, None), post(client, None)

    assert first.status_code == second.status_code == 202
    assert set(second.json()) == {"accepted", "id", "total_received"}
    assert first.json()["id"] != second.json()["id"]
    assert total(client) == 2
    assert len(app.state.idempotency_store) == 0


def test_first_keyed_request_is_recorded_normally() -> None:
    client = TestClient(create_app())

    resp = post(client, "k1")

    assert resp.status_code == 202
    assert set(resp.json()) == {"accepted", "id", "total_received"}
    assert "Idempotent-Replayed" not in resp.headers
    assert total(client) == 1


def test_exact_duplicate_replays_original_without_counting() -> None:
    client = TestClient(create_app())
    original = post(client, "k1").json()
    post(client, None)

    retry = post(client, "k1")

    assert retry.status_code == 202
    assert retry.json() == {**original, "duplicate": True}
    assert retry.headers["Idempotent-Replayed"] == "true"
    assert total(client) == 2


def test_reordered_json_and_default_payload_are_equivalent() -> None:
    client = TestClient(create_app())
    post(client, "k1")
    reordered = b'{"payload": {"n": 1, "ref": "main"},  "event_type": "push", "source": "github"}'

    resp = client.post(
        "/webhooks/events",
        content=reordered,
        headers={"Idempotency-Key": "k1", "Content-Type": "application/json"},
    )
    assert resp.json()["duplicate"] is True

    post(client, "k2", {"source": "a", "event_type": "b"})
    resp = post(client, "k2", {"source": "a", "event_type": "b", "payload": {}})
    assert resp.json()["duplicate"] is True
    assert total(client) == 2


@pytest.mark.parametrize(
    "changed",
    [
        OTHER,
        {**EVENT, "source": "gitlab"},
        {**EVENT, "event_type": "tag"},
        {**EVENT, "payload": {"ref": "main", "n": True}},
    ],
)
def test_payload_mismatch_returns_409_and_keeps_original(changed: dict[str, Any]) -> None:
    client = TestClient(create_app())
    original = post(client, "k1").json()

    conflict = post(client, "k1", changed)

    assert conflict.status_code == 409
    assert total(client) == 1
    assert post(client, "k1").json() == {**original, "duplicate": True}


def test_invalid_body_does_not_claim_key() -> None:
    client = TestClient(create_app())

    assert post(client, "k1", {"source": "", "event_type": "push"}).status_code == 422
    assert post(client, "k1").status_code == 202
    assert total(client) == 1


@pytest.mark.parametrize("key", [b"", b"x" * 256, b"caf\xc3\xa9", b"a\tb"])
def test_invalid_key_returns_400(key: bytes) -> None:
    client = TestClient(create_app())

    resp = client.post("/webhooks/events", json=EVENT, headers={"Idempotency-Key": key})

    assert resp.status_code == 400
    assert total(client) == 0


def test_repeated_header_returns_400_and_max_length_key_is_accepted() -> None:
    client = TestClient(create_app())

    resp = client.post(
        "/webhooks/events",
        json=EVENT,
        headers=[("Idempotency-Key", "a"), ("Idempotency-Key", "b")],
    )

    assert resp.status_code == 400
    assert post(client, "x" * 255).status_code == 202
    assert total(client) == 1


def test_key_is_new_once_ttl_elapses_and_replay_does_not_extend_it() -> None:
    clock = FakeClock()
    client = TestClient(create_app(idempotency_ttl_seconds=10, clock=clock))
    original = post(client, "k1").json()

    clock.now += 9.999
    assert post(client, "k1").json()["duplicate"] is True

    clock.now = 1010.0
    fresh = post(client, "k1", OTHER)

    assert fresh.status_code == 202
    assert fresh.json()["id"] != original["id"]
    assert "duplicate" not in fresh.json()
    assert total(client) == 2


def test_expired_entries_are_cleaned_up() -> None:
    clock = FakeClock()
    app = create_app(idempotency_ttl_seconds=10, clock=clock)
    client = TestClient(app)
    post(client, "a")
    post(client, "b")
    clock.now += 5
    post(client, "c")

    clock.now += 5
    post(client, "d")

    assert len(app.state.idempotency_store) == 2  # c and d


def test_capacity_evicts_oldest_first_even_if_recently_replayed() -> None:
    app = create_app(idempotency_max_entries=2)
    client = TestClient(app)
    post(client, "a")
    post(client, "b")
    post(client, "a")  # a replay must not protect "a"

    post(client, "c")  # evicts "a"

    assert len(app.state.idempotency_store) == 2
    assert post(client, "b").json()["duplicate"] is True
    assert post(client, "c").json()["duplicate"] is True
    assert "duplicate" not in post(client, "a").json()
    assert total(client) == 4


def test_failed_operation_is_not_cached() -> None:
    store = IdempotencyStore()

    def fail() -> dict[str, Any]:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        store.execute("k", "f", fail)

    assert len(store) == 0
    assert store.execute("k", "f", lambda: {"ok": True}) == ({"ok": True}, False)


def test_mutating_a_returned_response_does_not_change_the_stored_one() -> None:
    store = IdempotencyStore()
    first, _ = store.execute("k", "f", lambda: {"id": 1})
    first["id"] = 2
    replay, _ = store.execute("k", "f", lambda: {"id": 3})
    replay["id"] = 4

    assert store.execute("k", "f", lambda: {"id": 5}) == ({"id": 1}, True)


@pytest.mark.parametrize("fingerprint", ["f", "different"])
def test_in_flight_duplicate_waits_for_the_original(fingerprint: str) -> None:
    store = IdempotencyStore()
    started, release, second_done = threading.Event(), threading.Event(), threading.Event()
    calls: list[str] = []

    def slow() -> dict[str, Any]:
        calls.append("first")
        started.set()
        assert release.wait(5)
        return {"id": "first"}

    def second() -> tuple[dict[str, Any], bool]:
        try:
            return store.execute("k", fingerprint, lambda: calls.append("second") or {})
        finally:
            second_done.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        original = pool.submit(store.execute, "k", "f", slow)
        assert started.wait(5)
        duplicate = pool.submit(second)
        assert not second_done.wait(0.1)
        release.set()

        assert original.result(5) == ({"id": "first"}, False)
        if fingerprint == "f":
            assert duplicate.result(5) == ({"id": "first"}, True)
        else:
            with pytest.raises(IdempotencyConflictError):
                duplicate.result(5)
    assert calls == ["first"]


def test_concurrent_http_retries_record_one_event() -> None:
    workers = 16
    barrier = threading.Barrier(workers)

    with TestClient(create_app()) as client:

        def send(_: int):
            barrier.wait(5)
            return post(client, "k1")

        with ThreadPoolExecutor(max_workers=workers) as pool:
            responses = list(pool.map(send, range(workers)))

        assert {r.status_code for r in responses} == {202}
        assert len({r.json()["id"] for r in responses}) == 1
        assert sum("duplicate" not in r.json() for r in responses) == 1
        assert total(client) == 1


def test_configuration_from_environment_and_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    store = create_app().state.idempotency_store
    assert (store.ttl_seconds, store.max_entries) == (86_400, 10_000)

    monkeypatch.setenv("WEBHOOK_IDEMPOTENCY_TTL_SECONDS", "60")
    monkeypatch.setenv("WEBHOOK_IDEMPOTENCY_MAX_ENTRIES", "5")
    store = create_app().state.idempotency_store
    assert (store.ttl_seconds, store.max_entries) == (60, 5)

    store = create_app(idempotency_max_entries=7).state.idempotency_store
    assert store.max_entries == 7


@pytest.mark.parametrize(
    "kwargs",
    [
        {"ttl_seconds": 0},
        {"ttl_seconds": float("nan")},
        {"ttl_seconds": float("inf")},
        {"max_entries": 0},
    ],
)
def test_invalid_configuration_is_rejected(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        IdempotencyStore(**kwargs)
