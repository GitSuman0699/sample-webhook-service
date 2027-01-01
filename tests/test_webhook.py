"""Baseline tests for sample-webhook-service."""

from __future__ import annotations

from fastapi.testclient import TestClient

from webhook_service.app import create_app


def test_health_endpoint() -> None:
    client = TestClient(create_app())
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_accepts_valid_webhook_event() -> None:
    client = TestClient(create_app())
    resp = client.post(
        "/webhooks/events",
        json={"source": "github", "event_type": "push", "payload": {"ref": "refs/heads/main"}},
    )
    assert resp.status_code == 202
    body = resp.json()
    assert body["accepted"] is True
    assert body["id"].startswith("evt_")
    assert body["total_received"] == 1


def test_webhook_count_reflects_received_events() -> None:
    app = create_app()
    client = TestClient(app)

    resp = client.get("/webhooks/count")
    assert resp.status_code == 200
    assert resp.json() == {"total_received": 0}

    for event_type in ("push", "pull_request"):
        client.post("/webhooks/events", json={"source": "github", "event_type": event_type})

    resp = client.get("/webhooks/count")
    assert resp.status_code == 200
    assert len(app.state.events) == 2
    assert resp.json() == {"total_received": len(app.state.events)}


def test_rejects_missing_required_fields() -> None:
    client = TestClient(create_app())
    resp = client.post("/webhooks/events", json={"source": "", "event_type": "push"})
    assert resp.status_code == 422


def test_duplicate_delivery_is_recorded_separately_without_deduplication() -> None:
    """The service does not deduplicate: a repeated delivery is a new event."""
    app = create_app()
    client = TestClient(app)
    delivery = {"source": "github", "event_type": "push", "payload": {"ref": "refs/heads/main"}}

    first = client.post("/webhooks/events", json=delivery)
    second = client.post("/webhooks/events", json=delivery)

    assert first.status_code == second.status_code == 202
    assert first.json()["id"] != second.json()["id"]
    assert app.state.events == [
        {"id": first.json()["id"], **delivery},
        {"id": second.json()["id"], **delivery},
    ]
    assert client.get("/webhooks/count").json() == {"total_received": 2}
