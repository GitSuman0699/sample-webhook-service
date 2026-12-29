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


def test_rejects_missing_required_fields() -> None:
    client = TestClient(create_app())
    resp = client.post("/webhooks/events", json={"source": "", "event_type": "push"})
    assert resp.status_code == 422
