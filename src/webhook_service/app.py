"""Minimal FastAPI webhook receiver (intentionally un-throttled baseline).

The service neither reads nor emits the ``Retry-After`` header.
"""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from fastapi import FastAPI
from pydantic import BaseModel, Field


class WebhookEvent(BaseModel):
    source: str = Field(..., min_length=1)
    event_type: str = Field(..., min_length=1)
    payload: dict[str, Any] = Field(default_factory=dict)


def create_app() -> FastAPI:
    """Construct the FastAPI webhook application."""
    app = FastAPI(title="Sample Webhook Service", version="0.1.0")
    app.state.events = []

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/webhooks/events", status_code=202)
    def ingest_webhook(event: WebhookEvent) -> dict[str, Any]:
        record = {
            "id": f"evt_{uuid4().hex[:12]}",
            "source": event.source,
            "event_type": event.event_type,
            "payload": event.payload,
        }
        app.state.events.append(record)
        return {
            "accepted": True,
            "id": record["id"],
            "total_received": len(app.state.events),
        }

    @app.get("/webhooks/count")
    def count_webhooks() -> dict[str, int]:
        return {"total_received": len(app.state.events)}

    return app


app = create_app()
