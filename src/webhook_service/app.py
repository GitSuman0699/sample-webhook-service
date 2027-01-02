"""Minimal FastAPI webhook receiver (intentionally un-throttled baseline)."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Response
from pydantic import BaseModel, Field

from webhook_service.idempotency import (
    DEFAULT_MAX_ENTRIES,
    DEFAULT_TTL_SECONDS,
    IdempotencyConflict,
    IdempotencyStore,
    fingerprint,
    is_valid_key,
)


class WebhookEvent(BaseModel):
    source: str = Field(..., min_length=1)
    event_type: str = Field(..., min_length=1)
    payload: dict[str, Any] = Field(default_factory=dict)


def create_app(
    *,
    idempotency_ttl_seconds: float = DEFAULT_TTL_SECONDS,
    idempotency_max_entries: int = DEFAULT_MAX_ENTRIES,
    clock: Callable[[], float] = time.monotonic,
) -> FastAPI:
    """Construct the FastAPI webhook application."""
    app = FastAPI(title="Sample Webhook Service", version="0.1.0")
    app.state.events = []
    app.state.idempotency = IdempotencyStore(
        idempotency_ttl_seconds, idempotency_max_entries, clock
    )

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    def record_event(event: WebhookEvent) -> dict[str, Any]:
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

    @app.post("/webhooks/events", status_code=202)
    def ingest_webhook(
        event: WebhookEvent,
        response: Response,
        idempotency_key: str | None = Header(default=None),
    ) -> dict[str, Any]:
        if idempotency_key is None:
            return record_event(event)
        if not is_valid_key(idempotency_key):
            raise HTTPException(
                status_code=400,
                detail="Idempotency-Key must be 1-255 printable ASCII characters",
            )
        # Read the attributes directly: model_dump() would copy the whole payload
        # and may impose its own nesting limit, which unkeyed requests never hit.
        try:
            request_fingerprint = fingerprint(
                {
                    "source": event.source,
                    "event_type": event.event_type,
                    "payload": event.payload,
                }
            )
        except RecursionError:
            raise HTTPException(
                status_code=400, detail="Payload is nested too deeply"
            ) from None
        try:
            body, replayed = app.state.idempotency.execute(
                idempotency_key,
                request_fingerprint,
                lambda: record_event(event),
            )
        except IdempotencyConflict:
            raise HTTPException(
                status_code=409,
                detail="Idempotency-Key was already used with a different payload",
            ) from None
        if replayed:
            response.headers["Idempotent-Replayed"] = "true"
        return body

    @app.get("/webhooks/count")
    def count_webhooks() -> dict[str, int]:
        return {"total_received": len(app.state.events)}

    return app


app = create_app()
