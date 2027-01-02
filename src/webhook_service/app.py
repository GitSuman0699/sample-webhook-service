"""Minimal FastAPI webhook receiver (intentionally un-throttled baseline)."""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from typing import Annotated, Any
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel, Field

from webhook_service.idempotency import (
    DEFAULT_MAX_ENTRIES,
    DEFAULT_TTL_SECONDS,
    IdempotencyConflictError,
    IdempotencyStore,
    fingerprint_payload,
    is_valid_key,
)


class WebhookEvent(BaseModel):
    source: str = Field(..., min_length=1)
    event_type: str = Field(..., min_length=1)
    payload: dict[str, Any] = Field(default_factory=dict)


def create_app(
    *,
    idempotency_ttl_seconds: float | None = None,
    idempotency_max_entries: int | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> FastAPI:
    """Construct the FastAPI webhook application.

    Idempotency settings left as None are read from the environment.
    """
    if idempotency_ttl_seconds is None:
        idempotency_ttl_seconds = float(
            os.environ.get("WEBHOOK_IDEMPOTENCY_TTL_SECONDS", DEFAULT_TTL_SECONDS)
        )
    if idempotency_max_entries is None:
        idempotency_max_entries = int(
            os.environ.get("WEBHOOK_IDEMPOTENCY_MAX_ENTRIES", DEFAULT_MAX_ENTRIES)
        )

    app = FastAPI(title="Sample Webhook Service", version="0.1.0")
    app.state.events = []
    app.state.idempotency_store = IdempotencyStore(
        ttl_seconds=idempotency_ttl_seconds,
        max_entries=idempotency_max_entries,
        clock=clock,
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

    @app.post(
        "/webhooks/events",
        status_code=202,
        responses={
            400: {"description": "Invalid or repeated Idempotency-Key header"},
            409: {"description": "Idempotency-Key reused with a different payload"},
        },
    )
    def ingest_webhook(
        event: WebhookEvent,
        request: Request,
        response: Response,
        # Declared for the OpenAPI schema; all raw values are read below.
        idempotency_key: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        keys = request.headers.getlist("idempotency-key")
        if not keys:
            return record_event(event)
        if len(keys) > 1 or not is_valid_key(keys[0]):
            raise HTTPException(
                status_code=400,
                detail="Idempotency-Key must be a single value of 1-255 printable ASCII characters",
            )

        fingerprint = fingerprint_payload(
            {
                "source": event.source,
                "event_type": event.event_type,
                "payload": event.payload,
            }
        )
        try:
            body, replayed = app.state.idempotency_store.execute(
                ("POST", "/webhooks/events", keys[0]),
                fingerprint,
                lambda: record_event(event),
            )
        except IdempotencyConflictError:
            raise HTTPException(
                status_code=409,
                detail="Idempotency-Key was already used with a different payload",
            ) from None
        if replayed:
            response.headers["Idempotent-Replayed"] = "true"
            body["duplicate"] = True
        return body

    @app.get("/webhooks/count")
    def count_webhooks() -> dict[str, int]:
        return {"total_received": len(app.state.events)}

    return app


app = create_app()
