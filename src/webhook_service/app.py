"""Minimal FastAPI webhook receiver."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, FastAPI, Request, Response
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, Field

from webhook_service.ratelimit import RateLimitSettings, WebhookRateLimiter


class WebhookEvent(BaseModel):
    source: str = Field(..., min_length=1)
    event_type: str = Field(..., min_length=1)
    payload: dict[str, Any] = Field(default_factory=dict)


def _rate_limited_route(limiter: WebhookRateLimiter) -> type[APIRoute]:
    """Route class that applies the limit before the body is validated.

    Unlike a dependency, this also counts malformed JSON and invalid events.
    """

    class RateLimitedRoute(APIRoute):
        def get_route_handler(self) -> Callable:
            handler = super().get_route_handler()

            async def limited_handler(request: Request) -> Response:
                retry_after = await limiter.check(request)
                if retry_after is not None:
                    return JSONResponse(
                        {"detail": "Rate limit exceeded"},
                        status_code=429,
                        headers={"Retry-After": str(retry_after)},
                    )
                return await handler(request)

            return limited_handler

    return RateLimitedRoute


def create_app(rate_limit: RateLimitSettings | None = None) -> FastAPI:
    """Construct the FastAPI webhook application.

    Rate limit settings are read from the environment unless passed in.
    """
    rate_limit = rate_limit or RateLimitSettings.from_env()
    app = FastAPI(title="Sample Webhook Service", version="0.1.0")
    app.state.events = []

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    route_class = APIRoute
    if rate_limit.enabled:
        app.state.rate_limiter = WebhookRateLimiter(rate_limit)
        route_class = _rate_limited_route(app.state.rate_limiter)
    webhooks = APIRouter(route_class=route_class)

    @webhooks.post(
        "/webhooks/events",
        status_code=202,
        responses={429: {"description": "Rate limit exceeded; see Retry-After"}},
    )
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

    app.include_router(webhooks)
    return app


app = create_app()
