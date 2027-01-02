# Sample Webhook Service

Minimal FastAPI webhook receiver used as a separate external target repository.

## Endpoints
- `GET /health`: Service health check
- `POST /webhooks/events`: Accepts JSON webhook payloads (`source`, `event_type`, `payload`)
- `GET /webhooks/count`: Returns the number of events received (`total_received`)

## Idempotent delivery
`POST /webhooks/events` accepts an optional `Idempotency-Key` header (1-255 printable ASCII characters, otherwise `400`). Without it, every request is recorded.

- A repeat with the same key and payload returns the original `202` body with `Idempotent-Replayed: true`, and records nothing. `total_received` in that body is the value at first acceptance.
- The same key with a different payload returns `409`. Payloads are compared after validation, so JSON key order, omitted defaults and unknown top-level fields are ignored.
- Keys expire 24 hours after first acceptance. At most 10,000 are kept; the oldest is evicted first, after which it is treated as new. Both limits are configurable: `create_app(idempotency_ttl_seconds=..., idempotency_max_entries=...)`.
- Keys are shared by all callers. The store is in memory and per process: it is lost on restart and not shared between workers.

## Tests
```bash
python -m pytest -v
```
