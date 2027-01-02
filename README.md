# Sample Webhook Service

Minimal FastAPI webhook receiver used as a separate external target repository.

## Endpoints
- `GET /health`: Service health check
- `POST /webhooks/events`: Accepts JSON webhook payloads (`source`, `event_type`, `payload`)
- `GET /webhooks/count`: Returns the number of events received (`total_received`)

## Idempotent delivery

`POST /webhooks/events` accepts an optional `Idempotency-Key` header. Without it,
every request is recorded, as before.

| Request | Result |
| --- | --- |
| New key | `202`, event recorded |
| Same key, equivalent payload | `202` with the original `id` and `total_received`, plus `"duplicate": true` and `Idempotent-Replayed: true`. Nothing is recorded |
| Same key, different payload | `409`. Nothing is recorded; the original entry is unchanged |
| Empty, over 255 characters, not printable ASCII, or repeated header | `400` |
| Invalid body | `422`. The key is not claimed |

- **Key format:** an opaque, case-sensitive string; quotes are part of the key. Use a UUID per delivery.
- **Scope:** method, route and key. The service has no authentication, so all callers share one key namespace, including different `source` values.
- **Equivalence:** SHA-256 of canonical JSON of `source`, `event_type` and `payload`. Object key order, whitespace and an omitted versus empty `payload` do not matter. Array order and number spelling such as `1` versus `1.0` do. Unknown top-level fields are ignored.
- **In-flight duplicates:** they wait for the original to finish, then get the duplicate response (or `409` if the payload differs). There is no "in progress" response. All keyed requests are processed one at a time.
- **Expiry and eviction:** an entry lasts for the TTL from when it was first processed; replays do not extend it. At capacity the oldest entry is evicted, even if unexpired. An expired or evicted key is treated as new, so the event is recorded again. Expired entries are removed on the next keyed request.

### Configuration

Read when the app is created.

| Environment variable | Default | Meaning |
| --- | --- | --- |
| `WEBHOOK_IDEMPOTENCY_TTL_SECONDS` | `86400` | Seconds a key is remembered (greater than 0) |
| `WEBHOOK_IDEMPOTENCY_MAX_ENTRIES` | `10000` | Maximum remembered keys (at least 1) |

`create_app(idempotency_ttl_seconds=..., idempotency_max_entries=...)` overrides them.

### Limitations

- State is per process and lost on restart. Deduplication does not work across multiple workers or replicas; that needs a shared store.
- The entry limit bounds the idempotency store only. The event list itself is still unbounded.
- The one-lock design relies on processing being short and in memory. Slow or external side effects would need per-key in-progress tracking.

## Tests
```bash
python -m pytest -v
```
