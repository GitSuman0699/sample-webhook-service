# Sample Webhook Service

Minimal FastAPI webhook receiver used as a separate external target repository.

## Endpoints
- `GET /health`: Service health check
- `POST /webhooks/events`: Accepts JSON webhook payloads (`source`, `event_type`, `payload`)
- `GET /webhooks/count`: Returns the number of events received (`total_received`)

## Run
```bash
python -m pip install -e ".[dev]"
python -m uvicorn webhook_service.app:app --app-dir src
```

## Rate limiting
`POST /webhooks/events` is rate limited over a sliding window: no span of
`WEBHOOK_RATE_LIMIT_WINDOW_SECONDS` ever admits more than the configured number of
requests, so there is no burst at a window boundary. Capacity returns one request
at a time, as each earlier request becomes a full window old. `GET /health` and
`GET /webhooks/count` are not limited.

| Variable | Default | Meaning |
|---|---|---|
| `WEBHOOK_RATE_LIMIT_ENABLED` | `true` | `true`/`1` or `false`/`0` |
| `WEBHOOK_RATE_LIMIT_REQUESTS` | `600` | Requests per window for each (client IP, `source`) pair |
| `WEBHOOK_RATE_LIMIT_IP_REQUESTS` | `1200` | Ceiling per window for one client IP across all sources; must be at least `WEBHOOK_RATE_LIMIT_REQUESTS` |
| `WEBHOOK_RATE_LIMIT_WINDOW_SECONDS` | `60` | Window length in seconds |

Invalid values stop the application at startup. The defaults are starting points
that have not been measured against real traffic.

```bash
WEBHOOK_RATE_LIMIT_REQUESTS=300 WEBHOOK_RATE_LIMIT_WINDOW_SECONDS=30 \
  python -m uvicorn webhook_service.app:app --app-dir src
```

A limited request gets `429` with `{"detail": "Rate limit exceeded"}` and a
`Retry-After` header in whole seconds. Every request that passes the limit counts,
including invalid ones; rejected requests do not. Some providers do not retry
automatically (GitHub, for example), so a rejected delivery must be redelivered.

### Client IP behind a proxy
The application never reads `X-Forwarded-For` itself. Uvicorn applies it only for
the peers listed in `--forwarded-allow-ips` (or `FORWARDED_ALLOW_IPS`), which
defaults to `127.0.0.1`. Behind a reverse proxy, list that proxy's address,
otherwise all senders share the proxy's IP:

```bash
python -m uvicorn webhook_service.app:app --app-dir src --forwarded-allow-ips="10.0.0.5"
```

Do not use `*` if clients can reach the service directly, or they can spoof their
IP and bypass the limit. A local reverse proxy must set or append
`X-Forwarded-For`, not pass the client's value through unchanged.

### Limitations
- Counts are held in memory, per process. With N workers or instances the
  effective limit is up to N times higher, and restarts reset the counts.
- Memory grows with the requests admitted in the current window (one timestamp
  per request in each of the two buckets), so very high limits cost more memory.
  Idle buckets are freed when the next request arrives.
- The endpoint has **no authentication**, so `source` is whatever the caller
  says it is. Once signature verification exists, key on the verified identity.

## Tests
```bash
python -m pytest -v
```
