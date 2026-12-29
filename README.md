# Sample Webhook Service

Minimal FastAPI webhook receiver used as a separate external target repository.

## Endpoints
- `GET /health`: Service health check
- `POST /webhooks/events`: Accepts JSON webhook payloads (`source`, `event_type`, `payload`)
- `GET /webhooks/count`: Returns the number of events received (`total_received`)

## Tests
```bash
python -m pytest -v
```
