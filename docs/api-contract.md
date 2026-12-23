# API Contract Reference

All routes are served at `/api/...` (no `/v1` prefix). Entity IDs are UUID strings. Order status values are uppercase.

## Evaluator Required Endpoints

| Method | Path | Auth | Key Contract |
|---|---|---|---|
| `POST` | `/api/eval/actors` | None (when `ENABLE_EVAL_ENDPOINTS=true`) | Returns `{ riders: [{id, token, capacity}], restaurants: [{id, token}], customers: [{id, token}] }` |
| `POST` | `/api/orders` | Bearer `customer` + `Idempotency-Key` | Returns `{ id, status, total, ... }` (`201` on create, `200` on idempotent replay) |
| `GET` | `/api/orders/{id}` | Bearer (owner/restaurant/rider/admin) | Returns `{ id, status, total, ... }` |
| `POST` | `/api/orders/{id}/status` | Bearer (role-specific) | Accepts `{ status }` or `{ new_status }` |
| `POST` | `/api/riders/{id}/location` | Bearer `rider` (self) | Required: `lat`, `lng`; optional: `speed`, `heading`, `timestamp` |
| `GET` | `/api/riders/{id}/offers` | Bearer `rider` (self) | Returns `{ offers: [{ offer_id, order_id, status, expires_at, seconds_remaining, ... }] }` |
| `POST` | `/api/riders/{id}/offers/{offerId}/accept` | Bearer `rider` (self) | Empty body supported; returns assignment confirmation |
| `POST` | `/api/payments/webhook` | None (`X-Signature: t=...,v1=...`) | Verifies raw-body HMAC-SHA256; rejects stale/forged/mismatched payloads |
| `GET` | `/api/orders/{id}/track` | Bearer or `?token=<tracking-jwt>` | SSE `text/event-stream` (`snapshot`, `tracking`, `order_status`, `rider_assigned`, `rider_offline`, `delivered`, `cancelled`) |
| `POST` | `/api/support/ask` | Bearer (authorized order viewer) | Accepts `{ order_id, question }` (or `message`); returns grounded answer + `delay_reason` + `sources` + `response_mode` |
| `GET` | `/docs` | None | OpenAPI Swagger documentation |

## Additional Endpoints

- `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me`
- `GET /api/orders`, `POST /api/orders/{id}/tracking-token`
- `GET /api/admin/metrics`, `GET /api/admin/delays`, `GET /api/admin/surge`, `GET /api/admin/batches` (admin only)
- `GET /health`, `GET /health/live`, `GET /health/ready`, `GET /metrics` (admin only)

## Standard Error Format

```json
{
  "error": {
    "code": "INVALID_STATE_TRANSITION",
    "message": "Transition from DELIVERED to READY is not permitted.",
    "details": {}
  }
}
```
