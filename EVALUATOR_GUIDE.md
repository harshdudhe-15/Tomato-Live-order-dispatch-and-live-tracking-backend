# Evaluator Quick-Start Guide — Tomato Live

This guide gives evaluators copy-pasteable commands that match the **exact implemented API schemas and authentication rules** without needing to read the source code.

## Live URLs & Required Configuration

| Item | Value |
|---|---|
| Public API Base URL | `https://tomato-live-api-ykk0.onrender.com` |
| Swagger UI | `https://tomato-live-api-ykk0.onrender.com/docs` |
| OpenAPI JSON | `https://tomato-live-api-ykk0.onrender.com/openapi.json` |
| Health / Readiness | `https://tomato-live-api-ykk0.onrender.com/health/ready` |
| Liveness | `https://tomato-live-api-ykk0.onrender.com/health/live` |
| Evaluator Flag | `ENABLE_EVAL_ENDPOINTS=true` *(must be `false` outside evaluation)* |
| Payment Webhook Secret | `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` |
| Offer TTL / Rider Offline | `30s` / `60s` |
| AI Model | `gemini-3.5-flash-lite` (`google-genai==1.75.0`, falls back safely if provider unavailable) |

> **Cold-Start Behavior (Render Free Tier)**: Free web services sleep after ~15 minutes without inbound HTTP traffic. The first request after sleep typically takes **~25–60 seconds** while PostgreSQL, Alembic verification, startup recovery (`scripts/recover_on_startup.py`), Uvicorn, Outbox Relay, and Celery start. Hit `/health/ready` first before timing requests.

---

## 1. Check Service Readiness

```bash
curl -f https://tomato-live-api-ykk0.onrender.com/health/ready
# Expected: {"status":"ready","checks":{"postgres":true,"redis":true}}
```

## 2. Generate Evaluator Actors (`POST /api/eval/actors`)

Use a unique `near` coordinate (at least ~15 km from previous test runs) to isolate nearest-rider dispatch from older test orders.

```bash
curl -s -X POST https://tomato-live-api-ykk0.onrender.com/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{
    "riders": 2,
    "restaurants": 1,
    "customers": 1,
    "near": {"lat": 19.9975, "lng": 73.7898},
    "rider_capacity": 2
  }'
```

Response shape:
```json
{
  "riders": [{"id": "<RIDER_ID>", "token": "<RIDER_JWT>", "capacity": 2}],
  "restaurants": [{"id": "<REST_ID>", "token": "<REST_JWT>"}],
  "customers": [{"id": "<CUST_ID>", "token": "<CUST_JWT>"}]
}
```

## 3. Standard Authentication Workflow (Optional)

Public registration allows `customer`, `restaurant` (requires `latitude`/`longitude`), or `rider` — never `admin` (returns HTTP `422`).

```bash
# Register
curl -s -X POST https://tomato-live-api-ykk0.onrender.com/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"eval.user@example.com","password":"StrongPassword123!","name":"Eval User","role":"customer"}'

# Login
curl -s -X POST https://tomato-live-api-ykk0.onrender.com/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"eval.user@example.com","password":"StrongPassword123!"}'

# Inspect profile
curl -s https://tomato-live-api-ykk0.onrender.com/api/auth/me \
  -H "Authorization: Bearer <ACCESS_TOKEN>"
```

## 4. Create an Order Idempotently (`POST /api/orders`)

Requires `Idempotency-Key`. Replaying the same customer + key + payload returns the original order (`200`, `X-Idempotent-Replay: true`). Same key + different payload returns `409`.

```bash
curl -s -X POST https://tomato-live-api-ykk0.onrender.com/api/orders \
  -H "Authorization: Bearer <CUST_JWT>" \
  -H "Idempotency-Key: eval-order-001" \
  -H "Content-Type: application/json" \
  -d '{
    "restaurant_id": "<REST_ID>",
    "items": [{"name": "Paneer Pizza", "quantity": 2, "unit_price": 225.0}],
    "delivery_location": {"lat": 20.001, "lng": 73.793},
    "delivery_address": "12 MG Road",
    "total": 450.0
  }'
```

Every order response includes `id`, `status` (`PLACED`), and `total` (`450.0`). Accepted aliases: `restaurantId`, `delivery`, `delivery_lat`/`delivery_lng`, `dropoff_lat`/`dropoff_lng`, `price`, `amount`. Conflicting aliases return `422`.

## 5. Send a Signed Payment Webhook (`POST /api/payments/webhook`)

No JWT required. Signed with `HMAC-SHA256(secret, "<timestamp>.<raw_body>")` in header `X-Signature: t=<unix_seconds>,v1=<hex>`. Tolerance window: ±`300s`.

```bash
python scripts/mock_payment.py \
  --base-url https://tomato-live-api-ykk0.onrender.com \
  --order-id <ORDER_ID> \
  --amount 450.0 \
  --secret whsec_aiopen_r2_test
```

Successful payment sets `payment_status = "PAID"` and **never** auto-accepts the order.

## 6. Progress Order Status (`POST /api/orders/{id}/status`)

Allowed transitions: `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` (plus policy-checked `CANCELLED` before pickup). Alias `new_status` is accepted.

```bash
# Restaurant accepts paid order (unpaid returns 409)
curl -s -X POST https://tomato-live-api-ykk0.onrender.com/api/orders/<ORDER_ID>/status \
  -H "Authorization: Bearer <REST_JWT>" \
  -H "Content-Type: application/json" \
  -d '{"status": "ACCEPTED"}'

# Restaurant marks order READY (enqueues ORDER_READY outbox event — async dispatch)
curl -s -X POST https://tomato-live-api-ykk0.onrender.com/api/orders/<ORDER_ID>/status \
  -H "Authorization: Bearer <REST_JWT>" \
  -H "Content-Type: application/json" \
  -d '{"status": "READY"}'
```

## 7. Update Rider Location (`POST /api/riders/{id}/location`)

Only `lat` and `lng` are required; `speed`, `heading`, and `timestamp` are optional. Stale client timestamps are ignored safely. Presence expires after `60s`.

```bash
curl -s -X POST https://tomato-live-api-ykk0.onrender.com/api/riders/<RIDER_ID>/location \
  -H "Authorization: Bearer <RIDER_JWT>" \
  -H "Content-Type: application/json" \
  -d '{"lat": 19.9985, "lng": 73.7905, "speed": 25.0, "heading": 90.0}'
```

## 8. Poll Offers & Accept (`GET .../offers`, `POST .../accept`)

```bash
# Only valid non-expired PENDING offers are returned
curl -s https://tomato-live-api-ykk0.onrender.com/api/riders/<RIDER_ID>/offers \
  -H "Authorization: Bearer <RIDER_JWT>"

# Empty body supported; order status remains READY until pickup
curl -s -X POST https://tomato-live-api-ykk0.onrender.com/api/riders/<RIDER_ID>/offers/<OFFER_ID>/accept \
  -H "Authorization: Bearer <RIDER_JWT>"
```

After accepting, the assigned rider advances the order to `PICKED_UP` and then `DELIVERED` via `POST /api/orders/{id}/status`.

## 9. Live SSE Tracking (`GET /api/orders/{id}/track`)

```bash
curl -N https://tomato-live-api-ykk0.onrender.com/api/orders/<ORDER_ID>/track \
  -H "Authorization: Bearer <CUST_JWT>"
```

For browser `EventSource` clients, mint a short-lived order-scoped token via `POST /api/orders/{id}/tracking-token` and connect to `GET /api/orders/{id}/track?token=<TRACKING_TOKEN>`. Supports `Last-Event-ID` replay from a bounded Redis Stream.

## 10. Grounded AI Support (`POST /api/support/ask`)

```bash
curl -s -X POST https://tomato-live-api-ykk0.onrender.com/api/support/ask \
  -H "Authorization: Bearer <CUST_JWT>" \
  -H "Content-Type: application/json" \
  -d '{"order_id": "<ORDER_ID>", "question": "Where is my order and why is it late?"}'
```

Returns `answer`, `status`, `eta_seconds`, `delay_reason`, `grounded` (`true`), `response_mode` (`"llm_tool_calling"` or `"deterministic_fallback"`), `sources`, and `evidence`. Cross-customer requests return `403`.

## 11. Read Order (`GET /api/orders/{id}`)

```bash
curl -s https://tomato-live-api-ykk0.onrender.com/api/orders/<ORDER_ID> \
  -H "Authorization: Bearer <CUST_JWT>"
```

## 12. Automated Smoke Test & Simulator

```bash
# 20-step end-to-end smoke test
python scripts/smoke_test.py \
  --base-url https://tomato-live-api-ykk0.onrender.com \
  --webhook-secret whsec_aiopen_r2_test

# Small live simulator (recommended ceiling for Render 0.1 CPU free tier)
python scripts/simulator.py \
  --base-url https://tomato-live-api-ykk0.onrender.com \
  --riders 10 --orders 15 --duration 30 --drain-seconds 45 --sse-subscribers 3

# Full evaluator stress profile (recommended on local Docker Compose or higher CPU)
python scripts/simulator.py \
  --base-url http://localhost:8000 \
  --riders 100 --orders 300 --duration 120 --drain-seconds 60 \
  --race-accept --duplicate-orders --duplicate-webhooks --forged-webhooks
```
