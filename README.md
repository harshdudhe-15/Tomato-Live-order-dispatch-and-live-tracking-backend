# Tomato Live — Order Dispatch & Live Tracking Backend

Production-ready modular-monolith backend simulating a city-scale food delivery platform (~50,000 orders/day) with asynchronous queue-driven dispatch, Redis GEO rider tracking, concurrency-safe offer acceptance, HMAC-signed payment webhooks, real-time SSE tracking with dynamic ETA, grounded AI customer support, route-aware batching, surge-aware assignment, and distributed rate limiting.

## Live Deployment (Render Free Tier)

- **Backend URL**: https://tomato-live-api-ykk0.onrender.com
- **Swagger UI**: https://tomato-live-api-ykk0.onrender.com/docs
- **Health Check**: https://tomato-live-api-ykk0.onrender.com/health
- **Readiness Check**: https://tomato-live-api-ykk0.onrender.com/health/ready
- **Liveness Check**: https://tomato-live-api-ykk0.onrender.com/health/live

```bash
# Quick evaluator smoke test against the live deployment
python scripts/smoke_test.py \
  --base-url https://tomato-live-api-ykk0.onrender.com \
  --webhook-secret whsec_aiopen_r2_test
```

### Actual Live Validation Results (`2026-12-27`)

| Suite | Result | Key Observations |
|---|---|---|
| Health & OpenAPI Contract | **PASS** | `/health`, `/health/live`, `/health/ready`, `/docs`, `/openapi.json` → `200 OK`; `21` paths, `0` missing evaluator endpoints |
| 20-Step Live Smoke Test (`scripts/smoke_test.py`) | **20/20 PASS** (`18s`) | Full order lifecycle, idempotency, HMAC webhook verification/replay, async dispatch, SSE snapshot, AI support, delivery |
| Live QA & Concurrency Suite (auth, RBAC, IDOR, 10x idempotency, webhook security, paid cancel, async dispatch, 10x parallel accept, SSE + ETA, AI, 30s expiry + redispatch) | **32/32 PASS** | `10x` parallel accept → `1` unique assignment, `active_load={1}`, `9` idempotent replays; nearest-rider dispatch (`0.055 km`, `4.13s`); live SSE ETA `342s → 362s`; expired offer rejected (`409`) and redispatched to next rider |
| Live AI Support (`POST /api/support/ask`) | **Grounded fallback** | All 4 queries returned `grounded: true` with accurate DB facts & prompt-injection defense, using `response_mode: "deterministic_fallback"` (verify `GEMINI_API_KEY` is configured on Render for `llm_tool_calling`) |
| Small Live Simulator (`10 riders, 15 orders, 30s + 45s drain`) | **PASS** | `15/15` created/paid/accepted/ready, `12/12` delivered within drain, **`0` HTTP errors, `0` double assignments, `0` capacity violations**, `api p50: 588ms`, `location p50: 504ms`, `dispatch p50: 31.8s`, `15` SSE events |
| Stepped-Up Live Simulator (`30 riders, 45 orders, 60s + 45s drain`) | **CPU-LIMITED** | **`0` double assignments, `0` capacity violations**, `3/3` duplicate order/webhook replays OK, `1/1` forged webhook rejected, `18` SSE events, **21 Render edge `502` / timeout errors** under `0.1 CPU` saturation (`api p50: 5.11s`, `location p50: 5.09s`, `dispatch p50: 72.4s`). Service recovered cleanly (`/health/ready` → `200 OK`). Full `100/300` burst was intentionally **not** fired at the free tier after `30/45` saturated `0.1 CPU`. |
| Local Mirror `100/300` Benchmark (`512 MB RAM / 1.0 CPU`, Redis `25 MB / 50 conns`) | **0 violations** | `300/300` created/paid/accepted/ready; DB-verified **`0` double assignments, `0` double pending offers, `0` capacity violations**; peak RAM `314.9 MiB / 512 MiB`, peak Redis `31/50 conns` / `4.27 MiB / 25 MiB` |

> **Free-Tier Limitations**: Render free web services provide `512 MB RAM` and `0.1 CPU`, sleep after **15 minutes** of inactivity (~40–70s cold start with automatic bootstrap recovery via `scripts/recover_on_startup.py`), free PostgreSQL expires after **30 days**, and free Key Value (`~25 MB`, `50` max connections) is non-durable across restarts.

## Key Features

- **M1 — Auth & RBAC**: JWT (`sub`, `role`, `actor_id`, `iat`, `exp`, `jti`), Argon2 password hashing (+ bcrypt verification compatibility), IDOR resource-ownership checks, public registration blocking `admin`, uniform `{ "error": { "code", "message", "details" } }` envelope.
- **M2 — Order State Machine & Idempotency**: Strict transitions (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, plus cancellation rules), atomic DB-enforced `Idempotency-Key` reservation, `NUMERIC(12,2)` / `Decimal` money arithmetic.
- **M3 — Redis GEO Location Store**: Lightweight 5s GPS ingestion via atomic Redis Lua script (`geo:riders`, `rider:location:{id}`, 60s `rider:presence:{id}`, `riders:last_seen`), stale timestamp rejection, race-safe offline eviction, no per-ping PostgreSQL writes.
- **M4 — Asynchronous Transactional Dispatch**: `ORDER_READY` transactional outbox → `outbox-relay` (`FOR UPDATE SKIP LOCKED`, 1s poll) → Celery dispatch queue → Redis GEO nearest rider → capacity reservation (`reserved_load`) → 30s DB-clock offer expiry → atomic acceptance → redispatch on expiry/offline.
- **M5 — Real-Time SSE Tracking & Dynamic ETA**: `GET /api/orders/{id}/track` over `text/event-stream` backed by Redis Pub/Sub + bounded Redis Stream (`Last-Event-ID` replay), short-lived order-scoped EventSource tokens, deterministic Haversine + road-multiplier + smoothed-speed + batch/surge ETA.
- **M6 — Signed Payment Webhook**: Raw-body HMAC-SHA256 verification (`X-Signature: t=...,v1=...`), ±300s timestamp window, constant-time compare, `event_id` replay protection, amount check, late-payment-on-cancelled handling, no auto-acceptance.
- **M7 — Grounded AI Support & Delay Classification**: Gemini (`google-genai`) native function calling across 7 authorized single-order-scoped read-only tools, prompt-injection defense, deterministic template fallback (`response_mode: "deterministic_fallback"`), and 11-category operational delay classification.
- **G1 — Automated Tests**: Unit, evaluator contract, integration, and real PostgreSQL/Redis concurrency tests.
- **G2 — HTTP-Only Simulator**: `scripts/simulator.py` supporting 100 riders / 200–300 orders over 120s with chaos modes.
- **B1 — Route-Aware Batching**: Evaluates all valid pickup-before-delivery stop permutations for 2 compatible orders within proximity, detour ratio, and added-time thresholds.
- **B2 — Surge-Aware Assignment**: Grid-cell demand/supply ratio (`NORMAL`/`BUSY`/`HIGH_DEMAND`), bounded radius expansion, age-based anti-starvation priority scoring, `GET /api/admin/surge`.
- **B3 — Distributed Rate Limiting**: Atomic Redis sliding-window Lua script keyed by actor ID (or IP for login), HTTP 429 + `Retry-After`, separate webhook limit.

## Architecture

```mermaid
flowchart LR
    Client["Customers / Restaurants / Riders / Evaluator"] --> API["FastAPI API (Uvicorn)"]
    API --> PG["PostgreSQL (Authoritative Source of Truth)"]
    API --> Redis["Redis 7+ (GEO, Presence, Pub/Sub, Streams, Rate Limit)"]
    Relay["Outbox Relay (1s poll, SKIP LOCKED)"] --> PG
    Relay --> Broker["Redis Celery Broker"]
    Broker --> Worker["Celery Dispatch & Maintenance Workers"]
    Beat["Celery Beat Scheduler"] --> Broker
    Worker --> PG
    Worker --> Redis
    API --> Gemini["Gemini API (Function Calling)"]
```

## Order State Machine

```mermaid
stateDiagram-v2
    [*] --> PLACED
    PLACED --> ACCEPTED: Paid + Restaurant/Admin
    PLACED --> CANCELLED: Customer/Restaurant/Admin
    ACCEPTED --> READY: Restaurant/Admin (writes ORDER_READY outbox)
    ACCEPTED --> CANCELLED: Customer/Restaurant/Admin
    READY --> PICKED_UP: Assigned Rider (active assignment)
    READY --> CANCELLED: Restaurant/Admin
    PICKED_UP --> DELIVERED: Assigned Rider (releases active_load)
    DELIVERED --> [*]
    CANCELLED --> [*]
```

## Dispatch Sequence

```mermaid
sequenceDiagram
    participant Rest as Restaurant
    participant API as FastAPI
    participant PG as PostgreSQL
    participant Relay as Outbox Relay
    participant W as Celery Worker
    participant R as Redis GEO
    participant Rider as Rider

    Rest->>API: POST /api/orders/{id}/status {status: READY}
    API->>PG: TX: lock Order, status=READY, insert OutboxEvent(ORDER_READY)
    API-->>Rest: 200 OK (no synchronous dispatch)
    Relay->>PG: SELECT ... FOR UPDATE SKIP LOCKED
    Relay->>W: Enqueue dispatch_order_task(order_id)
    W->>R: GEOSEARCH geo:riders + presence filter
    W->>PG: TX: lock Order -> Rider, reserved_load += 1, insert RiderOffer(30s)
    Rider->>API: GET /api/riders/{id}/offers
    API-->>Rider: Valid non-expired PENDING offers
    Rider->>API: POST /api/riders/{id}/offers/{offerId}/accept
    API->>PG: TX: lock Order -> Rider -> Offer, check expires_at > clock_timestamp(), reserved->active, insert Assignment
    API-->>Rider: 200 OK (order_status stays READY)
```

## Payment Webhook Sequence

```mermaid
sequenceDiagram
    participant P as Payment Provider
    participant API as FastAPI
    participant PG as PostgreSQL

    P->>API: POST /api/payments/webhook (raw body + X-Signature)
    API->>API: Parse t,v1; verify timestamp tolerance; HMAC-SHA256 constant-time compare
    API->>PG: Check WebhookEvent.event_id unique + payload_hash
    API->>PG: Lock Order, verify amount == order.total
    API->>PG: Insert Payment + WebhookEvent, set payment_status=PAID
    API-->>P: 200 OK (never auto-accepts order)
```

## Database Entity Relationships

```mermaid
erDiagram
    USERS ||--o| CUSTOMERS : has
    USERS ||--o| RESTAURANTS : has
    USERS ||--o| RIDERS : has
    CUSTOMERS ||--o{ ORDERS : places
    RESTAURANTS ||--o{ ORDERS : fulfills
    RIDERS ||--o{ ORDERS : delivers
    ORDERS ||--o{ ORDER_ITEMS : contains
    ORDERS ||--o{ RIDER_OFFERS : receives
    RIDERS ||--o{ RIDER_OFFERS : offered
    ORDERS ||--o| ASSIGNMENTS : active_assignment
    RIDERS ||--o{ ASSIGNMENTS : assigned
    ORDERS ||--o{ PAYMENTS : paid_by
    ORDERS ||--o{ ORDER_STATUS_HISTORY : logs
    ORDERS ||--o{ DELAY_CLASSIFICATIONS : classified
    DELIVERY_BATCHES ||--o{ ORDERS : batches
```

## Local Startup

### Docker Compose (Recommended)
```bash
cp .env.example .env
docker compose up --build
```

Windows PowerShell:
```powershell
Copy-Item .env.example .env
docker compose up --build
```

Services:
- API: `http://localhost:8000`
- Swagger UI: `http://localhost:8000/docs`
- Health / Readiness: `http://localhost:8000/health/ready`

### Render Free-Tier Blueprint (₹0 / month)
The repository includes a Render-specific free-tier deployment setup (`render.yaml`, `Dockerfile.render`, `scripts/start-render.sh`, `scripts/recover_on_startup.py`, `requirements.render.txt`, `.env.render.example`) that leaves local `docker-compose.yml` untouched:

- **3 Free Resources (Singapore region)**:
  1. `tomato-live-api` — Docker Web Service (`512 MB RAM`, `0.1 CPU`), supervising `outbox-relay`, combined `celery worker + beat --pool=solo`, and single-worker `uvicorn` on `${PORT:-10000}`.
  2. `tomato-live-db` — Free Render PostgreSQL (durable source of truth; expires after 30 days).
  3. `tomato-live-redis` — Free Render Key Value / Valkey (~`25 MB RAM`, `50` max connections, `noeviction`, private networking only).
- **Mandatory Evaluation Settings**: `ENABLE_EVAL_ENDPOINTS=true`, `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`, auto-generated `JWT_SECRET`, and `GEMINI_API_KEY` set manually in the Render Dashboard (`sync: false`).
- **Performance Optimizations (512 MB / Free Tier)**: Thread-local pooled `worker_runtime` (eliminating per-task `NullPool` churn), shared 1-connection `TrackingHub` (`PSUBSCRIBE` multiplexer for all SSE clients), reconciliation queue-storm backpressure (`NOT EXISTS` + `LLEN >= 50` guard), 5s TTL surge & auth caches, single-RTT Lua GPS ingestion, batched outbox updates, partial indexes (`0002_perf_indexes`), and cached `genai.Client`.
  - **Local `512 MB / 1.0 CPU` (`100 riders / 300 orders / 120s`, `+45s` drain, `10` SSE)**: Deliveries **6.25×** (`28 → 175`), avg dispatch latency **1.80× faster** (`87.9s → 48.89s`), outbox duplicates **-79.2%** (`1,823 → 379`), HTTP errors **`0`**, invariant violations **`0`**.
  - **Live Render (`0.1 CPU` Free Tier)**: Gemini AI **`5/5` `llm_tool_calling`** (`5/5` grounded, unauth `403`); Stage A (`10/15/30s`) **`0` errors**, GPS ingest **`910 → 723.6 ms` avg** (`2.6 s` single-order offer probe); Stage B (`30/45/60s`) hit Render's `0.1 CPU` cap (`494` edge `502`s, `1` timeout, `0` invariant violations). Escalation stopped safely; max sustainable live free-tier rate is **~10 riders / 15 orders per 30s**.
- **Full guide & measured free-tier limits**: [docs/RENDER_DEPLOYMENT.md](docs/RENDER_DEPLOYMENT.md).

### Separate Process Commands (Production / Multi-Service)
1. **Migrate**: `alembic upgrade head`
2. **API**: `uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000} --proxy-headers --timeout-keep-alive 75`
3. **Worker**: `celery -A app.workers.celery_app:celery_app worker --loglevel=info -Q dispatch,maintenance --concurrency=4`
4. **Scheduler**: `celery -A app.workers.celery_app:celery_app beat --loglevel=info`
5. **Outbox Relay**: `python -m app.workers.outbox_tasks`

## Quick API Lifecycle (curl)

```bash
# 1. Create evaluator actors
curl -s -X POST http://localhost:8000/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":19.9975,"lng":73.7898},"rider_capacity":2}'

# 2. Create order (idempotent)
curl -s -X POST http://localhost:8000/api/orders \
  -H "Authorization: Bearer <CUSTOMER_JWT>" \
  -H "Idempotency-Key: order-001" \
  -H "Content-Type: application/json" \
  -d '{"restaurant_id":"<REST_ID>","items":[{"name":"Pizza","quantity":2,"unit_price":225}],"delivery_location":{"lat":20.001,"lng":73.792},"total":450}'

# 3. Send signed payment webhook
python scripts/mock_payment.py --base-url http://localhost:8000 --order-id <ORDER_ID> --amount 450

# 4. Accept & mark READY
curl -s -X POST http://localhost:8000/api/orders/<ORDER_ID>/status \
  -H "Authorization: Bearer <RESTAURANT_JWT>" -H "Content-Type: application/json" -d '{"status":"ACCEPTED"}'
curl -s -X POST http://localhost:8000/api/orders/<ORDER_ID>/status \
  -H "Authorization: Bearer <RESTAURANT_JWT>" -H "Content-Type: application/json" -d '{"status":"READY"}'

# 5. Poll rider offers & accept
curl -s http://localhost:8000/api/riders/<RIDER_ID>/offers -H "Authorization: Bearer <RIDER_JWT>"
curl -s -X POST http://localhost:8000/api/riders/<RIDER_ID>/offers/<OFFER_ID>/accept -H "Authorization: Bearer <RIDER_JWT>"

# 6. Stream live SSE tracking
curl -N http://localhost:8000/api/orders/<ORDER_ID>/track -H "Authorization: Bearer <CUSTOMER_JWT>"

# 7. Ask grounded AI support
curl -s -X POST http://localhost:8000/api/support/ask \
  -H "Authorization: Bearer <CUSTOMER_JWT>" -H "Content-Type: application/json" \
  -d '{"order_id":"<ORDER_ID>","question":"Where is my order?"}'
```

## Testing & Simulation

```bash
# Run unit, contract, integration, and concurrency tests
pytest --cov=app --cov-report=term-missing

# 20-step smoke test against running stack
python scripts/smoke_test.py --base-url http://localhost:8000

# Default simulator (100 riders, 200 orders)
python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 200 --duration 120

# Evaluator stress profile (100 riders, 300 orders + race/replay/forgery checks)
python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 300 --duration 120 \
  --race-accept --duplicate-orders --duplicate-webhooks --forged-webhooks
```

## Known Limitations

- Fallback ETA uses Haversine distance × road multiplier (`1.25`) and smoothed rider speed; it is not live traffic-aware routing.
- Redis GEO uses EPSG:3857 Web Mercator bounds (`[-85.05112878, 85.05112878]` latitude), appropriate for city-scale operations.
- Mock refund-required status (`REFUND_REQUIRED`) records paid cancellations without calling an external payment refund gateway.
- `ENABLE_EVAL_ENDPOINTS=true` is enabled for the evaluation deployment and **must be set to `false`** in normal production.
- No frontend is included in this submission to prioritize backend correctness, concurrency safety, and documentation.
