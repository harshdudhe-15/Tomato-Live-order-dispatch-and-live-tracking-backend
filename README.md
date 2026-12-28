# Tomato Live — Order Dispatch & Live Tracking Backend

Modular-monolith backend simulating a city-scale food delivery platform (~50,000 orders/day target design) with asynchronous queue-driven dispatch, Redis GEO rider tracking, PostgreSQL-enforced concurrency safety, HMAC-signed payment webhooks, real-time SSE tracking with dynamic ETA, grounded Gemini AI customer support, route-aware batching, surge-aware assignment, and distributed rate limiting.

## Live Deployment & Submission Links (Render Free Tier — ₹0/month)

- **GitHub Repository**: https://github.com/harshdudhe-15/Tomato-Live-order-dispatch-and-live-tracking-backend
- **Public Backend URL**: https://tomato-live-api-ykk0.onrender.com
- **Swagger UI**: https://tomato-live-api-ykk0.onrender.com/docs
- **OpenAPI JSON**: https://tomato-live-api-ykk0.onrender.com/openapi.json
- **Readiness Probe**: https://tomato-live-api-ykk0.onrender.com/health/ready
- **Liveness Probe**: https://tomato-live-api-ykk0.onrender.com/health/live
- **Evaluator Quick-Start**: [EVALUATOR_GUIDE.md](EVALUATOR_GUIDE.md)
- **5-Minute Demo Script**: [docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md)
- **Render Free-Tier Guide**: [docs/RENDER_DEPLOYMENT.md](docs/RENDER_DEPLOYMENT.md)
- **Redis OOM Recovery Runbook**: [docs/PHASE4_REDIS_RECOVERY.md](docs/PHASE4_REDIS_RECOVERY.md)

## Problem Statement

Design and implement an AccioJob Round 2 backend where customers place idempotent orders, payment providers confirm payments via signed webhooks, restaurants accept paid orders and mark them `READY`, the nearest eligible rider receives an offer asynchronously (30 s TTL, automatic redispatch on expiry/offline, zero double assignments or capacity violations), customers track live location and ETA over SSE, and AI support answers order questions strictly grounded in authorized backend tools.

## Technology Stack

- **API & Runtime**: Python 3.12, FastAPI `0.115.12`, Uvicorn `0.34.0`, Pydantic v2, Pydantic Settings
- **Database**: PostgreSQL 16, SQLAlchemy 2.0 (async), `asyncpg`, Alembic (`0001_initial_schema` → `0002_perf_indexes`)
- **Geospatial, Queue & Realtime**: Redis 7+ (GEO, Presence TTL, Pub/Sub, Streams, Lua rate limiter), Celery `5.5.1`, Celery Beat
- **Security**: PyJWT (`HS256`), Argon2 (`argon2-cffi`) + bcrypt verification compatibility, raw-body HMAC-SHA256 webhooks
- **AI Support**: Gemini API via `google-genai==1.75.0` (`gemini-3.5-flash-lite`) with native function calling + deterministic fallback
- **Testing & Ops**: Pytest, pytest-asyncio, HTTPX, Ruff, Docker, Docker Compose, GitHub Actions, Render Blueprint (`render.yaml`)

## Architecture

```mermaid
flowchart LR
    Client["Customers / Restaurants / Riders / Evaluator"] --> API["FastAPI API (Uvicorn)"]
    API --> PG["PostgreSQL 16 (Authoritative Source of Truth)"]
    API --> Redis["Redis 7+ (GEO, Presence, Pub/Sub, Streams, Rate Limit)"]
    API --> Hub["TrackingHub (1 shared PSUBSCRIBE socket for all SSE)"]
    Relay["Outbox Relay (1s poll, SKIP LOCKED)"] --> PG
    Relay --> Broker["Redis Celery Broker"]
    Broker --> Worker["Celery Dispatch & Maintenance Worker"]
    Beat["Celery Beat Scheduler"] --> Broker
    Worker --> PG
    Worker --> Redis
    API --> Gemini["Gemini API (Native Function Calling)"]
```

## Repository Structure

```text
app/
  main.py                  # FastAPI app factory, middleware, routers
  api/dependencies.py      # JWT auth, single-JOIN actor lookup + 5s TTL cache, RBAC
  api/routes/              # auth, orders, riders, payments, tracking, support, admin, eval, health
  core/                    # config, security, errors, logging, metrics, Lua rate_limit
  db/                      # session, base, redis, thread-local pooled worker_runtime
  models/entities.py       # SQLAlchemy ORM models, CHECK constraints, partial unique indexes
  schemas/                 # Pydantic v2 request/response contracts & alias validation
  services/                # order, dispatch, location, payment, tracking (TrackingHub), eta, batching, surge, outbox
  ai/                      # Gemini agent, single-order-scoped tools, prompts, delay_classifier
  workers/                 # celery_app, dispatch_tasks, maintenance_tasks, outbox_tasks
migrations/                # Alembic migrations (0001_initial_schema, 0002_perf_indexes)
scripts/                   # smoke_test.py, simulator.py, mock_payment.py, benchmark.py, start-render.sh, recover_on_startup.py
tests/                     # unit/, contract/, integration/, concurrency/
docs/                      # architecture, api-contract, concurrency, deployment, testing, evaluation-mapping, walkthrough, RENDER_DEPLOYMENT, DEMO_SCRIPT
EVALUATOR_GUIDE.md         # Copy-pasteable evaluator quick-start
```

## Order Lifecycle & Asynchronous Dispatch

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
    API->>PG: TX: lock Order, status=READY, next_dispatch_at=+15s, insert OutboxEvent(ORDER_READY)
    API-->>Rest: 200 OK (no synchronous dispatch)
    Relay->>PG: Claim batch (FOR UPDATE SKIP LOCKED)
    Relay->>W: Enqueue dispatch_order_task(order_id)
    W->>R: GEOSEARCH geo:riders + presence filter
    W->>PG: TX: lock Order -> Rider, reserved_load += 1, insert RiderOffer(30s)
    Rider->>API: GET /api/riders/{id}/offers
    API-->>Rider: Valid non-expired PENDING offers only
    Rider->>API: POST /api/riders/{id}/offers/{offerId}/accept
    API->>PG: TX: lock Order -> Rider -> Offer, check expires_at > clock_timestamp(), reserved->active, insert Assignment
    API-->>Rider: 200 OK (order_status remains READY)
```

## Core Technical Guarantees

- **Concurrency & Assignment Invariants**: Global lock ordering (`Order -> Rider -> Offer -> Assignment`), PostgreSQL partial unique indexes (`one active assignment/order`, `one PENDING offer/order`), `CHECK (active_load >= 0 AND reserved_load >= 0 AND active_load + reserved_load <= capacity)`, DB-clock expiry validation even before cleanup sweeps run, and exact-once capacity release. Details: [docs/concurrency.md](docs/concurrency.md).
- **Redis Geospatial Tracking (M3)**: Atomic Lua script (`INGEST_LOCATION_LUA`) updates `geo:riders`, `rider:location:{id}`, 60 s `rider:presence:{id}`, `riders:last_seen`, and reads `rider:active_orders:{id}` in **1 Redis RTT and 0 PostgreSQL queries** for idle pings. Older client timestamps are rejected; stale eviction uses race-safe Lua.
- **SSE & Dynamic ETA (M5)**: `TrackingHub` multiplexes all concurrent SSE clients over **1 shared Redis `PSUBSCRIBE` socket** with bounded queues (`maxsize=32`), releases DB connections before streaming, supports `Last-Event-ID` replay from bounded Redis Streams, and supports short-lived order-scoped EventSource tokens. ETA uses Haversine × `1.25` road multiplier, smoothed rider speed, pickup handling, batched stops, and bounded surge adjustments (`0` when delivered, `null` when cancelled).
- **Payment Webhook Verification (M6)**: Raw-body `HMAC-SHA256(secret, "<ts>.<raw_body>")` with constant-time compare, ±300 s timestamp check, `event_id` + `payload_hash` replay protection (`duplicate: true` or `409` on conflict), amount check, late-payment-on-cancelled handling, and no auto-acceptance.
- **AI Support & Delay Classification (M7)**: Native Gemini function calling across 7 authorized single-order-scoped read-only tools, prompt-injection defense, response grounding validation, automatic `deterministic_fallback` on provider errors/timeouts, and 11-category operational delay classification.
- **Bonus Features**: Route-aware 2-order batching (**B1**), grid-cell surge-aware radius & anti-starvation priority (**B2**), and atomic Lua sliding-window distributed rate limiting (**B3**).

## Local Installation & Docker Compose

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

Endpoints: API `http://localhost:8000` | Swagger `http://localhost:8000/docs` | Readiness `http://localhost:8000/health/ready`.

### Separate Process Commands (Multi-Service Production)
1. `alembic upgrade head`
2. `uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000} --proxy-headers --timeout-keep-alive 75`
3. `celery -A app.workers.celery_app:celery_app worker --loglevel=info -Q dispatch,maintenance --concurrency=4`
4. `celery -A app.workers.celery_app:celery_app beat --loglevel=info`
5. `python -m app.workers.outbox_tasks`

## Key Environment Variables

| Variable | Default / Example | Purpose |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://...` | PostgreSQL connection (auto-normalized for asyncpg) |
| `REDIS_URL` / `CELERY_BROKER_URL` | `redis://...` | Redis GEO/PubSub/rate-limit & Celery broker |
| `JWT_SECRET` | *(strong random)* | HS256 JWT signing secret |
| `AUTH_ACTOR_CACHE_TTL_SECONDS` | `5.0` | Bounded actor lookup cache TTL (`0` disables) |
| `ENABLE_EVAL_ENDPOINTS` | `true` (eval) / `false` (prod) | Enables `POST /api/eval/actors` |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 webhook verification secret |
| `DISPATCH_RADIUS_KM` / `OFFER_TTL_SECONDS` | `5.0` / `30` | Candidate search radius and offer expiry |
| `RIDER_OFFLINE_SECONDS` | `60` | Silence threshold before rider goes offline |
| `GEMINI_API_KEY` / `GEMINI_MODEL` | *(secret)* / `gemini-3.5-flash-lite` | Gemini AI tool-calling configuration |
| `ENABLE_BATCHING` / `ENABLE_SURGE` / `ENABLE_RATE_LIMITING` | `true` | Bonus feature toggles |

Full templates: [.env.example](.env.example), [.env.render.example](.env.render.example).

## API Contract & Evaluator Testing

All mandatory endpoints are implemented with **no `/v1` prefix**: `POST /api/eval/actors`, `POST /api/orders`, `POST /api/orders/{id}/status`, `POST /api/riders/{id}/location`, `GET /api/riders/{id}/offers`, `POST /api/riders/{id}/offers/{offerId}/accept`, `POST /api/payments/webhook`, `GET /api/orders/{id}`, `GET /api/orders/{id}/track`, `POST /api/support/ask`, `GET /docs`. See [EVALUATOR_GUIDE.md](EVALUATOR_GUIDE.md) and [docs/api-contract.md](docs/api-contract.md) for complete curl examples.

```bash
# Smoke test
python scripts/smoke_test.py --base-url https://tomato-live-api-ykk0.onrender.com --webhook-secret whsec_aiopen_r2_test

# Simulator (default 100 riders / 200 orders on local stack)
python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 200 --duration 120

# Stress profile with race/replay/forgery checks
python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 300 --duration 120 \
  --race-accept --duplicate-orders --duplicate-webhooks --forged-webhooks
```

## Verified Results & Benchmarks

### Automated Verification (Local, Real PostgreSQL 16 + Redis 7)
- **Ruff Lint**: `All checks passed!`
- **Pytest Suite**: **`31 passed, 0 failed`** (`36.10 s`, **`59%` coverage**) — unit, evaluator contract, integration, and concurrency tests.
- **Local Docker Smoke Test** (`Dockerfile.render`): **`20/20 PASSED`**.
- **GitHub Actions CI**: **PASS** ([run 52131442488](https://github.com/harshdudhe-15/Tomato-Live-order-dispatch-and-live-tracking-backend/actions/runs/52131442488) on `f476b15`).

### Local Constrained Before-vs-After Benchmark (`512 MB RAM / 1.0 CPU`, Redis `25 MB / 50 conns`, `100 riders / 300 orders / 120 s`, `+45 s` drain, `10` SSE)

| Metric | Baseline (`NullPool` + per-SSE socket) | Optimized (`solo=1`, `TrackingHub`, queue fix) |
|---|---:|---:|
| Orders Created / Paid / Accepted / Ready | `300 / 300 / 300 / 300` | `300 / 300 / 300 / 300` |
| Orders Assigned / Delivered | `~28 / 28` | **`193 / 175`** (**6.25×**) |
| Avg Dispatch Latency (`READY → accepted`) | `87.9 s` (p95 `194.7 s`) | **`48.89 s`** (p95 **`110.63 s`**) |
| Outbox `ORDER_READY` Events / Delay | `1,823` (queue storm) / `1.19 s` | **`379`** (**-79.2%**) / **`0.774 s`** |
| Avg API Latency | `8,392 ms` | **`6,917 ms`** (under 6.25× more delivery traffic) |
| HTTP Errors (`502` / `5xx` / `429` / timeout) | `1` (`503`) | **`0 / 0 / 0 / 0`** |
| Double Assignments / Capacity Violations | `0 / 0` | **`0 / 0`** |
| Peak RAM / Redis Clients / Redis Memory | `314.9 MiB` / `31/50` / `4.27 MiB` | **`301.0 MiB` / `27/50` / `2.75 MiB`** |

### Live Render Free-Tier Results (`https://tomato-live-api-ykk0.onrender.com`, `0.1 CPU / 512 MB`)

| Check | Result | Notes |
|---|---|---|
| Health, Readiness, Liveness, `/docs`, `/openapi.json` | **PASS** | All `200 OK`; `21` OpenAPI paths, `0` missing evaluator endpoints |
| Gemini AI Support (`gemini-3.5-flash-lite`) | **PASS** | Post-optimization: `5/5` `llm_tool_calling` (warm) and `4/5` `llm_tool_calling` + `1/5` cold-start `deterministic_fallback`; `5/5` grounded, prompt-injection blocked, unauth `403` |
| Historical Pre-Optimization Live Suites (`640c427`) | `20/20` smoke, `32/32` QA | Included parallel accept, SSE ETA updates, 30 s offer expiry + redispatch |
| Fresh Isolated QA/Concurrency Run (`16:04 UTC`, Hyderabad) | **`19/22` PASS** | All 19 auth, RBAC, IDOR, 10× idempotency, webhook security, and paid-cancel checks passed; **3 dispatch/expiry checks failed** (`QUEUED_FOR_DISPATCH`, `offers=0` on fresh Chennai/Kolkata probes too) — requires Render dashboard worker log inspection |
| Stage A (`10/15/30 s + 45 s drain`, `3` SSE, post-`f476b15`) | **`0` errors** | GPS ingest improved `910 → 723.6 ms` avg; `0` violations |
| Stage B (`30/45/60 s + 45 s drain`, `5` SSE, post-`f476b15`) | **CPU-LIMITED** | Hit Render `0.1 CPU` cap (`494` edge `502`s, `1` timeout, `0` invariant violations); recovered to `200 OK` |
| Stage C (`50/100`) & Stage D (`100/300`) Live | **NOT RUN** | Stopped escalation after Stage B saturated `0.1 CPU` |

## Known Limitations & Unverified Targets

- **Mandatory live `100 riders / 300 orders` target & `50,000 orders/day` capacity are NOT verified live** on Render Free Tier (`0.1 CPU`). Do not extrapolate small-load or local single-core numbers as production capacity proof.
- **Render Free-Tier Constraints**: 15-min idle spin-down (~25–60 s cold start), 30-day PostgreSQL expiry, non-durable Key Value (~25 MB / 50 conns), and shared `0.1 CPU` across 3 Python processes.
- **5-second Auth Cache Trade-Off**: `AUTH_ACTOR_CACHE_TTL_SECONDS=5.0` may allow up to 5 s after an out-of-band DB deactivation/role change; JWT validation and resource ownership are always enforced per request.
- **ETA & Mock Payments**: Haversine fallback ETA is not live traffic-aware routing; `REFUND_REQUIRED` does not invoke an external refund gateway; `ENABLE_EVAL_ENDPOINTS=true` must be disabled in normal production.

## Future Scalability Recommendations

1. Separate API, Celery Worker, Celery Beat, and Outbox Relay into independent auto-scaled services with ≥1–2 vCPU per worker.
2. Add PgBouncer / managed Postgres read replicas and increase Celery concurrency (`--concurrency=4+`) with multi-replica horizontally scaled API pods behind a load balancer.
3. Add a dedicated worker/outbox health check endpoint (alerting on outbox lag or `celery:dispatch` queue depth) so orchestrators detect stalled background workers even when Postgres/Redis ping healthy.
4. Integrate a traffic-aware routing provider with circuit-breaking fallback to the current deterministic Haversine estimator.
5. Periodically archive terminal `outbox_events`, `webhook_events`, and `idempotency_records`.
