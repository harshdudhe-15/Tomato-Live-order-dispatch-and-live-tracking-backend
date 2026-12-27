# Deploying Tomato Live on Render (Free Tier — ₹0 / month)

This guide deploys **Tomato Live** using the included [render.yaml](file:///d:/Harsh%20codes/Tomato%20Live%20Project/render.yaml) Blueprint with **only free-tier resources**:

| Render Resource | Type | Plan | Region | Role |
|---|---|---|---|---|
| `tomato-live-api` | Docker Web Service (`Dockerfile.render`) | `free` (512 MB RAM, 0.1 CPU) | `singapore` | Runs FastAPI/Uvicorn + Outbox Relay + combined Celery worker & Beat (`--pool=solo`) |
| `tomato-live-db` | Render PostgreSQL | `free` | `singapore` | Authoritative durable DB (orders, payments, offers, assignments, outbox) |
| `tomato-live-redis` | Render Key Value (Valkey/Redis-compatible) | `free` (~25 MB RAM, 50 conn max) | `singapore` | GEO index, presence, Pub/Sub, Streams, rate limiting, Celery broker (`noeviction`) |

> **Why single-container supervision?** Render's free tier does not include separately billed Background Workers or Cron Jobs. `scripts/start-render.sh` runs **3 Python processes** inside the free Docker Web Service (`outbox-relay`, combined `celery worker + beat --pool=solo`, and single-worker `uvicorn`), keeping dispatch strictly asynchronous and queue-driven while staying within 512 MB RAM.

---

## Step-by-Step Blueprint Deployment (Dashboard)

1. Sign in to [https://dashboard.render.com](https://dashboard.render.com).
2. Click **New +** → **Blueprint**.
3. Connect your GitHub account and select repository:
   `https://github.com/harshdudhe-15/Tomato-Live-order-dispatch-and-live-tracking-backend`
4. Set **Branch** to `main`. Render automatically detects `render.yaml`.
5. Confirm every resource shows the **Free** plan (`$0/month`) in **Singapore**:
   - `tomato-live-api` — Free
   - `tomato-live-db` — Free
   - `tomato-live-redis` — Free
6. When prompted for unsynced env vars (`sync: false`), enter your **`GEMINI_API_KEY`** (leave blank only if relying on `deterministic_fallback`).
7. Click **Apply**. Render provisions PostgreSQL, Key Value, builds `Dockerfile.render`, runs `alembic upgrade head`, runs startup recovery (`scripts/recover_on_startup.py`), and starts all 3 processes.
8. Wait until the `tomato-live-api` status shows **Live** and health check `/health/ready` returns `200 OK`.
9. Copy your generated HTTPS URL: `https://<your-service>.onrender.com`.

## Verify the Deployment

```bash
# Readiness check (verifies PostgreSQL + Redis)
curl -f https://<your-service>.onrender.com/health/ready

# Swagger OpenAPI docs
# Open https://<your-service>.onrender.com/docs

# 20-step end-to-end smoke test
python scripts/smoke_test.py \
  --base-url https://<your-service>.onrender.com \
  --webhook-secret whsec_aiopen_r2_test

# Stress test (start gently on 0.1 CPU, then run full evaluator profile)
python scripts/simulator.py \
  --base-url https://<your-service>.onrender.com \
  --riders 100 \
  --orders 300 \
  --duration 120 \
  --drain-seconds 120 \
  --race-accept \
  --duplicate-orders \
  --duplicate-webhooks \
  --forged-webhooks
```

## Mandatory Evaluator Environment Variables

Pre-configured in `render.yaml`:
- `ENABLE_EVAL_ENDPOINTS=true` (set to `false` for non-assessment production!)
- `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
- `OFFER_TTL_SECONDS=30`
- `RIDER_OFFLINE_SECONDS=60`
- `JWT_SECRET` — auto-generated (`generateValue: true`)
- `GEMINI_MODEL=gemini-3.5-flash-lite` (verified live with native function calling; `gemini-2.5-flash` is deprecated for new users)

## Free-Tier Limitations (Honest Notes)

- **Spin-down / cold start**: Free web services sleep after **15 minutes without inbound HTTP traffic**. While asleep, Celery Beat and the outbox relay are paused. On the next incoming request, Render boots the container (~30–60s) and `scripts/recover_on_startup.py` immediately expires overdue offers, repairs drifted capacity counters, rebuilds `rider:active_orders:*`, and re-queues waiting `READY` orders.
- **Database expiry**: Free Render PostgreSQL expires after **30 days** (re-create or upgrade before expiration if long-term storage is needed).
- **Non-durable Key Value**: Free Key Value (~25 MB RAM, 50 max connections) has **no persistence across restarts**. PostgreSQL remains the durable source of truth; riders simply re-register online on their next 5s GPS ping, and SSE clients reconnect with a fresh snapshot.
- **SSE connection scaling**: All live SSE subscribers share **1** Redis `PSUBSCRIBE` socket via `TrackingHub` (`app/services/tracking_service.py`) with bounded per-client queues (`maxsize=32`), keeping Redis usage well under the 50-connection free Key Value ceiling.
- **Compute limit (0.1 CPU / 512 MB RAM)**: Latency spikes and slower burst throughput are expected under heavy concurrent load (e.g., 100 riders + 300 orders/120s). See actual measured benchmarks below.

## Performance Optimizations Implemented

- **Persistent Worker Runtime (`app/db/worker_runtime.py`)**: Replaces per-task `NullPool` engine creation + `asyncio.run()` loop teardown with thread-local, fork-safe pooled `AsyncEngine` (`pool_size=2, max_overflow=2`) and pooled Redis (`max_connections=2`).
- **Single-Connection SSE Fan-Out (`TrackingHub` in `app/services/tracking_service.py`)**: Multiplexes all concurrent SSE streams over **1** Redis `PSUBSCRIBE` socket instead of `N` dedicated pubsub sockets (eliminating Redis `maxclients=50` exhaustion under load).
- **Reconciliation Queue-Storm Elimination (`app/services/dispatch_service.py`, `app/services/order_service.py`)**: Adds a 15s initial `next_dispatch_at` grace window on `READY`, excludes orders with unpublished `ORDER_READY` outbox events via `NOT EXISTS`, adds `LLEN celery:dispatch >= 50` backpressure, and replaces N+1 offer/surge queries with single bulk queries.
- **Surge Caching & Scalar Projections (`app/services/surge_service.py`)**: 5s TTL in-process + Redis cache (`cache:surge_zones`) and scalar column projections.
- **Auth Query Consolidation & TTL Cache (`app/api/dependencies.py`)**: Merges 2 sequential SELECTs into 1 `LEFT JOIN` plus a bounded 5s in-process TTL cache (`AUTH_ACTOR_CACHE_TTL_SECONDS=5.0`, `0` disables).
- **Single-RTT Location Ingestion (`app/services/location_service.py`)**: Folds `SMEMBERS rider:active_orders:{rid}` into `INGEST_LOCATION_LUA` so idle rider GPS pings execute **1 Redis RTT and 0 PostgreSQL queries**.
- **Batched Outbox Publishing (`app/services/outbox_service.py`, `app/workers/outbox_tasks.py`)**: Single bulk `UPDATE ... WHERE id IN (...)` per batch with adaptive polling (`0.25s` burst → `1.0s` base → `1.5s` idle).
- **Partial Database Indexes (`migrations/versions/0002_perf_indexes.py`)**: Adds `ix_orders_ready_unassigned_next_dispatch` and `ix_riders_active_online`.
- **Bulk Capacity Reconciliation (`app/services/dispatch_service.py`)**: Replaces 4 queries/rider with 3 grouped queries to detect drift; only locks mismatched riders.
- **AI Client Reuse (`app/ai/agent.py`)**: Caches `genai.Client` per API key to reuse HTTPS/TLS connections while preserving `gemini-3.5-flash-lite` + `google-genai==1.75.0`.

## Measured Local Before-vs-After Benchmark Results (Render Free-Tier Mirror)

Tested against `Dockerfile.render` with Redis capped at `--maxmemory 25mb --maxmemory-policy noeviction --maxclients 50` and API container capped at `--memory=512m` (`100 riders / 300 orders / 120s`, `+45s` drain, `10` SSE subscribers):

| Metric (`512 MB / 1.0 CPU`) | Baseline (`NullPool` + per-SSE socket) | Optimized (`solo=1` + `TrackingHub` + queue fix) | Change |
|---|---:|---:|---:|
| Orders Created / Paid / Accepted / Ready | `300 / 300 / 300 / 300` | `300 / 300 / 300 / 300` | `100%` |
| Orders Assigned | `~28` | **`193`** | **~6.9×** |
| Orders Delivered | **`28`** | **`175`** | **6.25×** |
| Unexpected HTTP Errors (`503` / `502` / `5xx` / timeouts) | `1` (`503`) | **`0` (`0 / 0 / 0 / 0`)** | **-100%** |
| Double Assignments / Double Pending / Capacity Violations | `0 / 0 / 0` | **`0 / 0 / 0`** | **Perfect** |
| Avg Dispatch Latency (`READY → accepted`) | `87.9 s` | **`48.89 s`** | **1.80× faster** |
| P95 Dispatch Latency (`READY → accepted`) | `194.7 s` | **`110.63 s`** | **1.76× faster** |
| Server-Side `READY → first offer` (DB clock) | — (`86.11 s` pre-fix) | **`29.69 s` avg / `23.20 s` p50** (`266/300` offered) | **2.9× faster** |
| Outbox `ORDER_READY` Publish Delay | `1.19 s` avg | **`0.774 s` avg / `1.586 s` p95** | **1.54× faster** |
| Duplicate `ORDER_READY` Outbox Events | `1,823` (queue storm) | **`379`** (for 300 orders + 72 expired redispatches) | **-79.2%** |
| Avg API Latency | `8,392 ms` | **`6,917 ms`** (under 6.25× more assign/pickup/deliver calls) | **-17.6%** |
| Peak Container RAM | `314.9 MiB / 512 MiB` | **`301.0 MiB / 512 MiB`** | **-13.9 MiB** |
| Peak Redis Connections | `31 / 50` | **`27 / 50`** (only **1** socket for all SSE!) | **-4 conns** |
| Peak Redis Memory | `4.27 MiB / 25 MiB` | **`2.75 MiB / 25 MiB`** | **-35.6%** |

> **Why `--pool=solo` over `--pool=threads`?** Benchmarking `CELERY_POOL=threads --concurrency=2` on Celery 5.5 + Redis stalled worker throughput (~23 offers in 165s) and hit Redis `maxclients=50` alongside per-client pubsub. Switching back to `--pool=solo --concurrency=1` executed `dispatch_order_task` in **`16–20 ms`** each (`60+ tasks/sec` uncontested) and cut memory/connection usage.

> **Strict local `0.1 CPU` cold-boot note**: Under hard local Linux CFS throttling (`--cpus=0.1`, no startup burst), booting 3 Python processes concurrently remained in import/startup past 3.5 minutes (`177.6 MiB` RSS). Redis-loss restart recovery (`FLUSHALL` + container recreate) verified **0** double assignments, **0** double pending offers, **0** capacity violations, and **300/300** orders offered.

### Live Render Verification Results (Post-Optimization `f476b15`)

- **GitHub Actions CI**: `success` (`run 52131442488`).
- **Gemini AI Live Check (`gemini-3.5-flash-lite`, `google-genai==1.75.0`)**: **`5/5` (`100%`) `llm_tool_calling`** (up from `4/5` before `genai.Client` caching), `5/5` grounded, prompt-injection blocked, unauthorized access `HTTP 403`.
- **Stage A (`10 riders / 15 orders / 30s`, `+45s` drain, `3` SSE)**: **`0` HTTP errors** (`0` 502 / 5xx / 429 / timeouts), `0` double assignments, `0` capacity violations; `location_ingest_latency_ms` improved **`910 ms → 723.6 ms` avg (`504 → 423.2 ms` p50, `4029 → 2562.5 ms` p95)**; `dispatch_offer_to_accept_s` avg `1.13 s` (`p50 0.81 s`); targeted single-order probe observed **`2.6 s`** `READY → offer` on live Render. Note: the 8 offers picked up by Stage A riders were older leftover `READY` orders near the same coordinates (anti-starvation age priority worked as designed).
- **Stage B (`30 riders / 45 orders / 60s`, `+45s` drain, `5` SSE)**: Saturated Render's **`0.1 CPU`** free-tier cap — **`494` Render edge `502` responses + `1` `ReadTimeout`**, `0` HTTP 429s, `0` double assignments, `0` capacity violations; `location_ingest_latency_ms` averaged **`2,678 ms`** (vs `5,438 ms` baseline while responding). Per safety policy, **escalation stopped here** — Stage C (`50/100`) and Stage D (`100/300`) were **not** executed against the live free-tier instance.
- **Maximum Sustainable Live Workload (Render Free Tier)**: **~10 riders / 15 orders per 30s** (`~2 req/s` GPS + light order lifecycle) cleanly with zero errors.

### Honest Assessment
- **Memory (`512 MB RAM`) & Redis (`25 MB / 50 conn`)**: **Sufficient** with comfortable headroom under 100 riders + 300 orders thanks to `TrackingHub`, `worker_runtime`, and `REDIS_MAX_CONNECTIONS=16`.
- **CPU (`0.1 CPU`)**: **Not sufficient for the 30-rider/45-order or 100-rider/300-order bursts** without Render edge `502`s and elevated latency; suitable for smoke testing, live demos, AI support checks, and small evaluation rates. Upgrading CPU when budget permits removes the remaining single-core saturation bottleneck.
