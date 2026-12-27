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
- **SSE connection limit**: Each live SSE subscriber holds 1 Redis Pub/Sub connection. Keep concurrent SSE tests reasonable under the 50-connection free Key Value ceiling.
- **Compute limit (0.1 CPU / 512 MB RAM)**: Latency spikes and slower burst throughput are expected under heavy concurrent load (e.g., 100 riders + 300 orders/120s). See actual measured benchmarks below.

## Measured Local Benchmark Results (Render Free-Tier Mirror)

Tested against `Dockerfile.render` with `tr-redis` capped at `--maxmemory 25mb --maxmemory-policy noeviction --maxclients 50` and `tr-api` capped at `--memory=512m --memory-swap=512m`:

| Check | Limits | Measured Result |
|---|---|---|
| Single-process bootstrap + Alembic + startup recovery | `512 MB / 0.1 CPU` | ~40s pre-launch (cut from ~90s), `200 OK` on `/health/ready` |
| Idle settled stack (API + Outbox + Celery/Beat solo) | `512 MB / 0.1 CPU` | **`278.6 MiB / 512 MiB`**, Redis **`8/50` conns**, **`1013 KiB / 25 MiB`** |
| 20-step end-to-end smoke test | `512 MB / 0.1 CPU` | **20/20 PASSED** (`38s`) |
| 100-rider / 300-order burst | `512 MB / 0.1 CPU` | **Bottlenecked by CPU** (`10.36%` pegged = 100% of `0.1 CPU`): `POST /api/eval/actors` exceeded 20s timeout |
| 100-rider / 300-order / 120s + 45s drain (+10 SSE, race/replay/forgery) | `512 MB / 1.0 CPU` | **300/300 created, paid, accepted, READY**; **0 double assignments**, **0 double pending offers**, **0 capacity violations** (DB-verified); 15/15 duplicate order replays OK, 15/15 duplicate webhook replays OK, 12/12 forged webhooks rejected, 50 SSE events; peak RAM **`314.9 MiB / 512 MiB`**, peak Redis **`31/50` conns / `4.27 MiB / 25 MiB`**. Only **29/300 delivered** within 165s due to single-threaded `--pool=solo` + per-task `NullPool` overhead (`dispatch p50: 28.3s, p95: 194.7s`). |

### Honest Assessment
- **Memory (`512 MB RAM`) & Redis (`25 MB / 50 conn`)**: **Sufficient** with comfortable headroom under 100 riders + 300 orders.
- **CPU (`0.1 CPU`) & `--pool=solo`**: **Not sufficient for the full 100-rider / 300-order / 120s burst** without high latencies; suitable for smoke testing, demo walkthroughs, and modest evaluation rates. For sustained high-concurrency bursts, upgrade CPU (e.g., paid Starter/Standard instance + higher Celery concurrency) when budget permits.
