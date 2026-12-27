# Deployment Guide (Railway / Container Platforms)

Tomato Live runs from a single repository with shared PostgreSQL and Redis instances across 4 long-running services.

## 1. Provision Infrastructure

Create:
- **PostgreSQL 16+** service (copy connection string and change scheme to `postgresql+asyncpg://`).
- **Redis 7+** service (with persistence enabled where supported).

## 2. Shared Environment Variables

Configure on **every** service:

```env
APP_ENV=production
DATABASE_URL=postgresql+asyncpg://<user>:<pass>@<host>:<port>/<db>
REDIS_URL=redis://<host>:<port>/0
CELERY_BROKER_URL=redis://<host>:<port>/1
CELERY_RESULT_BACKEND=redis://<host>:<port>/2
JWT_SECRET=<cryptographically-random-string-at-least-32-chars>
ENABLE_EVAL_ENDPOINTS=true
PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test
AI_PROVIDER=gemini
GEMINI_API_KEY=<your-gemini-api-key>
GEMINI_MODEL=gemini-3.5-flash-lite
```

> **Security Warning**: `ENABLE_EVAL_ENDPOINTS=true` and the test webhook secret `whsec_aiopen_r2_test` are required **only** for the assessment evaluation deployment. Set `ENABLE_EVAL_ENDPOINTS=false` and rotate `PAYMENT_WEBHOOK_SECRET` before any real production traffic.

## 3. Services & Start Commands

| Service | Start Command |
|---|---|
| `api` | `sh -c "alembic upgrade head && uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000} --proxy-headers --forwarded-allow-ips='*' --timeout-keep-alive 75"` |
| `worker` | `celery -A app.workers.celery_app:celery_app worker --loglevel=info -Q dispatch,maintenance --concurrency=4` |
| `scheduler` | `celery -A app.workers.celery_app:celery_app beat --loglevel=info` |
| `outbox-relay` | `python -m app.workers.outbox_tasks` |

## 4. SSE & Proxy Configuration

- `GET /api/orders/{id}/track` sends `Cache-Control: no-cache, no-transform`, `Connection: keep-alive`, and `X-Accel-Buffering: no`.
- Keep HTTP proxy idle timeout ≥ 75s (heartbeats emit every 15s).
- Do not enable serverless scale-to-zero on `worker`, `scheduler`, or `outbox-relay`.

## 5. Post-Deploy Verification

```bash
curl -f https://<YOUR_DOMAIN>/health/ready
python scripts/smoke_test.py --base-url https://<YOUR_DOMAIN> --webhook-secret whsec_aiopen_r2_test
```
