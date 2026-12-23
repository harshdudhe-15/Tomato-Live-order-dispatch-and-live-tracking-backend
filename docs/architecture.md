# Architecture Overview

Tomato Live is structured as a **modular monolith** with four independently runnable runtime processes sharing one codebase, PostgreSQL database, and Redis cluster:

1. **API (`uvicorn app.main:app`)**: Async FastAPI HTTP & SSE gateway. Never performs dispatch synchronously inside an HTTP request.
2. **Outbox Relay (`python -m app.workers.outbox_tasks`)**: Continuously polls `outbox_events` (~1s interval) using `SELECT ... FOR UPDATE SKIP LOCKED` and publishes jobs to Celery.
3. **Celery Worker (`celery -A app.workers.celery_app:celery_app worker`)**: Executes idempotent dispatch tasks (`dispatch` queue) and maintenance tasks (`maintenance` queue) with `task_acks_late=True`, `worker_prefetch_multiplier=1`, and per-invocation `NullPool` async DB engines so connections are never shared across incompatible event loops.
4. **Celery Beat Scheduler (`celery -A app.workers.celery_app:celery_app beat`)**: Drives periodic offer expiry sweeps (3s), waiting-order reconciliation (5s), offline rider eviction (10s), capacity drift reconciliation (30s), and outbox safety replay (5s).

## Data Ownership Split

| Store | Responsibility |
|---|---|
| **PostgreSQL** | Authoritative source of truth for users, orders, items, payments, webhook events, idempotency records, offers, assignments, capacity counters, batches, delay classifications, and transactional outbox. |
| **Redis** | Geospatial rider index (`geo:riders`), latest GPS hash (`rider:location:{id}`), 60s presence TTL (`rider:presence:{id}`), last-seen ZSET (`riders:last_seen`), active order map (`rider:active_orders:{id}`), Pub/Sub fan-out (`tracking:order:{id}`), bounded SSE replay streams (`tracking:stream:{id}`), Celery broker/result backend, and distributed rate limiting (`rl:*`). |

## Tradeoffs of a Modular Monolith

- **Pros**: Atomic transactions across orders/payments/offers/assignments/outbox, zero distributed-transaction complexity, simple CI and deployment, easy refactoring into separate services later along `app/services/` boundaries.
- **Cons**: Shared DB scaling ceiling compared to sharded microservices (mitigated by connection pooling, hot-path partial indexes, and offloading all 5s GPS writes to Redis).
