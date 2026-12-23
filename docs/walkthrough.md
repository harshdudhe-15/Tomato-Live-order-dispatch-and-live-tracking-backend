# Interview Walkthrough & Technical Deep-Dive

This guide prepares you to walk through **Tomato Live** concisely, grounded in actual implemented files and functions.

---

## Core Assessment Questions

### 1. How do you prevent double assignment?

Implemented in `app/services/dispatch_service.py` (`_try_create_offer_for_rider`, `accept_offer`) and enforced by PostgreSQL constraints in `app/models/entities.py` and `migrations/versions/0001_initial_schema.py`:

- **PostgreSQL row-level locking (`SELECT ... FOR UPDATE`)** in a strict global lock order: `Order -> Rider -> Offer -> Assignment` (sorted by UUID when locking multiple rows).
- **Partial unique index** `uq_assignments_one_active_per_order` on `assignments(order_id) WHERE status = 'ACTIVE'` guarantees at the database engine level that an order can never hold two active assignments.
- **Partial unique index** `uq_rider_offers_one_pending_per_order` on `rider_offers(order_id) WHERE status = 'PENDING'` ensures at most one active offer exists per order across competing dispatch workers.
- **Transactional capacity reservation**: creating an offer increments `riders.reserved_load` atomically after verifying `capacity - active_load - reserved_load > 0`. Accepting converts 1 unit from `reserved_load` to `active_load`. Database `CHECK` constraints enforce `active_load >= 0`, `reserved_load >= 0`, and `active_load + reserved_load <= capacity`.
- **Idempotent retries**: if the same rider retries an already-accepted offer, `accept_offer()` returns the existing active assignment without touching capacity counters.
- **Why Redis is never authoritative**: Redis locks can expire during GC pauses, network partitions, or failovers; Redis is used strictly for GEO search, presence, queuing, Pub/Sub, and rate limiting.

### 2. What happens when a rider accepts after the timeout?

Implemented in `app/services/dispatch_service.py` (`accept_offer`, `expire_due_offers`, `list_valid_rider_offers`):

- Every offer stores a PostgreSQL-generated `expires_at` timestamp (`clock_timestamp() + OFFER_TTL_SECONDS`).
- `GET /api/riders/{id}/offers` filters `expires_at > clock_timestamp()`, so expired offers disappear immediately even before the background sweep runs.
- `POST /api/riders/{id}/offers/{offerId}/accept` checks `clock_timestamp() >= offer.expires_at` **inside the locked transaction**.
- If timed out, `accept_offer()` atomically sets `offer.status = 'EXPIRED'`, decrements `reserved_load` exactly once, enqueues an `ORDER_READY` outbox event for redispatch, commits, and returns **HTTP 409 (`OFFER_EXPIRED`)**.
- Acceptance and expiration are mutually exclusive because both lock `Order -> Rider -> Offer`. When `expire_due_offers()` later runs, it sees `status != 'PENDING'` and skips without double-releasing capacity.

### 3. How do location writes scale?

Implemented in `app/services/location_service.py` (`ingest_rider_location`, `INGEST_LOCATION_LUA`, `EVICT_STALE_RIDER_LUA`):

- Normal 5-second GPS pings **never write to PostgreSQL**.
- A single atomic Redis Lua script (`INGEST_LOCATION_LUA`) performs stale-timestamp rejection (`client_ts`), `GEOADD geo:riders`, latest-location hash update (`rider:location:{id}`), exponential speed smoothing, 60-second presence TTL (`SET rider:presence:{id} 1 EX 60`), and `ZADD riders:last_seen`.
- Nearest-rider lookup runs `GEOSEARCH geo:riders ... SORT ASC` in Redis rather than scanning PostgreSQL.
- Tracking fan-out reads active order IDs from the Redis set `rider:active_orders:{id}` and publishes updates to Redis Pub/Sub (`tracking:order:{id}`) and a bounded Redis Stream (`tracking:stream:{id}`).
- Offline cleanup uses `EVICT_STALE_RIDER_LUA`, checking `ZSCORE riders:last_seen <= cutoff` and `EXISTS rider:presence:{id} == 0` atomically so a rider who just pinged is never evicted.

---

## Five-Minute Demo Script

1. **0:00–0:45 — Architecture & Health**: Open `/docs` and `/health/ready`; explain the 4 processes (API, outbox-relay, Celery worker, Celery Beat) + PostgreSQL + Redis.
2. **0:45–1:30 — Actors & Idempotent Order**: Call `POST /api/eval/actors`, then `POST /api/orders` twice with the same `Idempotency-Key` showing identical order ID returned.
3. **1:30–2:30 — Payment Gating & Webhook Security**: Show `ACCEPTED` rejected (`409 PAYMENT_REQUIRED`), forged webhook rejected (`401`), valid HMAC webhook accepted (`200`), and replay deduplicated (`duplicate: true`).
4. **2:30–3:45 — Async Dispatch & Acceptance**: Transition `ACCEPTED → READY` (writes `ORDER_READY` outbox row, no sync dispatch), poll `GET /api/riders/{id}/offers`, call `accept`, show `order_status` stays `READY` until pickup.
5. **3:45–4:30 — Live SSE Tracking & AI Support**: Open `GET /api/orders/{id}/track`, push a rider location ping, observe live coordinates and recalculated ETA; call `POST /api/support/ask` showing grounded status, delay reason, sources, and `response_mode`.
6. **4:30–5:00 — Bonus Features**: Show `GET /api/admin/surge`, `GET /api/admin/batches`, `GET /api/admin/delays`, and `GET /api/admin/metrics`.

---

## 20 Likely Technical Interview Questions

1. **Why use a transactional outbox instead of calling `celery.apply_async()` inside the HTTP handler?** Prevents lost dispatch jobs if the API crashes between DB commit and broker publish. Outbox relay polls every ~1s using `FOR UPDATE SKIP LOCKED`.
2. **What prevents two outbox relay replicas from publishing the same event twice?** `FOR UPDATE SKIP LOCKED` ensures exclusive row claims; stale leases recover automatically, and dispatch tasks are idempotent under at-least-once delivery.
3. **How are `ORDER_READY` duplicate deliveries handled?** `_try_create_offer_for_rider()` checks `status == 'READY'`, no active assignment, no non-expired pending offer, plus partial unique index `uq_rider_offers_one_pending_per_order`.
4. **Why store money in `NUMERIC(12,2)` / `Decimal` instead of `float`?** Eliminates binary floating-point rounding drift during item summation and webhook amount verification; serialized as JSON number for API compatibility.
5. **How do you prevent IDOR vulnerabilities?** Every order/rider/tracking/support endpoint checks resource ownership (`actor.actor_id` vs `order.customer_id` / `order.restaurant_id` / `order.rider_id`), not just role.
6. **Can a user register themselves as `admin`?** No. `RegisterRequest.role` strictly allows `Literal["customer", "restaurant", "rider"]`.
7. **How is webhook signature verification protected against timing and body-mutation attacks?** Reads raw request bytes before JSON parsing, validates timestamp window (±300s), computes HMAC-SHA256 on `f"{timestamp}.".encode() + raw_body`, compares with `hmac.compare_digest()`.
8. **What happens if a late payment webhook arrives for a cancelled order?** It never resurrects the order; `payment_status` becomes `REFUND_REQUIRED` and a `Payment` record with `REFUND_REQUIRED` is stored (`app/services/payment_service.py`).
9. **What happens if a rider stops sending pings while carrying a `PICKED_UP` order?** The rider is flagged offline, active orders are never silently reassigned, `requires_ops_review=True` is set, and a `rider_offline` SSE event is published.
10. **Why not store `active_load` only in Redis?** Redis lacks durable multi-table transactions with orders/offers/assignments; PostgreSQL CHECK constraints + row locks guarantee correctness under crashes.
11. **How does `accept_offer()` avoid deadlocks?** Global lock order `Order -> Rider -> Offer -> Assignment`, deterministic UUID sorting for multi-row locks, and bounded retries (`MAX_TX_RETRIES = 3`).
12. **Why does Celery use `create_worker_session()` with `NullPool`?** Asyncpg connections are bound to the event loop that created them. `asyncio.run()` inside sync Celery tasks creates a new loop per call, so pooling across loops would crash.
13. **How does SSE avoid missing an event between snapshot and subscribe?** `track_order()` calls `await pubsub.subscribe(channel)` *before* reading the authoritative snapshot, and supports `Last-Event-ID` replay from a bounded Redis Stream.
14. **How do browser `EventSource` clients authenticate without exposing long-lived JWTs?** `POST /api/orders/{id}/tracking-token` mints a short-lived order-scoped JWT (`token_type="tracking"`, `order_id` claim) accepted only on that order's `/track` endpoint.
15. **How does the fallback ETA calculator avoid wild jumps?** Exponential speed smoothing (`smooth_speed`) clamped to `[8, 60]` km/h, Haversine distance × `1.25` road multiplier, surge adjustment, and batch stop summation.
16. **How do you prevent AI hallucinations and prompt injection?** Bind `SupportToolContext` to the single authorized `order_id`, reject unauthorized tool args, require tool calls before accepting LLM text, validate status facts against authoritative DB data, and fall back deterministically if Gemini is unavailable or times out.
17. **What delay categories exist without traffic telemetry?** 11 deterministic categories (`NONE`, `PAYMENT_PENDING`, `RESTAURANT_ACCEPTANCE_DELAY`, `FOOD_PREPARATION_DELAY`, `NO_AVAILABLE_RIDER`, `OFFER_TIMEOUT`, `RIDER_OFFLINE`, `PICKUP_DELAY`, `DELIVERY_DELAY`, `BATCH_ROUTE_DELAY`, `UNKNOWN`) — never claims traffic congestion.
18. **How does route-aware batching work?** `evaluate_two_order_batch()` tests valid pickup-before-delivery stop permutations for 2 orders, enforces pickup/dropoff radius limits, detour ratio `<= 0.25`, and added travel time `<= 5 min`, storing ordered stops in `delivery_batches`.
19. **How does surge dispatch avoid starving quiet zones?** `dispatch_priority_score()` adds a bounded surge boost (`BUSY=40s`, `HIGH_DEMAND=90s`) to order wait age, so older `NORMAL` orders overtake newer surge orders after ~90s.
20. **How does distributed rate limiting work across multiple API replicas?** An atomic Redis sorted-set sliding-window Lua script (`app/core/rate_limit.py`) keyed by `actor_id` (or IP for login) returning `HTTP 429` with `Retry-After`.
