# Concurrency Safety & Invariants

Tomato Live treats **PostgreSQL** as the sole authority for assignment, offer, payment, and capacity correctness. Redis is **never** used alone to guarantee assignment uniqueness.

## Guaranteed Invariants

1. **One order ≤ one active assignment** — enforced by partial unique index `uq_assignments_one_active_per_order` on `assignments (order_id) WHERE status = 'ACTIVE'`.
2. **One order ≤ one PENDING offer** — enforced by partial unique index `uq_rider_offers_one_pending_per_order` on `rider_offers (order_id) WHERE status = 'PENDING'`.
3. **Rider load bounds** — enforced by PostgreSQL CHECK constraints: `capacity > 0`, `active_load >= 0`, `reserved_load >= 0`, `active_load + reserved_load <= capacity`.
4. **Expired offers cannot be accepted** — `accept_offer()` compares PostgreSQL `clock_timestamp()` strictly against `rider_offers.expires_at` inside the locked transaction, regardless of whether the cleanup sweep has run yet.
5. **Unpaid orders cannot be accepted** — `transition_order_status()` rejects `PLACED → ACCEPTED` unless `order.payment_status == 'PAID'` for every role including `admin`.
6. **Delivered and cancelled orders cannot be dispatched** — locked `status == 'READY'` check inside `_try_create_offer_for_rider()`.
7. **Capacity released exactly once** — offer expiry, offer cancellation, order cancellation, and delivery each transition status from an active/pending state to a terminal state under row lock before decrementing `reserved_load` or `active_load`.
8. **Idempotent order creation** — atomic `INSERT` into `idempotency_records` guarded by `UNIQUE (customer_id, idempotency_key)` before order insert.

## Global Lock Acquisition Order

All multi-row write transactions lock resources strictly in the order:

```text
Order -> Rider -> Offer -> Assignment
```

When locking multiple rows of the same entity type (e.g., cancelling pending offers for multiple riders), rows are locked in deterministic ascending UUID order to eliminate circular wait deadlocks. Transient `DBAPIError` serialization/deadlock failures use bounded retries (`MAX_TX_RETRIES = 3`).

## Offer Creation vs Acceptance vs Expiry

- **Offer creation (`_try_create_offer_for_rider`)**: Locks `Order`, verifies no active assignment and no live `PENDING` offer (expiring any overdue `PENDING` offer inline), locks `Rider`, verifies Redis online presence and `capacity - active_load - reserved_load > 0`, increments `reserved_load`, inserts `RiderOffer` with `expires_at = clock_timestamp() + OFFER_TTL_SECONDS`.
- **Acceptance (`accept_offer`)**: Locks `Order -> Rider -> Offer`. If `Offer.status == 'ACCEPTED'` by the same rider with an active assignment, returns the existing assignment idempotently without changing load. If `clock_timestamp() >= expires_at`, marks `EXPIRED`, decrements `reserved_load`, enqueues `ORDER_READY` outbox event, commits, and returns HTTP `409`. Otherwise converts `reserved_load -= 1`, `active_load += 1`, creates the unique active `Assignment`, marks offer `ACCEPTED`, and keeps `order.status == 'READY'`.
- **Expiry sweep (`expire_due_offers`)**: Locks `Order -> Rider -> Offer`, re-checks `status == 'PENDING'` and `clock_timestamp() >= expires_at`, transitions to `EXPIRED`, decrements `reserved_load`, and enqueues `ORDER_READY` redispatch outbox event.
