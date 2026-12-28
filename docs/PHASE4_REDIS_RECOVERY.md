# Phase 4 — Redis Memory Audit, OOM Prevention & Safe Production Recovery Runbook

## 1. Confirmed Production Failure Summary

Render deployment logs (December 28, 2026) confirmed:

- `OutOfMemoryError("command not allowed when used memory > 'maxmemory'.")` during Celery queue binding (`SADD`) and outbox publishing (`published: 0, failed: 100`).
- `celery-worker-beat (exit=1)` triggered `start-render.sh` container termination.
- Secondary shutdown bug: `app/workers/outbox_tasks.py:109` called synchronous `close_worker_runtime()` inside `async def run_relay_loop()`, triggering `RuntimeError: This event loop is already running` and `RuntimeError: Cannot close a running event loop` at `app/db/worker_runtime.py:116-118`.

## 2. Complete Redis Key Family Inventory

| Key Pattern | Type | Purpose | TTL | Expected Cardinality | Cleanup Mechanism | Reconstructable from PG? | Unbounded Growth Risk |
|---|---|---|---|---|---|---|---|
| `geo:riders` | GEO / ZSET | Nearest-rider search index | None | Online riders | Race-safe `evict_stale_riders` Lua every 15s | On next 5s GPS ping | Low (bounded by active riders) |
| `riders:last_seen` | ZSET | Last ping epoch timestamps | None | Online riders | Race-safe `evict_stale_riders` Lua every 15s | On next 5s GPS ping | Low |
| `rider:presence:{id}` | String | Online presence flag (`"1"`) | `60s` (`RIDER_OFFLINE_SECONDS`) | Online riders | Redis TTL expiry | On next 5s GPS ping | None |
| `rider:location:{id}` | Hash | Latest lat/lng/speed/heading | `300s` (`max(5×offline, 300)`) | Recent riders | Redis TTL expiry | On next 5s GPS ping | None |
| `rider:active_orders:{id}` | Set | Rider → active order routing | `7200s` *(reduced from 86400s)* | Active riders | `SREM` on deliver/cancel + TTL | **Yes** (`reconcile_rider_online_orders_cache`) | Low |
| `tracking:stream:{order_id}` | Stream | `Last-Event-ID` SSE replay | `3600s` live, `300s` terminal *(was 86400s)* | Recent orders × `maxlen=50` | `XADD MAXLEN ~50` + TTL | Snapshot in PG; history disposable | **High previously** (~15 MB / 500 orders at 24h TTL); **now mitigated** |
| `tracking:order:{order_id}` | Pub/Sub | Realtime fan-out via `TrackingHub` | Ephemeral (no storage) | 0 stored keys | In-memory channel | N/A | None |
| `rl:{category}:{identity}` | ZSET | Sliding-window rate limiter | `61s` (`window_ms + 1000`) | Active actors | `ZREMRANGEBYSCORE` + `PEXPIRE` | Yes (ephemeral) | None |
| `cache:surge_zones` | String (JSON) | Zone demand/supply cache | `5s` | `1` key | Redis TTL expiry | **Yes** (`compute_surge_zones`) | None |
| `health:probe:{id}` | String | Readiness write-read-delete probe | `10s` | `0–1` key | Immediate `DEL` + TTL | Yes | None |
| `heartbeat:celery` | String | Celery Beat/worker liveness | `60s` | `1` key | Redis TTL expiry | Yes | None |
| `heartbeat:outbox` | String | Outbox relay liveness | `60s` | `1` key | Redis TTL expiry | Yes | None |
| `celery:dispatch` | List | Async dispatch task queue | None | Pending tasks | Worker consume + **backpressure (`≥50`)** | **Yes** (from PG `orders` + `outbox_events`) | **High previously** (queue storm); **now mitigated** |
| `celery:maintenance` | List | Periodic maintenance queue | None | `0–20` tasks | Worker consume | Yes (periodic schedules) | Low |
| `celery:unacked` / `celery:unacked_index` | Hash / ZSET | In-flight task visibility | Visibility timeout `300s` | Active concurrency (`1`) | Worker `ACK` | Yes (PG idempotent) | Low unless worker crash-loops |
| `celery:_kombu.*` / `_kombu.*` | Set / Hash | Kombu queue bindings | None | Fixed small set | Managed by Celery | Yes | None |

> **Why `noeviction` is preserved**: A shared Redis broker must NEVER use `allkeys-lru` or blanket eviction policies, which can silently drop pending `celery:dispatch` tasks or unacked deliveries.

## 3. Diagnostic Audit (Read-Only)

Run against any local or hosted Redis instance using **incremental `SCAN`** (never `KEYS *`, credentials redacted):

```bash
# PowerShell (set REDIS_URL from Render Dashboard -> tomato-live-redis -> Connect -> External URL)
$env:REDIS_URL = "rediss://<redacted>"
python scripts/redis_memory_audit.py --max-scan-keys 5000
```

> **Note**: If your Render Key Value instance has `ipAllowList: []` (private network only), temporarily allow your IP in Render Dashboard for read-only inspection, OR run the script from Render Shell inside `tomato-live-api` where the internal `REDIS_URL` is already set. Remove any temporary IP rule afterward.

## 4. Safe Production Recovery Procedure (Non-Destructive First)

### Step A — Dry-Run Inspection (Safe, Zero Deletions)
```bash
python scripts/redis_safe_recovery.py --include-streams
```
Review `reclaimable_by_category` and `total_estimated_reclaimable_bytes`. Protected keys (`celery:*`, `_kombu.*`, `rider:presence:*`, `rider:active_orders:*`, `geo:riders`, `riders:last_seen`, `heartbeat:*`, `lock:*`) are **never** touched.

### Step B — Execute Safe Application Key Reclamation
Only after reviewing the dry-run output:
```bash
python scripts/redis_safe_recovery.py --include-streams --execute --confirm RECLAIM_SAFE_KEYS
```
Uses `UNLINK` (non-blocking). Leaves PostgreSQL records, Celery queues, and unacked tasks untouched.

### Step C — Separate Broker Queue Reset Procedure *(ONLY if `celery:dispatch` / `celery:maintenance` itself fills >20 MB — requires explicit approval)*

1. **Suspend `tomato-live-api`** in Render Dashboard (stops producers & consumers cleanly).
2. **Inventory pending work** (read-only):
   - Run `python scripts/redis_memory_audit.py`.
   - In PostgreSQL, record counts of: `SELECT status, COUNT(*) FROM orders GROUP BY status;` and `SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL;`.
3. **Verify durable state**: confirm all unpaid/active/ready orders are intact in PostgreSQL (the single source of truth).
4. **Reset only stale broker lists** (after explicit approval — do **not** run `FLUSHALL`/`FLUSHDB` blindly):
   - Unlink obsolete `celery:dispatch` / `celery:maintenance` / `celery:unacked` / `celery:unacked_index` lists.
   - Reset `outbox_events` rows that need replay (`UPDATE outbox_events SET attempts = 0, locked_at = NULL, next_attempt_at = now() WHERE published_at IS NULL AND event_type = 'ORDER_READY';`) or let `reconcile_waiting_ready_orders` re-enqueue strictly active `READY` orders with `rider_id IS NULL`.
5. **Resume `tomato-live-api`**: `scripts/recover_on_startup.py` expires overdue offers, repairs rider capacity counters, rebuilds `rider:active_orders:*`, and re-queues up to 25 waiting `READY` orders safely with zero double assignments or capacity violations.
6. **Verify recovery**:
   - `curl -f https://tomato-live-api-ykk0.onrender.com/health/ready` → confirms `redis_writable: true`, `memory_status: "ok"`, `celery_heartbeat: true`, `outbox_heartbeat: true`.
   - Run `python scripts/smoke_test.py --base-url https://tomato-live-api-ykk0.onrender.com`.

## 5. Manual Render Actions Required

1. Inspect `tomato-live-redis` memory metrics in Render Dashboard and run `scripts/redis_memory_audit.py` to capture exact live byte counts by namespace.
2. Run `scripts/redis_safe_recovery.py --include-streams` (dry-run) → if sufficient memory is reclaimable, execute with `--execute --confirm RECLAIM_SAFE_KEYS`.
3. If `celery:dispatch` / `celery:maintenance` itself consumes the majority of the 25 MB, approve and follow **Step C** above.
4. Keep hosting on **Render Free Tier (₹0/month)** — do not upgrade or change `maxmemory_policy` to `allkeys-lru`.
