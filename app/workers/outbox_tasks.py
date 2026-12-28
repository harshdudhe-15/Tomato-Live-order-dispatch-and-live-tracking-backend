from __future__ import annotations

import asyncio
import os
import random
import signal
import socket
import time
import uuid
from contextlib import suppress

from app.core.config import get_settings
from app.core.logging import configure_logging, get_logger
from app.db.worker_runtime import (
    aclose_worker_runtime,
    close_worker_runtime,
    run_in_worker_loop,
    worker_redis,
    worker_session,
)
from app.services.outbox_service import (
    claim_outbox_batch,
    mark_outbox_failed,
    mark_outbox_published_bulk,
)
from app.utils.redis_queue import get_async_queue_depth
from app.workers.celery_app import celery_app
from app.workers.dispatch_tasks import dispatch_order_task, trigger_waiting_dispatch_task

logger = get_logger(__name__)

OUTBOX_HEARTBEAT_KEY = "heartbeat:outbox"

_running = True
_last_oom_log_ts = 0.0
_OOM_LOG_INTERVAL_SECONDS = 15.0


def _handle_stop(signum, frame) -> None:
    global _running
    _running = False
    logger.info("Outbox relay stopping gracefully", extra={"signal": signum})


def is_redis_oom_error(exc: Exception) -> bool:
    """Detect Redis OutOfMemory / maxmemory write rejections reliably across clients."""
    msg = str(exc).lower()
    name = type(exc).__name__.lower()
    return (
        "oom" in name
        or "outofmemory" in name
        or "command not allowed when used memory > 'maxmemory'" in msg
        or "oom command not allowed" in msg
    )


def _log_oom_rate_limited(message: str, **extra) -> None:
    global _last_oom_log_ts
    now = time.monotonic()
    if now - _last_oom_log_ts >= _OOM_LOG_INTERVAL_SECONDS:
        _last_oom_log_ts = now
        logger.error(message, extra={"event_type": "redis_oom", **extra})


def _publish_event(event_type: str, aggregate_id: str, payload: dict) -> None:
    if event_type == "ORDER_READY":
        order_id = str(payload.get("order_id") or aggregate_id)
        dispatch_order_task.apply_async(args=[order_id], queue="dispatch")
    elif event_type == "RIDER_CAPACITY_FREED":
        rider_id = str(payload.get("rider_id") or aggregate_id)
        trigger_waiting_dispatch_task.apply_async(args=[rider_id], queue="dispatch")
    elif event_type in ("OFFER_CREATED", "ORDER_ASSIGNED"):
        # Informational/audit outbox events; no extra Celery task required
        return
    else:
        logger.info("Unrouted outbox event acknowledged", extra={"event_type": event_type})


async def _write_outbox_heartbeat() -> None:
    settings = get_settings()
    with suppress(Exception):
        redis = worker_redis()
        await redis.set(
            OUTBOX_HEARTBEAT_KEY,
            str(int(time.time())),
            ex=settings.worker_heartbeat_ttl_seconds,
        )


async def relay_batch_once(worker_id: str | None = None) -> dict[str, int]:
    """Claim and publish one batch of outbox events with OOM short-circuit & backpressure.

    On Redis OOM, immediately stops publishing the remaining items in the batch instead of
    hammering Redis 99 more times, and releases leases via mark_outbox_failed() so events
    stay durably recoverable in PostgreSQL.
    """
    settings = get_settings()
    wid = worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
    published_ids: list[uuid.UUID] = []
    failed = 0
    oom_hit = 0
    deferred = 0

    # Queue backpressure + proactive memory guard: NEVER claim more events than remaining queue slots.
    remaining_slots = settings.outbox_batch_size
    try:
        redis = worker_redis()
        q_len = await get_async_queue_depth(redis, "dispatch")
        if q_len >= settings.redis_dispatch_backlog_limit:
            return {"published": 0, "failed": 0, "oom": 0, "deferred": q_len}
        remaining_slots = max(1, settings.redis_dispatch_backlog_limit - q_len)
        mem_info = await redis.info(section="memory")
        used = int(mem_info.get("used_memory") or 0)
        maxmem = int(mem_info.get("maxmemory") or 0)
        if maxmem > 0 and (used / maxmem) * 100.0 >= settings.redis_memory_critical_pct:
            _log_oom_rate_limited(
                "Redis memory at critical threshold; deferring outbox publish",
                used_memory=used,
                maxmemory=maxmem,
            )
            return {"published": 0, "failed": 0, "oom": 1, "deferred": 0}
    except Exception as exc:
        if is_redis_oom_error(exc):
            _log_oom_rate_limited("Redis OOM detected during queue backlog check", error=str(exc))
            return {"published": 0, "failed": 0, "oom": 1, "deferred": 0}

    claim_limit = min(settings.outbox_batch_size, remaining_slots)
    async with worker_session() as session:
        events = await claim_outbox_batch(session, worker_id=wid, batch_size=claim_limit)
        for idx, event in enumerate(events):
            if oom_hit:
                # Defer remaining claimed events with backoff instead of hammering OOM Redis
                await mark_outbox_failed(session, event.id, event.attempts, "deferred:redis_oom")
                deferred += 1
                continue
            try:
                _publish_event(event.event_type, str(event.aggregate_id), event.payload or {})
                published_ids.append(event.id)
            except Exception as exc:
                if is_redis_oom_error(exc):
                    oom_hit = 1
                    _log_oom_rate_limited(
                        "Redis OOM while publishing outbox event; short-circuiting batch",
                        outbox_id=str(event.id),
                        remaining_in_batch=len(events) - idx - 1,
                        error=str(exc),
                    )
                else:
                    logger.error(
                        "Failed to publish outbox event",
                        extra={
                            "event_type": "outbox_publish_failed",
                            "outbox_id": str(event.id),
                            "error": str(exc),
                        },
                    )
                await mark_outbox_failed(session, event.id, event.attempts, str(exc))
                failed += 1
        # Single batched UPDATE & COMMIT for all published events in this claim
        if published_ids:
            await mark_outbox_published_bulk(session, published_ids)
    return {"published": len(published_ids), "failed": failed, "oom": oom_hit, "deferred": deferred}


@celery_app.task(name="app.workers.outbox_tasks.relay_outbox_once")
def relay_outbox_once() -> dict[str, int]:
    return run_in_worker_loop(relay_batch_once())


def _compute_failure_backoff(consecutive_failures: int, base: float = 2.0, cap: float = 30.0) -> float:
    raw = min(cap, base * (2 ** min(consecutive_failures, 5)))
    jitter = random.uniform(-0.2, 0.2) * raw
    return max(0.5, round(raw + jitter, 2))


async def run_relay_loop() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    worker_id = f"relay-{socket.gethostname()}-{os.getpid()}"
    base_interval = max(0.25, float(settings.outbox_poll_interval_seconds))
    burst_interval = 0.25
    max_idle_interval = min(2.0, base_interval * 1.5)
    current_interval = base_interval
    idle_cycles = 0
    consecutive_failures = 0
    logger.info(
        "Outbox relay started",
        extra={
            "worker_id": worker_id,
            "poll_interval_seconds": base_interval,
            "dispatch_backlog_limit": settings.redis_dispatch_backlog_limit,
        },
    )

    try:
        while _running:
            try:
                stats = await relay_batch_once(worker_id=worker_id)
                if stats["oom"] or stats["failed"]:
                    consecutive_failures += 1
                    idle_cycles = 0
                    current_interval = _compute_failure_backoff(consecutive_failures)
                    logger.warning(
                        "Outbox relay backing off after publish failures",
                        extra={**stats, "backoff_seconds": current_interval},
                    )
                elif stats["deferred"]:
                    consecutive_failures = 0
                    idle_cycles = 0
                    current_interval = min(5.0, base_interval * 2.0)
                    await _write_outbox_heartbeat()
                elif stats["published"]:
                    consecutive_failures = 0
                    idle_cycles = 0
                    current_interval = burst_interval
                    logger.info("Outbox relay batch processed", extra=stats)
                    await _write_outbox_heartbeat()
                else:
                    consecutive_failures = 0
                    idle_cycles += 1
                    current_interval = max_idle_interval if idle_cycles >= 10 else base_interval
                    await _write_outbox_heartbeat()
            except Exception as exc:
                consecutive_failures += 1
                current_interval = _compute_failure_backoff(consecutive_failures)
                if is_redis_oom_error(exc):
                    _log_oom_rate_limited(
                        "Outbox relay loop hit Redis OOM; backing off",
                        backoff_seconds=current_interval,
                        error=str(exc),
                    )
                else:
                    logger.error(
                        "Outbox relay loop error",
                        extra={"error": str(exc), "backoff_seconds": current_interval},
                    )
            await asyncio.sleep(current_interval)
    finally:
        # Properly await async teardown INSIDE the running loop (never call sync close_worker_runtime here!)
        await aclose_worker_runtime()


if __name__ == "__main__":
    try:
        run_in_worker_loop(run_relay_loop())
    finally:
        # Safe to close the stopped loop ONLY after run_in_worker_loop() has returned.
        close_worker_runtime()
