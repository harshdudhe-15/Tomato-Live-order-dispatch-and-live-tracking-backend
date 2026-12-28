from __future__ import annotations

import time
from contextlib import suppress
from typing import Any

from app.core.config import get_settings
from app.core.logging import get_logger, task_id_var
from app.db.worker_runtime import run_in_worker_loop, worker_redis, worker_session
from app.services.dispatch_service import (
    expire_due_offers,
    handle_offline_riders,
    reconcile_rider_capacity_counters,
    reconcile_waiting_ready_orders,
)
from app.services.location_service import evict_stale_riders, reconcile_rider_online_orders_cache
from app.workers.celery_app import celery_app

logger = get_logger(__name__)
CELERY_HEARTBEAT_KEY = "heartbeat:celery"


async def _write_celery_heartbeat(redis) -> None:
    settings = get_settings()
    with suppress(Exception):
        await redis.set(
            CELERY_HEARTBEAT_KEY,
            str(int(time.time())),
            ex=settings.worker_heartbeat_ttl_seconds,
        )


async def _expire_offers_async() -> dict[str, Any]:
    async with worker_session() as session:
        expired_order_ids = await expire_due_offers(session, limit=200)
        return {"expired_count": len(expired_order_ids), "order_ids": expired_order_ids}


async def _reconcile_ready_async() -> dict[str, Any]:
    redis = worker_redis()
    await _write_celery_heartbeat(redis)
    async with worker_session() as session:
        enqueued = await reconcile_waiting_ready_orders(session, redis, limit=25)
        return {"reconciled_count": len(enqueued)}


async def _offline_sweep_async() -> dict[str, Any]:
    redis = worker_redis()
    await _write_celery_heartbeat(redis)
    async with worker_session() as session:
        evicted = await evict_stale_riders(redis)
        if not evicted:
            return {"evicted_riders": 0, "revoked_offers": 0, "flagged_orders": 0}
        stats = await handle_offline_riders(session, redis, evicted)
        await reconcile_rider_online_orders_cache(session, redis)
        return {"evicted_riders": len(evicted), **stats}


async def _reconcile_capacities_async() -> dict[str, Any]:
    async with worker_session() as session:
        repaired = await reconcile_rider_capacity_counters(session)
        return {"repaired_riders": repaired}


@celery_app.task(bind=True, name="app.workers.maintenance_tasks.expire_offers_sweep")
def expire_offers_sweep(self) -> dict[str, Any]:
    task_id_var.set(self.request.id)
    res = run_in_worker_loop(_expire_offers_async())
    if res["expired_count"]:
        logger.info("Expired overdue offers", extra={"event_type": "offer_expiry_sweep", **res})
    return res


@celery_app.task(bind=True, name="app.workers.maintenance_tasks.reconcile_ready_orders")
def reconcile_ready_orders(self) -> dict[str, Any]:
    task_id_var.set(self.request.id)
    res = run_in_worker_loop(_reconcile_ready_async())
    if res["reconciled_count"]:
        logger.info("Reconciled READY orders", extra={"event_type": "ready_reconcile", **res})
    return res


@celery_app.task(bind=True, name="app.workers.maintenance_tasks.offline_rider_sweep")
def offline_rider_sweep(self) -> dict[str, Any]:
    task_id_var.set(self.request.id)
    res = run_in_worker_loop(_offline_sweep_async())
    if res["evicted_riders"]:
        logger.info("Evicted offline riders", extra={"event_type": "offline_sweep", **res})
    return res


@celery_app.task(bind=True, name="app.workers.maintenance_tasks.reconcile_capacities")
def reconcile_capacities(self) -> dict[str, Any]:
    task_id_var.set(self.request.id)
    res = run_in_worker_loop(_reconcile_capacities_async())
    if res["repaired_riders"]:
        logger.warning("Repaired drifted rider capacity counters", extra={"event_type": "capacity_reconcile", **res})
    return res
