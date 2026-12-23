from __future__ import annotations

import asyncio
import uuid
from typing import Any

from app.core.logging import get_logger, order_id_var, task_id_var
from app.db.redis import create_worker_redis
from app.db.session import create_worker_session
from app.services.dispatch_service import dispatch_order, reconcile_waiting_ready_orders
from app.workers.celery_app import celery_app

logger = get_logger(__name__)


async def _dispatch_order_async(order_id_str: str) -> dict[str, Any]:
    oid = uuid.UUID(order_id_str)
    async with create_worker_session() as session, create_worker_redis() as redis:
        return await dispatch_order(session, redis, oid)


async def _dispatch_for_freed_rider_async() -> dict[str, Any]:
    async with create_worker_session() as session, create_worker_redis() as redis:
        enqueued = await reconcile_waiting_ready_orders(session, redis, limit=25)
        dispatched = []
        for oid_str in enqueued[:5]:
            res = await dispatch_order(session, redis, uuid.UUID(oid_str))
            dispatched.append({"order_id": oid_str, "result": res})
        return {"enqueued": len(enqueued), "dispatched": dispatched}


@celery_app.task(
    bind=True,
    name="app.workers.dispatch_tasks.dispatch_order_task",
    max_retries=5,
    autoretry_for=(Exception,),
    retry_backoff=True,
    retry_backoff_max=30,
    retry_jitter=True,
)
def dispatch_order_task(self, order_id: str) -> dict[str, Any]:
    task_id_var.set(self.request.id)
    order_id_var.set(order_id)
    logger.info("Executing dispatch_order_task", extra={"event_type": "dispatch_task_start", "order_id": order_id})
    result = asyncio.run(_dispatch_order_async(order_id))
    logger.info(
        "Completed dispatch_order_task",
        extra={"event_type": "dispatch_task_done", "order_id": order_id, "dispatched": result.get("dispatched")},
    )
    return result


@celery_app.task(
    bind=True,
    name="app.workers.dispatch_tasks.trigger_waiting_dispatch_task",
    max_retries=3,
    autoretry_for=(Exception,),
    retry_backoff=True,
)
def trigger_waiting_dispatch_task(self, rider_id: str | None = None) -> dict[str, Any]:
    task_id_var.set(self.request.id)
    return asyncio.run(_dispatch_for_freed_rider_async())
