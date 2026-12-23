from __future__ import annotations

import asyncio
import os
import signal
import socket
import uuid

from app.core.config import get_settings
from app.core.logging import configure_logging, get_logger
from app.db.session import create_worker_session
from app.services.outbox_service import (
    claim_outbox_batch,
    mark_outbox_failed,
    mark_outbox_published,
)
from app.workers.celery_app import celery_app
from app.workers.dispatch_tasks import dispatch_order_task, trigger_waiting_dispatch_task

logger = get_logger(__name__)

_running = True


def _handle_stop(signum, frame) -> None:
    global _running
    _running = False
    logger.info("Outbox relay stopping gracefully", extra={"signal": signum})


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


async def relay_batch_once(worker_id: str | None = None) -> dict[str, int]:
    wid = worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
    published = 0
    failed = 0
    async with create_worker_session() as session:
        events = await claim_outbox_batch(session, worker_id=wid)
        for event in events:
            try:
                _publish_event(event.event_type, str(event.aggregate_id), event.payload or {})
                await mark_outbox_published(session, event.id)
                published += 1
            except Exception as exc:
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
    return {"published": published, "failed": failed}


@celery_app.task(name="app.workers.outbox_tasks.relay_outbox_once")
def relay_outbox_once() -> dict[str, int]:
    return asyncio.run(relay_batch_once())


async def run_relay_loop() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    worker_id = f"relay-{socket.gethostname()}-{os.getpid()}"
    interval = max(0.25, float(settings.outbox_poll_interval_seconds))
    logger.info("Outbox relay started", extra={"worker_id": worker_id, "poll_interval_seconds": interval})

    while _running:
        try:
            stats = await relay_batch_once(worker_id=worker_id)
            if stats["published"] or stats["failed"]:
                logger.info("Outbox relay batch processed", extra=stats)
        except Exception as exc:
            logger.error("Outbox relay loop error", extra={"error": str(exc)})
        await asyncio.sleep(interval)


if __name__ == "__main__":
    asyncio.run(run_relay_loop())
