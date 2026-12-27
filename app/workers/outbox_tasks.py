from __future__ import annotations

import asyncio
import os
import signal
import socket
import uuid

from app.core.config import get_settings
from app.core.logging import configure_logging, get_logger
from app.db.worker_runtime import close_worker_runtime, run_in_worker_loop, worker_session
from app.services.outbox_service import (
    claim_outbox_batch,
    mark_outbox_failed,
    mark_outbox_published_bulk,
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
    published_ids: list[uuid.UUID] = []
    failed = 0
    async with worker_session() as session:
        events = await claim_outbox_batch(session, worker_id=wid)
        for event in events:
            try:
                _publish_event(event.event_type, str(event.aggregate_id), event.payload or {})
                published_ids.append(event.id)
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
        # Single batched UPDATE & COMMIT for all published events in this claim
        if published_ids:
            await mark_outbox_published_bulk(session, published_ids)
    return {"published": len(published_ids), "failed": failed}


@celery_app.task(name="app.workers.outbox_tasks.relay_outbox_once")
def relay_outbox_once() -> dict[str, int]:
    return run_in_worker_loop(relay_batch_once())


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
    logger.info(
        "Outbox relay started",
        extra={"worker_id": worker_id, "poll_interval_seconds": base_interval},
    )

    try:
        while _running:
            try:
                stats = await relay_batch_once(worker_id=worker_id)
                if stats["published"] or stats["failed"]:
                    idle_cycles = 0
                    current_interval = burst_interval
                    logger.info("Outbox relay batch processed", extra=stats)
                else:
                    idle_cycles += 1
                    current_interval = max_idle_interval if idle_cycles >= 10 else base_interval
            except Exception as exc:
                current_interval = base_interval
                logger.error("Outbox relay loop error", extra={"error": str(exc)})
            await asyncio.sleep(current_interval)
    finally:
        close_worker_runtime()


if __name__ == "__main__":
    run_in_worker_loop(run_relay_loop())
