from __future__ import annotations

from contextlib import suppress

import redis as sync_redis
from celery import Celery
from celery.beat import PersistentScheduler
from celery.signals import worker_process_shutdown

from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.worker_runtime import close_worker_runtime
from app.utils.redis_queue import get_sync_queue_depth

logger = get_logger(__name__)
settings = get_settings()

result_backend = settings.celery_result_backend.strip() or None
if settings.celery_ignore_result:
    result_backend = None


class BackpressurePersistentScheduler(PersistentScheduler):
    """Prevents Celery Beat from flooding celery:maintenance when worker lags or Redis nears OOM."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._bp_client: sync_redis.Redis | None = None

    def _get_bp_client(self) -> sync_redis.Redis:
        if self._bp_client is None:
            self._bp_client = sync_redis.from_url(
                settings.celery_broker_url,
                decode_responses=True,
                socket_connect_timeout=2.0,
                socket_timeout=2.0,
            )
        return self._bp_client

    def _should_skip_entry(self, entry) -> bool:
        try:
            client = self._get_bp_client()
            mem = client.info("memory")
            used = int(mem.get("used_memory") or 0)
            maxmem = int(mem.get("maxmemory") or 0)
            if maxmem > 0 and (used / maxmem) * 100.0 >= settings.redis_memory_critical_pct:
                logger.warning(
                    "Beat skipped periodic task due to critical Redis memory",
                    extra={"event_type": "beat_memory_backpressure", "task": entry.task},
                )
                return True
            maint_depth = get_sync_queue_depth(client, "maintenance")
            if maint_depth >= settings.redis_maintenance_backlog_limit:
                logger.warning(
                    "Beat skipped periodic task due to maintenance queue backlog",
                    extra={
                        "event_type": "beat_queue_backpressure",
                        "task": entry.task,
                        "maintenance_depth": maint_depth,
                    },
                )
                return True
        except Exception:
            # Fail open on transient inspection failure so scheduling doesn't deadlock;
            # task `expires` still prevents unbounded stale task accumulation.
            return False
        return False

    def apply_entry(self, entry, producer=None):
        if self._should_skip_entry(entry):
            return None
        return super().apply_entry(entry, producer=producer)

    def close(self):
        with suppress(Exception):
            if self._bp_client is not None:
                self._bp_client.close()
                self._bp_client = None
        super().close()


celery_app = Celery(
    "tomato_live",
    broker=settings.celery_broker_url,
    backend=result_backend,
    include=[
        "app.workers.dispatch_tasks",
        "app.workers.maintenance_tasks",
        "app.workers.outbox_tasks",
    ],
)

celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    task_ignore_result=settings.celery_ignore_result,
    result_expires=settings.celery_result_expires_seconds,
    worker_prefetch_multiplier=1,
    worker_send_task_events=False,
    task_send_sent_event=False,
    broker_pool_limit=settings.celery_broker_pool_limit,
    broker_transport_options={
        "visibility_timeout": 300,
        "fanout_prefix": True,
        "fanout_patterns": True,
        "global_keyprefix": "celery:",
    },
    task_soft_time_limit=25,
    task_time_limit=30,
    broker_connection_retry_on_startup=True,
    beat_scheduler=BackpressurePersistentScheduler,
    task_default_queue="dispatch",
    task_routes={
        "app.workers.dispatch_tasks.*": {"queue": "dispatch"},
        "app.workers.maintenance_tasks.*": {"queue": "maintenance"},
        "app.workers.outbox_tasks.*": {"queue": "maintenance"},
    },
    beat_schedule={
        "expire-due-offers": {
            "task": "app.workers.maintenance_tasks.expire_offers_sweep",
            "schedule": float(settings.offer_expiry_sweep_interval_seconds),
            "options": {"expires": max(5, int(settings.offer_expiry_sweep_interval_seconds) * 2)},
        },
        "reconcile-waiting-ready-orders": {
            "task": "app.workers.maintenance_tasks.reconcile_ready_orders",
            "schedule": float(settings.dispatch_reconcile_interval_seconds),
            "options": {"expires": max(10, int(settings.dispatch_reconcile_interval_seconds) * 2)},
        },
        "detect-offline-riders": {
            "task": "app.workers.maintenance_tasks.offline_rider_sweep",
            "schedule": float(settings.offline_sweep_interval_seconds),
            "options": {"expires": max(15, int(settings.offline_sweep_interval_seconds) * 2)},
        },
        "reconcile-rider-capacity": {
            "task": "app.workers.maintenance_tasks.reconcile_capacities",
            "schedule": 60.0,
            "options": {"expires": 120},
        },
        "reconcile-outbox-backlog": {
            "task": "app.workers.outbox_tasks.relay_outbox_once",
            "schedule": 60.0,
            "options": {"expires": 120},
        },
    },
)


@worker_process_shutdown.connect
def _on_worker_shutdown(**kwargs) -> None:
    close_worker_runtime()
