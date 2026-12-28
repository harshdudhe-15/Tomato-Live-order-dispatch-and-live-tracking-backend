from __future__ import annotations

from celery import Celery
from celery.signals import worker_process_shutdown

from app.core.config import get_settings
from app.db.worker_runtime import close_worker_runtime

settings = get_settings()

result_backend = settings.celery_result_backend.strip() or None
if settings.celery_ignore_result:
    result_backend = None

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
        },
        "reconcile-waiting-ready-orders": {
            "task": "app.workers.maintenance_tasks.reconcile_ready_orders",
            "schedule": float(settings.dispatch_reconcile_interval_seconds),
        },
        "detect-offline-riders": {
            "task": "app.workers.maintenance_tasks.offline_rider_sweep",
            "schedule": float(settings.offline_sweep_interval_seconds),
        },
        "reconcile-rider-capacity": {
            "task": "app.workers.maintenance_tasks.reconcile_capacities",
            "schedule": 60.0,
        },
        "reconcile-outbox-backlog": {
            "task": "app.workers.outbox_tasks.relay_outbox_once",
            "schedule": 60.0,
        },
    },
)


@worker_process_shutdown.connect
def _on_worker_shutdown(**kwargs) -> None:
    close_worker_runtime()
