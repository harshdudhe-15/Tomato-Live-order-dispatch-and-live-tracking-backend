from __future__ import annotations

from celery import Celery

from app.core.config import get_settings

settings = get_settings()

celery_app = Celery(
    "tomato_live",
    broker=settings.celery_broker_url,
    backend=settings.celery_result_backend,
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
    worker_prefetch_multiplier=1,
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
            "schedule": 30.0,
        },
        "reconcile-outbox-backlog": {
            "task": "app.workers.outbox_tasks.relay_outbox_once",
            "schedule": 5.0,
        },
    },
)
