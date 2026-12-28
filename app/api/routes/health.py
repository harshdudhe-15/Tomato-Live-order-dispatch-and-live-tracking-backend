from __future__ import annotations

import uuid
from contextlib import suppress
from typing import Any

from fastapi import APIRouter, Depends, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import require_roles
from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.redis import get_redis
from app.db.session import get_db
from app.models import UserRole

logger = get_logger(__name__)
router = APIRouter(tags=["Health"])


async def _check_redis_operational(redis: Redis) -> dict[str, Any]:
    """Verify Redis PING, write-read-delete capability (catches OOM), memory status, and heartbeats.

    Never exposes credentials, hostnames, or raw Redis config.
    """
    settings = get_settings()
    result: dict[str, Any] = {
        "ping": False,
        "writable": False,
        "memory_status": "unknown",
        "memory_used_pct": None,
        "dispatch_queue_depth": None,
        "celery_heartbeat": False,
        "outbox_heartbeat": False,
    }
    try:
        result["ping"] = bool(await redis.ping())
    except Exception:
        return result

    # Short-TTL write-read-delete probe detects maxmemory OOM even when PING returns PONG.
    probe_key = f"health:probe:{uuid.uuid4().hex[:8]}"
    try:
        await redis.set(probe_key, "1", ex=10)
        val = await redis.get(probe_key)
        await redis.delete(probe_key)
        result["writable"] = val == "1"
    except Exception as exc:
        msg = str(exc).lower()
        if "maxmemory" in msg or "oom" in msg:
            result["memory_status"] = "critical"
            logger.warning(
                "Redis readiness write probe failed due to maxmemory OOM",
                extra={"event_type": "health_redis_oom"},
            )
        result["writable"] = False

    with suppress(Exception):
        mem_info = await redis.info(section="memory")
        used = int(mem_info.get("used_memory") or 0)
        maxmem = int(mem_info.get("maxmemory") or 0)
        if maxmem > 0:
            pct = round((used / maxmem) * 100.0, 1)
            result["memory_used_pct"] = pct
            if pct >= settings.redis_memory_critical_pct:
                result["memory_status"] = "critical"
            elif pct >= settings.redis_memory_warn_pct:
                result["memory_status"] = "warning"
            elif result["writable"]:
                result["memory_status"] = "ok"
        elif result["writable"]:
            result["memory_status"] = "ok"

    with suppress(Exception):
        result["dispatch_queue_depth"] = int(await redis.llen("celery:dispatch"))
    with suppress(Exception):
        result["celery_heartbeat"] = bool(await redis.exists("heartbeat:celery"))
    with suppress(Exception):
        result["outbox_heartbeat"] = bool(await redis.exists("heartbeat:outbox"))

    return result


@router.get("/health", summary="Aggregate service health")
async def health(
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict:
    settings = get_settings()
    db_ok = False
    try:
        await session.execute(text("SELECT 1"))
        db_ok = True
    except Exception:
        db_ok = False
    redis_status = await _check_redis_operational(redis)
    redis_ok = bool(redis_status["ping"] and redis_status["writable"])
    return {
        "status": "ok" if (db_ok and redis_ok and redis_status["memory_status"] != "critical") else "degraded",
        "service": settings.app_name,
        "env": settings.app_env,
        "dependencies": {
            "postgres": "up" if db_ok else "down",
            "redis": "up" if redis_ok else ("oom" if redis_status["memory_status"] == "critical" else "down"),
        },
        "redis_health": {
            "writable": redis_status["writable"],
            "memory_status": redis_status["memory_status"],
            "dispatch_queue_depth": redis_status["dispatch_queue_depth"],
            "celery_heartbeat": redis_status["celery_heartbeat"],
            "outbox_heartbeat": redis_status["outbox_heartbeat"],
        },
    }


@router.get("/health/live", summary="Liveness probe")
async def health_live() -> dict:
    return {"status": "alive"}


@router.get("/health/ready", summary="Readiness probe checking PostgreSQL and Redis writability")
async def health_ready(
    response: Response,
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict:
    checks: dict[str, Any] = {"postgres": False, "redis": False}
    try:
        await session.execute(text("SELECT 1"))
        checks["postgres"] = True
    except Exception:
        checks["postgres"] = False

    redis_status = await _check_redis_operational(redis)
    checks["redis"] = bool(redis_status["ping"] and redis_status["writable"])
    checks["redis_writable"] = redis_status["writable"]
    checks["redis_memory_status"] = redis_status["memory_status"]
    checks["dispatch_queue_depth"] = redis_status["dispatch_queue_depth"]
    checks["celery_heartbeat"] = redis_status["celery_heartbeat"]
    checks["outbox_heartbeat"] = redis_status["outbox_heartbeat"]

    ready = bool(checks["postgres"] and checks["redis"] and redis_status["memory_status"] != "critical")
    if not ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return {
        "status": "ready" if ready else "not_ready",
        "checks": checks,
    }


@router.get(
    "/metrics",
    summary="Prometheus metrics scrape endpoint (admin only)",
    include_in_schema=False,
)
async def prometheus_metrics(
    _admin=Depends(require_roles(UserRole.ADMIN)),
) -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
