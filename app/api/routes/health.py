from __future__ import annotations

from fastapi import APIRouter, Depends, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import require_roles
from app.core.config import get_settings
from app.db.redis import get_redis
from app.db.session import get_db
from app.models import UserRole

router = APIRouter(tags=["Health"])


@router.get("/health", summary="Aggregate service health")
async def health(
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict:
    settings = get_settings()
    db_ok = False
    redis_ok = False
    try:
        await session.execute(text("SELECT 1"))
        db_ok = True
    except Exception:
        db_ok = False
    try:
        redis_ok = bool(await redis.ping())
    except Exception:
        redis_ok = False
    return {
        "status": "ok" if (db_ok and redis_ok) else "degraded",
        "service": settings.app_name,
        "env": settings.app_env,
        "dependencies": {
            "postgres": "up" if db_ok else "down",
            "redis": "up" if redis_ok else "down",
        },
    }


@router.get("/health/live", summary="Liveness probe")
async def health_live() -> dict:
    return {"status": "alive"}


@router.get("/health/ready", summary="Readiness probe checking PostgreSQL and Redis")
async def health_ready(
    response: Response,
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict:
    checks = {"postgres": False, "redis": False}
    try:
        await session.execute(text("SELECT 1"))
        checks["postgres"] = True
    except Exception:
        checks["postgres"] = False
    try:
        checks["redis"] = bool(await redis.ping())
    except Exception:
        checks["redis"] = False

    ready = checks["postgres"] and checks["redis"]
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
