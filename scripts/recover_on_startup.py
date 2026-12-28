"""Wait for PostgreSQL/Redis, run Alembic migrations, and recover state in ONE Python process.

Running all three steps inside a single interpreter saves ~50s of repeated SQLAlchemy/Pydantic
import overhead during cold starts on Render's 0.1 CPU free tier.
"""

from __future__ import annotations

import asyncio
import sys
import time

from alembic import command
from alembic.config import Config
from redis.asyncio import Redis
from sqlalchemy import text

from app.core.config import get_settings
from app.core.logging import configure_logging, get_logger
from app.db.session import create_worker_session
from app.services.dispatch_service import (
    expire_due_offers,
    reconcile_rider_capacity_counters,
    reconcile_waiting_ready_orders,
)
from app.services.location_service import reconcile_rider_online_orders_cache

logger = get_logger(__name__)


async def wait_for_dependencies(max_attempts: int = 30, delay_seconds: float = 2.0) -> None:
    settings = get_settings()
    _ = settings.database_url
    _ = settings.redis_url

    for attempt in range(1, max_attempts + 1):
        pg_ok = False
        redis_ok = False
        try:
            async with create_worker_session() as session:
                await session.execute(text("SELECT 1"))
            pg_ok = True
        except Exception as exc:
            logger.warning(
                "Waiting for PostgreSQL",
                extra={"attempt": attempt, "max_attempts": max_attempts, "error": type(exc).__name__},
            )

        client: Redis | None = None
        try:
            client = Redis.from_url(settings.redis_url, decode_responses=True, socket_connect_timeout=5.0)
            redis_ok = bool(await client.ping())
        except Exception as exc:
            logger.warning(
                "Waiting for Redis",
                extra={"attempt": attempt, "max_attempts": max_attempts, "error": type(exc).__name__},
            )
        finally:
            if client is not None:
                await client.aclose()

        if pg_ok and redis_ok:
            logger.info("PostgreSQL and Redis dependencies ready", extra={"attempt": attempt})
            return

        if attempt < max_attempts:
            time.sleep(delay_seconds)

    raise RuntimeError("Timed out waiting for PostgreSQL and Redis to become ready.")


async def recover_state() -> None:
    """Reconcile durable PostgreSQL state with ephemeral Redis after restart/cold start."""
    settings = get_settings()
    client = Redis.from_url(settings.redis_url, decode_responses=True, socket_connect_timeout=5.0)
    try:
        async with create_worker_session() as session:
            expired = await expire_due_offers(session, limit=200)
            repaired = await reconcile_rider_capacity_counters(session)
            cached_orders = 0
            reconciled: list[str] = []
            try:
                cached_orders = await reconcile_rider_online_orders_cache(session, client)
                reconciled = await reconcile_waiting_ready_orders(session, client, limit=25)
            except Exception as exc:
                logger.warning(
                    "Redis recovery partially skipped due to Redis error; continuing startup",
                    extra={"event_type": "startup_recovery_redis_warning", "error": type(exc).__name__},
                )
            logger.info(
                "Startup recovery complete",
                extra={
                    "expired_offers": len(expired),
                    "repaired_riders": repaired,
                    "rebuilt_active_order_links": cached_orders,
                    "reconciled_ready_orders": len(reconciled),
                },
            )
    finally:
        await client.aclose()


def run_migrations() -> None:
    alembic_cfg = Config("/app/alembic.ini")
    command.upgrade(alembic_cfg, "head")
    logger.info("Alembic migrations applied cleanly")


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    mode = sys.argv[1] if len(sys.argv) > 1 else "bootstrap"
    if mode == "bootstrap":
        asyncio.run(wait_for_dependencies())
        run_migrations()
        asyncio.run(recover_state())
    elif mode == "wait":
        asyncio.run(wait_for_dependencies())
    elif mode == "recover":
        asyncio.run(recover_state())
    else:
        raise SystemExit(f"Unknown mode: {mode}")


if __name__ == "__main__":
    main()
