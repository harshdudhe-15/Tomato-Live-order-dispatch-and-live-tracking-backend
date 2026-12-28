from __future__ import annotations

import asyncio
import os
import threading
from collections.abc import AsyncGenerator, Coroutine
from contextlib import asynccontextmanager, suppress
from typing import Any, TypeVar

from redis.asyncio import ConnectionPool, Redis
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)
T = TypeVar("T")

_tls = threading.local()


def _get_state() -> dict[str, Any]:
    """Return thread-local persistent loop, pooled AsyncEngine, and pooled Redis client.

    Each worker thread owns exactly one event loop and its own loop-bound DB/Redis
    pools, avoiding both NullPool TCP churn AND cross-event-loop/fork errors.
    """
    pid = os.getpid()
    state: dict[str, Any] | None = getattr(_tls, "state", None)
    if state is not None and state.get("pid") == pid:
        loop: asyncio.AbstractEventLoop = state["loop"]
        if not loop.is_closed():
            return state

    loop = asyncio.new_event_loop()
    settings = get_settings()
    engine: AsyncEngine = create_async_engine(
        settings.database_url,
        pool_size=2,
        max_overflow=2,
        pool_recycle=settings.db_pool_recycle_seconds,
        pool_timeout=settings.db_pool_timeout_seconds,
        pool_pre_ping=True,
        connect_args={"timeout": 10, "command_timeout": 15},
        future=True,
    )
    session_factory = async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )
    redis_pool = ConnectionPool.from_url(
        settings.redis_url,
        max_connections=2,
        decode_responses=True,
        socket_timeout=5.0,
        socket_connect_timeout=5.0,
        health_check_interval=30,
    )
    redis_client = Redis(connection_pool=redis_pool)

    state = {
        "pid": pid,
        "loop": loop,
        "engine": engine,
        "session_factory": session_factory,
        "redis_pool": redis_pool,
        "redis_client": redis_client,
        "resources_disposed": False,
    }
    _tls.state = state
    return state


def run_in_worker_loop(coro: Coroutine[Any, Any, T]) -> T:
    """Execute an async coroutine on the thread's persistent event loop."""
    state = _get_state()
    loop: asyncio.AbstractEventLoop = state["loop"]
    asyncio.set_event_loop(loop)
    return loop.run_until_complete(coro)


@asynccontextmanager
async def worker_session() -> AsyncGenerator[AsyncSession, None]:
    """Yield a pooled AsyncSession bound to the current worker thread's event loop."""
    factory: async_sessionmaker[AsyncSession] = _get_state()["session_factory"]
    async with factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


def worker_redis() -> Redis:
    """Return the pooled Redis client bound to the current worker thread's event loop."""
    return _get_state()["redis_client"]


async def _dispose_resources(state: dict[str, Any]) -> None:
    """Idempotently dispose async Redis and SQLAlchemy resources on their owning loop."""
    if state.get("resources_disposed"):
        return
    state["resources_disposed"] = True
    with suppress(Exception):
        await state["redis_client"].aclose()
    with suppress(Exception):
        await state["redis_pool"].disconnect()
    with suppress(Exception):
        await state["engine"].dispose()


async def aclose_worker_runtime() -> None:
    """Async cleanup helper safe to await from INSIDE the running worker event loop.

    Disposes Redis and SQLAlchemy pools without closing the currently running loop.
    Repeated calls are idempotent no-ops.
    """
    state: dict[str, Any] | None = getattr(_tls, "state", None)
    if not state:
        return
    await _dispose_resources(state)


def close_worker_runtime() -> None:
    """Synchronous loop + resource teardown for use ONLY outside a running event loop.

    Safe and idempotent: if called while the loop is still running (e.g. mistakenly
    from a coroutine's finally block), it never calls run_until_complete() or
    loop.close(), avoiding RuntimeError.
    """
    state: dict[str, Any] | None = getattr(_tls, "state", None)
    if not state:
        return
    loop: asyncio.AbstractEventLoop = state["loop"]
    if loop.is_closed():
        _tls.state = None
        return

    if loop.is_running():
        logger.debug(
            "close_worker_runtime called while loop is running; deferring loop close",
            extra={"event_type": "worker_runtime_close_deferred"},
        )
        return

    # Also guard against any *other* running loop on this thread
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if running is loop:
        logger.debug("close_worker_runtime called from active loop; skipping sync close")
        return

    try:
        if not state.get("resources_disposed"):
            loop.run_until_complete(_dispose_resources(state))
    finally:
        if not loop.is_closed():
            loop.close()
        _tls.state = None
