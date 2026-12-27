from __future__ import annotations

import asyncio
import os
import threading
from collections.abc import AsyncGenerator, Coroutine
from contextlib import asynccontextmanager
from typing import Any, TypeVar

from redis.asyncio import ConnectionPool, Redis
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import get_settings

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


def close_worker_runtime() -> None:
    """Gracefully dispose the current thread's loop-bound pools (called on shutdown)."""
    state: dict[str, Any] | None = getattr(_tls, "state", None)
    if not state:
        return
    loop: asyncio.AbstractEventLoop = state["loop"]
    if not loop.is_closed():
        async def _shutdown() -> None:
            await state["redis_client"].aclose()
            await state["redis_pool"].disconnect()
            await state["engine"].dispose()

        try:
            loop.run_until_complete(_shutdown())
        finally:
            loop.close()
    _tls.state = None
