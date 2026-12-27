from __future__ import annotations

import os
import time
import uuid

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

import app.models  # noqa: F401
from app.api.dependencies import invalidate_actor_cache
from app.core.config import get_settings
from app.db.base import Base
from app.db.redis import get_redis
from app.db.session import get_db
from app.main import create_app
from app.services.surge_service import invalidate_surge_cache

TEST_DB_URL = os.getenv(
    "TEST_DATABASE_URL",
    os.getenv("DATABASE_URL", "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato"),
)
TEST_REDIS_URL = os.getenv(
    "TEST_REDIS_URL",
    os.getenv("REDIS_URL", "redis://localhost:6379/15"),
)


@pytest_asyncio.fixture(scope="session")
async def pg_engine():
    engine = create_async_engine(TEST_DB_URL, poolclass=NullPool, future=True)
    try:
        async with engine.begin() as conn:
            await conn.execute(text("SELECT 1"))
            await conn.run_sync(Base.metadata.drop_all)
            await conn.run_sync(Base.metadata.create_all)
    except Exception as exc:
        await engine.dispose()
        pytest.skip(f"PostgreSQL unavailable for integration tests ({exc})")
    yield engine
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest_asyncio.fixture(scope="session")
async def redis_client():
    client = Redis.from_url(TEST_REDIS_URL, decode_responses=True, socket_connect_timeout=2.0)
    try:
        await client.ping()
        await client.flushdb()
    except Exception as exc:
        await client.aclose()
        pytest.skip(f"Redis unavailable for integration tests ({exc})")
    yield client
    await client.flushdb()
    await client.aclose()


@pytest_asyncio.fixture
async def db_session(pg_engine) -> AsyncSession:
    factory = async_sessionmaker(pg_engine, class_=AsyncSession, expire_on_commit=False, autoflush=False)
    async with factory() as session:
        yield session


@pytest_asyncio.fixture
async def clean_redis(redis_client: Redis) -> Redis:
    await redis_client.flushdb()
    return redis_client


@pytest_asyncio.fixture
async def client(pg_engine, clean_redis: Redis):
    os.environ["DATABASE_URL"] = TEST_DB_URL
    os.environ["REDIS_URL"] = TEST_REDIS_URL
    os.environ["ENABLE_EVAL_ENDPOINTS"] = "true"
    os.environ["PAYMENT_WEBHOOK_SECRET"] = "whsec_aiopen_r2_test"
    get_settings.cache_clear()
    invalidate_actor_cache()
    invalidate_surge_cache()

    factory = async_sessionmaker(pg_engine, class_=AsyncSession, expire_on_commit=False, autoflush=False)

    app = create_app()

    async def _override_get_db():
        async with factory() as session:
            try:
                yield session
            except Exception:
                await session.rollback()
                raise

    async def _override_get_redis():
        return clean_redis

    app.dependency_overrides[get_db] = _override_get_db
    app.dependency_overrides[get_redis] = _override_get_redis

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
    app.dependency_overrides.clear()


@pytest.fixture
def webhook_secret() -> str:
    return "whsec_aiopen_r2_test"


def make_webhook_signature(secret: str, raw_body: bytes, timestamp: int | None = None) -> str:
    import hashlib
    import hmac

    ts = int(time.time()) if timestamp is None else timestamp
    digest = hmac.new(secret.encode(), f"{ts}.".encode() + raw_body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def random_idem_key() -> str:
    return f"idem-{uuid.uuid4()}"
