from __future__ import annotations

import asyncio
import warnings
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient
from redis.exceptions import ResponseError

from app.db import worker_runtime
from app.db.redis import get_redis
from app.db.session import get_db
from app.main import create_app
from app.services.dispatch_service import reconcile_waiting_ready_orders
from app.workers import outbox_tasks


def test_is_redis_oom_error_detection():
    assert outbox_tasks.is_redis_oom_error(
        ResponseError("OOM command not allowed when used memory > 'maxmemory'.")
    )
    assert outbox_tasks.is_redis_oom_error(
        RuntimeError("command not allowed when used memory > 'maxmemory'.")
    )
    assert not outbox_tasks.is_redis_oom_error(ConnectionError("connection reset"))


def test_worker_runtime_close_is_idempotent_and_safe_on_running_loop():
    """Regression test for RuntimeError: This event loop is already running / Cannot close a running event loop."""
    try:
        prev_loop = asyncio.get_event_loop_policy().get_event_loop()
    except RuntimeError:
        prev_loop = None

    async def _run_inside_loop() -> None:
        mock_redis = AsyncMock()
        mock_pool = AsyncMock()
        mock_engine = AsyncMock()
        running_loop = asyncio.get_running_loop()

        # Simulate state bound to the currently running event loop
        worker_runtime._tls.state = {
            "pid": 0,
            "loop": running_loop,
            "engine": mock_engine,
            "session_factory": MagicMock(),
            "redis_pool": mock_pool,
            "redis_client": mock_redis,
            "resources_disposed": False,
        }

        # Sync close_worker_runtime() MUST NOT raise RuntimeError even inside running loop
        worker_runtime.close_worker_runtime()
        assert not running_loop.is_closed()

        # Async teardown MUST cleanly await disposal and remain idempotent on repeat calls
        await worker_runtime.aclose_worker_runtime()
        await worker_runtime.aclose_worker_runtime()
        mock_redis.aclose.assert_awaited_once()
        mock_pool.disconnect.assert_awaited_once()
        mock_engine.dispose.assert_awaited_once()
        worker_runtime._tls.state = None

    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            asyncio.run(_run_inside_loop())
        unawaited = [w for w in caught if "was never awaited" in str(w.message)]
        assert not unawaited
    finally:
        # Preserve thread event loop for subsequent pytest-asyncio tests on Python 3.12
        asyncio.set_event_loop(prev_loop)


def test_worker_runtime_sync_close_outside_running_loop():
    """Outside a running loop, close_worker_runtime() disposes resources, closes loop, and is idempotent."""
    try:
        prev_loop = asyncio.get_event_loop_policy().get_event_loop()
    except RuntimeError:
        prev_loop = None

    loop = asyncio.new_event_loop()
    mock_redis = AsyncMock()
    mock_pool = AsyncMock()
    mock_engine = AsyncMock()
    worker_runtime._tls.state = {
        "pid": 0,
        "loop": loop,
        "engine": mock_engine,
        "session_factory": MagicMock(),
        "redis_pool": mock_pool,
        "redis_client": mock_redis,
        "resources_disposed": False,
    }
    try:
        worker_runtime.close_worker_runtime()
        assert loop.is_closed()
        assert getattr(worker_runtime._tls, "state", None) is None
        mock_redis.aclose.assert_awaited_once()
        mock_pool.disconnect.assert_awaited_once()
        mock_engine.dispose.assert_awaited_once()
        # Second call is a safe no-op
        worker_runtime.close_worker_runtime()
    finally:
        asyncio.set_event_loop(prev_loop)


@pytest.mark.asyncio
async def test_outbox_relay_short_circuits_on_redis_oom():
    """On Redis OOM, relay_batch_once must NOT hammer Redis with every remaining event in the batch."""
    events = [
        SimpleNamespace(id=f"e{i}", event_type="ORDER_READY", aggregate_id=f"o{i}", payload={}, attempts=0)
        for i in range(5)
    ]
    mock_redis = AsyncMock()
    mock_redis.llen.return_value = 0
    mock_redis.info.return_value = {"used_memory": 1_000_000, "maxmemory": 25_000_000}

    fake_session = AsyncMock()

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _fake_session_ctx():
        yield fake_session

    publish_calls = 0

    def _oom_publish(*args, **kwargs):
        nonlocal publish_calls
        publish_calls += 1
        raise ResponseError("OOM command not allowed when used memory > 'maxmemory'.")

    with (
        patch.object(outbox_tasks, "worker_redis", return_value=mock_redis),
        patch.object(outbox_tasks, "worker_session", _fake_session_ctx),
        patch.object(outbox_tasks, "claim_outbox_batch", new=AsyncMock(return_value=events)),
        patch.object(outbox_tasks, "_publish_event", side_effect=_oom_publish),
        patch.object(outbox_tasks, "mark_outbox_failed", new=AsyncMock()) as mock_fail,
        patch.object(outbox_tasks, "mark_outbox_published_bulk", new=AsyncMock()) as mock_pub,
    ):
        stats = await outbox_tasks.relay_batch_once(worker_id="test-relay")

    assert publish_calls == 1  # Short-circuited immediately after first OOM!
    assert stats["oom"] == 1
    assert stats["failed"] == 1
    assert stats["deferred"] == 4
    assert stats["published"] == 0
    assert mock_fail.await_count == 5
    mock_pub.assert_not_awaited()


@pytest.mark.asyncio
async def test_outbox_relay_respects_queue_backpressure():
    mock_redis = AsyncMock()
    mock_redis.llen.side_effect = lambda k: 100 if k == "celery:dispatch" else 0
    with (
        patch.object(outbox_tasks, "worker_redis", return_value=mock_redis),
        patch.object(outbox_tasks, "claim_outbox_batch", new=AsyncMock()) as mock_claim,
    ):
        stats = await outbox_tasks.relay_batch_once(worker_id="test-relay")
    assert stats["deferred"] == 100
    assert stats["published"] == 0
    mock_claim.assert_not_awaited()


@pytest.mark.asyncio
async def test_reconcile_skips_when_redis_memory_critical():
    mock_session = AsyncMock()
    mock_redis = AsyncMock()
    mock_redis.llen.return_value = 0
    mock_redis.info.return_value = {"used_memory": 24_000_000, "maxmemory": 25_000_000}
    res = await reconcile_waiting_ready_orders(mock_session, mock_redis, limit=25)
    assert res == []
    mock_session.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_health_ready_returns_503_when_redis_oom_despite_ping_ok():
    """PING alone returns True under Redis maxmemory OOM; write-read-delete probe must catch it."""
    mock_session = AsyncMock()
    mock_session.execute.return_value = MagicMock()

    mock_redis = AsyncMock()
    mock_redis.ping.return_value = True
    mock_redis.set.side_effect = ResponseError("OOM command not allowed when used memory > 'maxmemory'.")
    mock_redis.info.return_value = {"used_memory": 26_000_000, "maxmemory": 25_000_000}
    mock_redis.llen.return_value = 42
    mock_redis.exists.return_value = 0

    app = create_app()

    async def _db_override():
        yield mock_session

    async def _redis_override():
        return mock_redis

    app.dependency_overrides[get_db] = _db_override
    app.dependency_overrides[get_redis] = _redis_override

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        ready = await ac.get("/health/ready")
        live = await ac.get("/health/live")

    assert live.status_code == 200
    assert live.json() == {"status": "alive"}
    assert ready.status_code == 503
    body = ready.json()
    assert body["status"] == "not_ready"
    assert body["checks"]["postgres"] is True
    assert body["checks"]["redis"] is False
    assert body["checks"]["redis_writable"] is False
    assert body["checks"]["redis_memory_status"] == "critical"
    assert body["checks"]["dispatch_queue_depth"] == 42


def test_redis_safe_recovery_protects_broker_and_active_keys():
    """Safe recovery script must NEVER classify celery queues, unacked, bindings, or active riders."""
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "redis_safe_recovery", Path("scripts/redis_safe_recovery.py")
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    fake_client = MagicMock()
    fake_client.exists.side_effect = lambda key: 1 if key == "rider:presence:online-1" else 0
    fake_client.ttl.return_value = -1
    fake_client.zcard.return_value = 0

    for protected in (
        "celery:dispatch",
        "celery:maintenance",
        "celery:unacked",
        "celery:unacked_index",
        "celery:_kombu.binding.dispatch",
        "_kombu.binding.celeryev",
        "rider:presence:online-1",
        "rider:active_orders:online-1",
        "geo:riders",
        "riders:last_seen",
        "heartbeat:celery",
        "heartbeat:outbox",
        "lock:dispatch:123",
        "rider:location:online-1",
    ):
        assert mod.classify_reclaimable(fake_client, protected) is None, f"Should protect {protected}"

    assert mod.classify_reclaimable(fake_client, "health:probe:abc") == "ephemeral_health_probe"
    assert mod.classify_reclaimable(fake_client, "cache:surge_zones") == "reconstructable_cache"
    assert mod.classify_reclaimable(fake_client, "tracking:stream:ord-1") == "disposable_sse_stream"
    assert mod.classify_reclaimable(fake_client, "rider:location:offline-9") == "orphaned_offline_rider_location"
    assert mod.classify_reclaimable(fake_client, "rl:order_create:cust-1") == "stale_rate_limit_key"


def test_redis_audit_redacts_credentials():
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "redis_memory_audit", Path("scripts/redis_memory_audit.py")
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    redacted = mod.redact_url("rediss://default:super-secret-password@red-abc.singapore-keyvalue.render.com:6379/0")
    assert "super-secret-password" not in redacted
    assert "red-abc.singapore-keyvalue.render.com:6379/0" in redacted


def test_beat_schedule_has_expires_and_backpressure_scheduler():
    from app.workers.celery_app import BackpressurePersistentScheduler, celery_app

    assert celery_app.conf.beat_scheduler is BackpressurePersistentScheduler
    for name, cfg in celery_app.conf.beat_schedule.items():
        opts = cfg.get("options") or {}
        assert "expires" in opts and int(opts["expires"]) > 0, f"Beat entry '{name}' missing options.expires"

    sched = BackpressurePersistentScheduler.__new__(BackpressurePersistentScheduler)
    fake_client = MagicMock()
    fake_client.info.return_value = {"used_memory": 1_000_000, "maxmemory": 25_000_000}
    fake_client.llen.side_effect = lambda k: 25 if k == "celery:maintenance" else 0
    sched._bp_client = fake_client

    entry = SimpleNamespace(task="app.workers.maintenance_tasks.expire_offers_sweep")
    assert sched._should_skip_entry(entry) is True

    # Healthy memory + low maintenance queue -> allow
    fake_client.llen.side_effect = lambda k: 2 if k == "celery:maintenance" else 0
    assert sched._should_skip_entry(entry) is False

    # Critical memory -> skip even with empty queue
    fake_client.info.return_value = {"used_memory": 24_000_000, "maxmemory": 25_000_000}
    assert sched._should_skip_entry(entry) is True


@pytest.mark.asyncio
async def test_outbox_relay_caps_claim_to_remaining_dispatch_slots():
    """With backlog=48 and limit=50, relay_batch_once must claim AT MOST 2 events."""
    from contextlib import asynccontextmanager

    mock_redis = AsyncMock()
    mock_redis.llen.side_effect = lambda k: 48 if k == "celery:dispatch" else 0
    mock_redis.info.return_value = {"used_memory": 1_000_000, "maxmemory": 25_000_000}
    fake_session = AsyncMock()

    @asynccontextmanager
    async def _fake_session_ctx():
        yield fake_session

    with (
        patch.object(outbox_tasks, "worker_redis", return_value=mock_redis),
        patch.object(outbox_tasks, "worker_session", _fake_session_ctx),
        patch.object(outbox_tasks, "claim_outbox_batch", new=AsyncMock(return_value=[])) as mock_claim,
    ):
        await outbox_tasks.relay_batch_once(worker_id="cap-test")

    assert mock_claim.await_args is not None
    assert mock_claim.await_args.kwargs["batch_size"] == 2


@pytest.mark.asyncio
async def test_outbox_relay_defers_proactively_at_critical_memory():
    mock_redis = AsyncMock()
    mock_redis.llen.return_value = 0
    mock_redis.info.return_value = {"used_memory": 24_500_000, "maxmemory": 25_000_000}
    with (
        patch.object(outbox_tasks, "worker_redis", return_value=mock_redis),
        patch.object(outbox_tasks, "claim_outbox_batch", new=AsyncMock()) as mock_claim,
    ):
        stats = await outbox_tasks.relay_batch_once(worker_id="mem-test")
    assert stats["oom"] == 1
    assert stats["published"] == 0
    mock_claim.assert_not_awaited()


@pytest.mark.asyncio
async def test_priority_queue_depth_counts_all_kombu_priorities():
    from app.utils.redis_queue import get_async_queue_depth, priority_queue_keys

    keys = priority_queue_keys("dispatch")
    assert keys[0] == "celery:dispatch"
    assert len(keys) == 4
    mock_redis = AsyncMock()
    mock_redis.llen.side_effect = lambda k: 10 if k == "celery:dispatch" else 5
    assert await get_async_queue_depth(mock_redis, "dispatch") == 25


def test_broker_inspect_metadata_hides_raw_body_and_flags_unknown():
    import base64
    import importlib.util
    import json
    from pathlib import Path

    spec = importlib.util.spec_from_file_location("redis_broker_inspect", Path("scripts/redis_broker_inspect.py"))
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    idxs = mod.sample_indices(15476, 100)
    assert len(idxs) == 100 and idxs[0] == 0 and idxs[-1] == 15475

    body_b64 = base64.b64encode(json.dumps([["secret-order-uuid-123"], {}, {}]).encode()).decode()
    raw = json.dumps(
        {
            "headers": {
                "task": "app.workers.dispatch_tasks.dispatch_order_task",
                "id": "11111111-2222-3333-4444-555555555555",
                "retries": 2,
                "expires": None,
            },
            "body": body_b64,
        }
    )
    meta = mod.parse_message_metadata(raw)
    assert meta["reconstructable"] is True
    assert meta["retries"] == 2
    assert meta["id_is_uuid_like"] is True
    assert "secret-order-uuid-123" not in json.dumps(meta)

    unknown = mod.parse_message_metadata(json.dumps({"headers": {"task": "custom.unknown_task"}}))
    assert unknown["reconstructable"] is False


def test_broker_recovery_refuses_execute_without_guards():
    import subprocess
    import sys

    r1 = subprocess.run(
        [sys.executable, "scripts/redis_broker_recovery.py", "--redis-url", "redis://127.0.0.1:6399/0", "--execute"],
        capture_output=True,
        text=True,
    )
    assert r1.returncode == 2
    assert "producers-stopped" in r1.stderr

    r2 = subprocess.run(
        [
            sys.executable,
            "scripts/redis_broker_recovery.py",
            "--redis-url",
            "redis://127.0.0.1:6399/0",
            "--execute",
            "--producers-stopped",
            "--confirm",
            "WRONG",
        ],
        capture_output=True,
        text=True,
    )
    assert r2.returncode == 2
    assert "UNLINK_RECONSTRUCTABLE_QUEUES" in r2.stderr
