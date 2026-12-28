from __future__ import annotations

import asyncio
import json
import uuid
from collections import defaultdict
from collections.abc import Awaitable
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any, cast

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.logging import get_logger
from app.models import DeliveryBatch, Order, OrderStatus
from app.services.eta_service import calculate_order_eta
from app.services.surge_service import get_zone_surge_level

logger = get_logger(__name__)

TRACKING_CHANNEL_PREFIX = "tracking:order:"
TRACKING_STREAM_PREFIX = "tracking:stream:"
RIDER_ACTIVE_ORDERS_PREFIX = "rider:active_orders:"


def tracking_channel(order_id: uuid.UUID | str) -> str:
    return f"{TRACKING_CHANNEL_PREFIX}{order_id}"


def tracking_stream(order_id: uuid.UUID | str) -> str:
    return f"{TRACKING_STREAM_PREFIX}{order_id}"


def rider_active_orders_key(rider_id: uuid.UUID | str) -> str:
    return f"{RIDER_ACTIVE_ORDERS_PREFIX}{rider_id}"


def tracking_phase_for_order(order_status: str, rider_id: uuid.UUID | str | None, rider_online: bool) -> str:
    if order_status == OrderStatus.DELIVERED.value:
        return "DELIVERED"
    if order_status == OrderStatus.CANCELLED.value:
        return "CANCELLED"
    if order_status == OrderStatus.PICKED_UP.value:
        return "OUT_FOR_DELIVERY" if rider_online else "RIDER_CONNECTIVITY_LOST"
    if order_status == OrderStatus.READY.value:
        if rider_id is not None:
            return "RIDER_HEADING_TO_RESTAURANT" if rider_online else "RIDER_CONNECTIVITY_LOST"
        return "AWAITING_RIDER"
    if order_status == OrderStatus.ACCEPTED.value:
        return "PREPARING"
    return "ORDER_PLACED"


async def set_rider_active_order(redis: Redis, rider_id: uuid.UUID | str, order_id: uuid.UUID | str) -> None:
    settings = get_settings()
    try:
        key = rider_active_orders_key(rider_id)
        await cast(Awaitable[int], redis.sadd(key, str(order_id)))
        await redis.expire(key, settings.rider_active_orders_ttl_seconds)
    except Exception as exc:
        logger.warning("Failed to add active order to rider map", extra={"error": str(exc)})


async def remove_rider_active_order(redis: Redis, rider_id: uuid.UUID | str, order_id: uuid.UUID | str) -> None:
    try:
        await cast(Awaitable[int], redis.srem(rider_active_orders_key(rider_id), str(order_id)))
    except Exception as exc:
        logger.warning("Failed to remove active order from rider map", extra={"error": str(exc)})


async def publish_tracking_event(
    redis: Redis,
    order_id: uuid.UUID | str,
    event_type: str,
    payload: dict[str, Any],
) -> str | None:
    """Publish a tracking event to both a bounded Redis Stream (replay) and Pub/Sub (fan-out)."""
    settings = get_settings()
    oid = str(order_id)
    stream_key = tracking_stream(oid)
    channel = tracking_channel(oid)

    envelope = {
        "event_type": event_type,
        "data": payload,
        "timestamp": datetime.now(UTC).isoformat(),
    }
    encoded = json.dumps(envelope, default=str)

    ttl = 300 if event_type in ("delivered", "cancelled") else settings.sse_stream_ttl_seconds
    try:
        pipe = redis.pipeline(transaction=False)
        pipe.xadd(
            stream_key,
            {"event_type": event_type, "payload": encoded},
            maxlen=settings.sse_stream_max_len,
            approximate=True,
        )
        pipe.expire(stream_key, ttl)
        results = await pipe.execute()
        stream_id = str(results[0])

        envelope["event_id"] = stream_id
        await redis.publish(channel, json.dumps(envelope, default=str))
        return stream_id
    except Exception as exc:
        logger.warning(
            "Failed to publish tracking event",
            extra={"event_type": "tracking_publish_error", "order_id": oid, "error": str(exc)},
        )
        return None


async def build_tracking_snapshot(
    session: AsyncSession,
    redis: Redis,
    order: Order,
) -> dict[str, Any]:
    """Build an authoritative tracking snapshot from PostgreSQL + live Redis rider state."""
    rider_location: dict[str, float] | None = None
    rider_online = False
    speed_kmh: float | None = None

    if order.rider_id is not None:
        rid = str(order.rider_id)
        try:
            pipe = redis.pipeline(transaction=False)
            pipe.exists(f"rider:presence:{rid}")
            pipe.hgetall(f"rider:location:{rid}")
            presence_exists, loc_data = await pipe.execute()
            rider_online = bool(presence_exists)
            if loc_data and "lat" in loc_data and "lng" in loc_data:
                rider_location = {
                    "lat": float(loc_data["lat"]),
                    "lng": float(loc_data["lng"]),
                }
                if loc_data.get("smoothed_speed") is not None:
                    speed_kmh = float(loc_data["smoothed_speed"])
                elif loc_data.get("speed") is not None:
                    speed_kmh = float(loc_data["speed"])
        except Exception as exc:
            logger.warning(
                "Redis unavailable while building tracking snapshot",
                extra={"order_id": str(order.id), "error": str(exc)},
            )

    batch_stops: list[dict[str, Any]] | None = None
    if order.batch_id is not None:
        batch = (
            await session.execute(select(DeliveryBatch).where(DeliveryBatch.id == order.batch_id))
        ).scalar_one_or_none()
        if batch is not None:
            batch_stops = batch.route_stops

    surge_level = "NORMAL"
    try:
        surge_level = await get_zone_surge_level(session, redis, order.pickup_latitude, order.pickup_longitude)
    except Exception:
        surge_level = "NORMAL"

    eta_info = calculate_order_eta(
        order_status=order.status,
        pickup_lat=order.pickup_latitude,
        pickup_lng=order.pickup_longitude,
        delivery_lat=order.delivery_latitude,
        delivery_lng=order.delivery_longitude,
        rider_lat=rider_location["lat"] if rider_location else None,
        rider_lng=rider_location["lng"] if rider_location else None,
        rider_speed_kmh=speed_kmh,
        surge_level=surge_level,
        batch_stops=batch_stops,
        order_id=str(order.id),
    )

    return {
        "order_id": str(order.id),
        "status": order.status,
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "rider_location": rider_location,
        "rider_online": rider_online,
        "eta_seconds": eta_info.eta_seconds,
        "estimated_delivery_at": eta_info.estimated_delivery_at,
        "distance_remaining_km": eta_info.distance_remaining_km,
        "tracking_phase": tracking_phase_for_order(order.status, order.rider_id, rider_online),
        "eta_method": eta_info.method,
        "batch_id": str(order.batch_id) if order.batch_id else None,
        "dispatch_wait_reason": order.dispatch_wait_reason,
        "timestamp": datetime.now(UTC).isoformat(),
        "version": order.version,
    }


def format_sse_event(event_type: str, data: dict[str, Any], event_id: str | None = None) -> str:
    lines = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event_type}")
    lines.append(f"data: {json.dumps(data, default=str)}")
    return "\n".join(lines) + "\n\n"


class TrackingHub:
    """In-process fan-out hub multiplexing ALL SSE clients over ONE Redis PSUBSCRIBE socket.

    Eliminates the 1-Redis-connection-per-SSE-client bottleneck (critical for Render free tier's
    50-client Redis limit) while preserving multi-replica Pub/Sub fan-out and bounded per-client
    queues so slow consumers cannot leak memory.
    """

    def __init__(self, max_queue_size: int = 32) -> None:
        self._max_queue_size = max_queue_size
        self._subscribers: dict[str, set[asyncio.Queue[str]]] = defaultdict(set)
        self._listener_task: asyncio.Task[None] | None = None
        self._listener_loop: asyncio.AbstractEventLoop | None = None
        self._redis: Redis | None = None

    def _ensure_listener(self, redis: Redis) -> None:
        loop = asyncio.get_running_loop()
        if (
            self._listener_task is not None
            and not self._listener_task.done()
            and self._listener_loop is loop
            and self._redis is redis
        ):
            return
        self._redis = redis
        self._listener_loop = loop
        self._listener_task = loop.create_task(self._run_listener(redis))

    async def _run_listener(self, redis: Redis) -> None:
        pattern = f"{TRACKING_CHANNEL_PREFIX}*"
        while True:
            pubsub = redis.pubsub(ignore_subscribe_messages=True)
            try:
                await pubsub.psubscribe(pattern)
                async for message in pubsub.listen():
                    if message.get("type") != "pmessage":
                        continue
                    channel = str(message.get("channel") or "")
                    order_id = channel.removeprefix(TRACKING_CHANNEL_PREFIX)
                    queues = self._subscribers.get(order_id)
                    if not queues:
                        continue
                    raw = message.get("data")
                    if not isinstance(raw, str):
                        continue
                    for q in tuple(queues):
                        if q.full():
                            with suppress(asyncio.QueueEmpty):
                                q.get_nowait()
                        with suppress(asyncio.QueueFull):
                            q.put_nowait(raw)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(
                    "TrackingHub Redis PSUBSCRIBE interrupted; reconnecting",
                    extra={"event_type": "tracking_hub_reconnect", "error": str(exc)},
                )
                await asyncio.sleep(1.0)
            finally:
                with suppress(Exception):
                    await pubsub.punsubscribe(pattern)
                with suppress(Exception):
                    await pubsub.aclose()

    def subscribe(self, redis: Redis, order_id: uuid.UUID | str) -> asyncio.Queue[str]:
        self._ensure_listener(redis)
        q: asyncio.Queue[str] = asyncio.Queue(maxsize=self._max_queue_size)
        self._subscribers[str(order_id)].add(q)
        return q

    def unsubscribe(self, order_id: uuid.UUID | str, q: asyncio.Queue[str]) -> None:
        oid = str(order_id)
        queues = self._subscribers.get(oid)
        if not queues:
            return
        queues.discard(q)
        if not queues:
            self._subscribers.pop(oid, None)


_tracking_hub = TrackingHub()


def get_tracking_hub() -> TrackingHub:
    return _tracking_hub
