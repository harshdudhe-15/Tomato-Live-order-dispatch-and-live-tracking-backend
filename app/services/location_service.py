from __future__ import annotations

import math
import time
import uuid
from collections.abc import Awaitable
from datetime import UTC, datetime
from typing import Any, cast

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import BusinessRuleError, DependencyUnavailableError
from app.core.logging import get_logger
from app.models import Assignment, AssignmentStatus, DeliveryBatch, Order, OrderStatus, Rider
from app.services.eta_service import calculate_order_eta, smooth_speed
from app.services.tracking_service import (
    publish_tracking_event,
    rider_active_orders_key,
    set_rider_active_order,
    tracking_phase_for_order,
)
from app.utils.geo import REDIS_GEO_MAX_LAT, REDIS_GEO_MIN_LAT

logger = get_logger(__name__)

GEO_RIDERS_KEY = "geo:riders"
RIDER_LOCATION_PREFIX = "rider:location:"
RIDER_PRESENCE_PREFIX = "rider:presence:"
RIDERS_LAST_SEEN_KEY = "riders:last_seen"

# Atomic Redis Lua script for rider location ingestion:
# - Rejects older client-timestamped pings from overwriting newer state.
# - Updates GEO index, latest location hash, 60s presence TTL, and last_seen ZSET.
# - Returns {updated(1|0), prev_smoothed_speed_or_empty}.
INGEST_LOCATION_LUA = """
local geo_key = KEYS[1]
local loc_key = KEYS[2]
local presence_key = KEYS[3]
local last_seen_key = KEYS[4]

local rider_id = ARGV[1]
local lng = ARGV[2]
local lat = ARGV[3]
local speed = ARGV[4]
local heading = ARGV[5]
local client_ts = tonumber(ARGV[6])
local server_ts = tonumber(ARGV[7])
local server_iso = ARGV[8]
local presence_ttl = tonumber(ARGV[9])
local alpha = tonumber(ARGV[10])
local default_speed = tonumber(ARGV[11])
local min_speed = tonumber(ARGV[12])
local max_speed = tonumber(ARGV[13])

local existing_client_ts = redis.call('HGET', loc_key, 'client_ts')
if existing_client_ts and client_ts < tonumber(existing_client_ts) then
    -- Stale ping: do not overwrite newer coordinates, still return current presence.
    return {0, redis.call('HGET', loc_key, 'smoothed_speed') or ''}
end

local prev_smoothed = tonumber(redis.call('HGET', loc_key, 'smoothed_speed'))
local smoothed = default_speed
local numeric_speed = tonumber(speed)
if numeric_speed and numeric_speed > 0 then
    local clamped = math.max(min_speed, math.min(max_speed, numeric_speed))
    if prev_smoothed and prev_smoothed > 0 then
        smoothed = alpha * clamped + (1.0 - alpha) * prev_smoothed
    else
        smoothed = clamped
    end
    smoothed = math.max(min_speed, math.min(max_speed, smoothed))
elseif prev_smoothed and prev_smoothed > 0 then
    smoothed = prev_smoothed
end

redis.call('GEOADD', geo_key, lng, lat, rider_id)
redis.call(
    'HSET',
    loc_key,
    'lat', lat,
    'lng', lng,
    'speed', speed,
    'smoothed_speed', string.format('%.2f', smoothed),
    'heading', heading,
    'client_ts', tostring(client_ts),
    'server_ts', tostring(server_ts),
    'updated_at', server_iso
)
redis.call('EXPIRE', loc_key, math.max(presence_ttl * 5, 300))
redis.call('SET', presence_key, '1', 'EX', presence_ttl)
redis.call('ZADD', last_seen_key, server_ts, rider_id)
return {1, string.format('%.2f', smoothed)}
"""

# Race-safe stale rider removal: only removes GEO entry & last_seen entry if the
# rider's last_seen score is STILL strictly below cutoff at execution time.
EVICT_STALE_RIDER_LUA = """
local geo_key = KEYS[1]
local last_seen_key = KEYS[2]
local presence_key = KEYS[3]
local rider_id = ARGV[1]
local cutoff_ts = tonumber(ARGV[2])

local last_seen = redis.call('ZSCORE', last_seen_key, rider_id)
if not last_seen then
    return 0
end
if tonumber(last_seen) > cutoff_ts then
    -- Rider sent a fresh ping concurrently; do not evict!
    return 0
end
if redis.call('EXISTS', presence_key) == 1 then
    return 0
end
redis.call('ZREM', geo_key, rider_id)
redis.call('ZREM', last_seen_key, rider_id)
return 1
"""


def _parse_client_timestamp(ts: datetime | float | int | None, server_ts: float) -> float:
    settings = get_settings()
    if ts is None:
        return server_ts
    if isinstance(ts, datetime):
        parsed = ts.astimezone(UTC).timestamp() if ts.tzinfo else ts.replace(tzinfo=UTC).timestamp()
    else:
        parsed = float(ts)
    if not math.isfinite(parsed):
        raise BusinessRuleError("Timestamp must be finite.", code="INVALID_TIMESTAMP")
    if parsed > server_ts + settings.rider_ping_future_skew_seconds:
        raise BusinessRuleError(
            "Location timestamp is too far in the future.",
            code="TIMESTAMP_OUT_OF_BOUNDS",
        )
    if server_ts - parsed > settings.rider_ping_max_age_seconds:
        # Allowed to pass into stale check so caller gets a clean stale_ignored response
        return parsed
    return parsed


async def seed_rider_location(
    redis: Redis,
    rider_id: uuid.UUID | str,
    lat: float,
    lng: float,
    speed: float = 0.0,
    heading: float = 0.0,
) -> None:
    """Efficient helper used during eval actor creation to mark riders online in Redis."""
    settings = get_settings()
    rid = str(rider_id)
    now_ts = time.time()
    now_iso = datetime.now(UTC).isoformat()
    await cast(
        Awaitable[Any],
        redis.eval(
            INGEST_LOCATION_LUA,
            4,
            GEO_RIDERS_KEY,
            f"{RIDER_LOCATION_PREFIX}{rid}",
            f"{RIDER_PRESENCE_PREFIX}{rid}",
            RIDERS_LAST_SEEN_KEY,
            rid,
            str(lng),
            str(lat),
            str(speed),
            str(heading),
            str(now_ts),
            str(now_ts),
            now_iso,
            str(settings.rider_offline_seconds),
            str(settings.eta_speed_smoothing_alpha),
            str(settings.eta_default_speed_kmh),
            str(settings.eta_min_speed_kmh),
            str(settings.eta_max_speed_kmh),
        ),
    )


async def seed_rider_locations_bulk(
    redis: Redis,
    entries: list[tuple[str, float, float]],
) -> None:
    """Pipeline bulk rider seeding for fast eval actor creation."""
    if not entries:
        return
    settings = get_settings()
    now_ts = time.time()
    now_iso = datetime.now(UTC).isoformat()
    pipe = redis.pipeline(transaction=False)
    for rid, lat, lng in entries:
        pipe.geoadd(GEO_RIDERS_KEY, (lng, lat, rid))
        pipe.hset(
            f"{RIDER_LOCATION_PREFIX}{rid}",
            mapping={
                "lat": str(lat),
                "lng": str(lng),
                "speed": "0",
                "smoothed_speed": str(settings.eta_default_speed_kmh),
                "heading": "0",
                "client_ts": str(now_ts),
                "server_ts": str(now_ts),
                "updated_at": now_iso,
            },
        )
        pipe.expire(f"{RIDER_LOCATION_PREFIX}{rid}", max(settings.rider_offline_seconds * 5, 300))
        pipe.set(f"{RIDER_PRESENCE_PREFIX}{rid}", "1", ex=settings.rider_offline_seconds)
        pipe.zadd(RIDERS_LAST_SEEN_KEY, {rid: now_ts})
    await pipe.execute()


async def ingest_rider_location(
    *,
    redis: Redis,
    session: AsyncSession,
    rider_id: uuid.UUID,
    lat: float,
    lng: float,
    speed: float | None = None,
    heading: float | None = None,
    timestamp: datetime | float | int | None = None,
) -> dict[str, Any]:
    """Ingest a rider GPS ping into Redis without writing every ping to PostgreSQL."""
    if lat < REDIS_GEO_MIN_LAT or lat > REDIS_GEO_MAX_LAT:
        raise BusinessRuleError(
            f"Latitude must be within Redis GEO supported bounds [{REDIS_GEO_MIN_LAT}, {REDIS_GEO_MAX_LAT}].",
            code="LATITUDE_OUT_OF_GEO_RANGE",
        )

    settings = get_settings()
    now = datetime.now(UTC)
    server_ts = now.timestamp()
    server_iso = now.isoformat()
    client_ts = _parse_client_timestamp(timestamp, server_ts)
    rid = str(rider_id)

    try:
        res = await cast(
            Awaitable[Any],
            redis.eval(
                INGEST_LOCATION_LUA,
                4,
                GEO_RIDERS_KEY,
                f"{RIDER_LOCATION_PREFIX}{rid}",
                f"{RIDER_PRESENCE_PREFIX}{rid}",
                RIDERS_LAST_SEEN_KEY,
                rid,
                str(lng),
                str(lat),
                str(speed) if speed is not None else "",
                str(heading) if heading is not None else "",
                str(client_ts),
                str(server_ts),
                server_iso,
                str(settings.rider_offline_seconds),
                str(settings.eta_speed_smoothing_alpha),
                str(settings.eta_default_speed_kmh),
                str(settings.eta_min_speed_kmh),
                str(settings.eta_max_speed_kmh),
            ),
        )
        updated = int(res[0]) == 1
        smoothed_speed = float(res[1]) if res[1] else smooth_speed(None, speed)
    except Exception as exc:
        logger.error("Redis error during location ingestion", extra={"rider_id": rid, "error": str(exc)})
        raise DependencyUnavailableError("Location service temporarily unavailable.") from exc

    notified = 0
    if updated:
        # Mark rider online in DB ONLY if they were previously marked offline (rare transition).
        # Normal pings do NOT write to PostgreSQL.
        active_order_ids: set[str] = set()
        try:
            cached = await cast(Awaitable[set[str]], redis.smembers(rider_active_orders_key(rid)))
            active_order_ids = {str(x) for x in cached} if cached else set()
        except Exception:
            active_order_ids = set()

        if active_order_ids:
            parsed_ids = []
            for oid in active_order_ids:
                try:
                    parsed_ids.append(uuid.UUID(oid))
                except ValueError:
                    continue
            if parsed_ids:
                orders = list(
                    (
                        await session.execute(
                            select(Order).where(
                                Order.id.in_(parsed_ids),
                                Order.rider_id == rider_id,
                                Order.status.in_([OrderStatus.READY.value, OrderStatus.PICKED_UP.value]),
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
                batch_ids = {o.batch_id for o in orders if o.batch_id is not None}
                batches: dict[uuid.UUID, DeliveryBatch] = {}
                if batch_ids:
                    for b in (
                        await session.execute(
                            select(DeliveryBatch).where(DeliveryBatch.id.in_(batch_ids))
                        )
                    ).scalars().all():
                        batches[b.id] = b

                for order in orders:
                    b_stops = batches[order.batch_id].route_stops if order.batch_id in batches else None
                    eta = calculate_order_eta(
                        order_status=order.status,
                        pickup_lat=order.pickup_latitude,
                        pickup_lng=order.pickup_longitude,
                        delivery_lat=order.delivery_latitude,
                        delivery_lng=order.delivery_longitude,
                        rider_lat=lat,
                        rider_lng=lng,
                        rider_speed_kmh=smoothed_speed,
                        batch_stops=b_stops,
                        order_id=str(order.id),
                    )
                    payload = {
                        "order_id": str(order.id),
                        "status": order.status,
                        "rider_id": rid,
                        "rider_location": {"lat": lat, "lng": lng},
                        "rider_online": True,
                        "speed_kmh": smoothed_speed,
                        "heading": heading,
                        "eta_seconds": eta.eta_seconds,
                        "estimated_delivery_at": eta.estimated_delivery_at,
                        "distance_remaining_km": eta.distance_remaining_km,
                        "tracking_phase": tracking_phase_for_order(order.status, rider_id, True),
                        "timestamp": server_iso,
                        "version": order.version,
                    }
                    await publish_tracking_event(redis, order.id, "tracking", payload)
                    notified += 1

    return {
        "rider_id": rid,
        "accepted": updated,
        "stale_ignored": not updated,
        "lat": lat,
        "lng": lng,
        "online": True,
        "server_timestamp": server_iso,
        "notified_orders": notified,
    }


async def is_rider_online(redis: Redis, rider_id: uuid.UUID | str) -> bool:
    try:
        return bool(await redis.exists(f"{RIDER_PRESENCE_PREFIX}{rider_id}"))
    except Exception:
        return False


async def get_rider_location(redis: Redis, rider_id: uuid.UUID | str) -> dict[str, Any] | None:
    try:
        rid = str(rider_id)
        pipe = redis.pipeline(transaction=False)
        pipe.exists(f"{RIDER_PRESENCE_PREFIX}{rid}")
        pipe.hgetall(f"{RIDER_LOCATION_PREFIX}{rid}")
        presence, data = await pipe.execute()
        if not data or "lat" not in data or "lng" not in data:
            return None
        return {
            "rider_id": rid,
            "lat": float(data["lat"]),
            "lng": float(data["lng"]),
            "speed": float(data["speed"]) if data.get("speed") else None,
            "smoothed_speed": float(data["smoothed_speed"]) if data.get("smoothed_speed") else None,
            "heading": float(data["heading"]) if data.get("heading") else None,
            "online": bool(presence),
            "updated_at": data.get("updated_at"),
            "server_ts": float(data["server_ts"]) if data.get("server_ts") else None,
        }
    except Exception as exc:
        logger.warning("Failed to read rider location", extra={"rider_id": str(rider_id), "error": str(exc)})
        return None


async def search_nearest_riders(
    redis: Redis,
    lat: float,
    lng: float,
    radius_km: float,
    count: int = 50,
) -> list[tuple[str, float]]:
    """Query Redis GEOSEARCH returning [(rider_id, distance_km)] sorted ascending."""
    try:
        results = await redis.geosearch(
            name=GEO_RIDERS_KEY,
            longitude=lng,
            latitude=lat,
            radius=radius_km,
            unit="km",
            withdist=True,
            sort="ASC",
            count=count,
        )
        out: list[tuple[str, float]] = []
        for item in results:
            rid, dist = item[0], float(item[1])
            out.append((str(rid), round(dist, 4)))
        return out
    except Exception as exc:
        logger.error("Redis GEOSEARCH failed", extra={"error": str(exc)})
        return []


async def filter_online_rider_ids(redis: Redis, rider_ids: list[str]) -> set[str]:
    if not rider_ids:
        return set()
    pipe = redis.pipeline(transaction=False)
    for rid in rider_ids:
        pipe.exists(f"{RIDER_PRESENCE_PREFIX}{rid}")
    statuses = await pipe.execute()
    return {rid for rid, exists in zip(rider_ids, statuses, strict=False) if exists}


async def count_online_riders(redis: Redis) -> int:
    settings = get_settings()
    cutoff = time.time() - settings.rider_offline_seconds
    try:
        return int(await redis.zcount(RIDERS_LAST_SEEN_KEY, cutoff, "+inf"))
    except Exception:
        return 0


async def evict_stale_riders(redis: Redis) -> list[str]:
    """Race-safely evict riders silent for >= RIDER_OFFLINE_SECONDS."""
    settings = get_settings()
    cutoff = time.time() - settings.rider_offline_seconds
    stale_candidates = await redis.zrangebyscore(RIDERS_LAST_SEEN_KEY, "-inf", cutoff, start=0, num=200)
    evicted: list[str] = []
    for rid in stale_candidates:
        removed = await cast(
            Awaitable[Any],
            redis.eval(
                EVICT_STALE_RIDER_LUA,
                3,
                GEO_RIDERS_KEY,
                RIDERS_LAST_SEEN_KEY,
                f"{RIDER_PRESENCE_PREFIX}{rid}",
                rid,
                str(cutoff),
            ),
        )
        if int(removed) == 1:
            evicted.append(str(rid))
    return evicted


async def reconcile_rider_online_orders_cache(session: AsyncSession, redis: Redis) -> int:
    """Rebuild rider -> active orders mapping from PostgreSQL for recovery."""
    rows = (
        await session.execute(
            select(Assignment.rider_id, Assignment.order_id)
            .join(Order, Order.id == Assignment.order_id)
            .where(
                Assignment.status == AssignmentStatus.ACTIVE.value,
                Order.status.in_([OrderStatus.READY.value, OrderStatus.PICKED_UP.value]),
            )
        )
    ).all()
    count = 0
    for rider_id, order_id in rows:
        await set_rider_active_order(redis, rider_id, order_id)
        count += 1
    return count


async def ensure_rider_online_flag(session: AsyncSession, rider_id: uuid.UUID) -> None:
    rider = (await session.execute(select(Rider).where(Rider.id == rider_id))).scalar_one_or_none()
    if rider is not None and not rider.is_online:
        rider.is_online = True
        await session.commit()
