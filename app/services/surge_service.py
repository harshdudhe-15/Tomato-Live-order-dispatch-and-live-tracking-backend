from __future__ import annotations

import json
import time
from collections import defaultdict
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models import Order, OrderStatus, Rider
from app.utils.geo import zone_bounds, zone_id_for_coords

SURGE_CACHE_KEY = "cache:surge_zones"
SURGE_CACHE_TTL_SECONDS = 5.0

# Lightweight in-process cache prevents full-table scans on every dispatch & tracking call.
_local_surge_cache: tuple[float, list[dict[str, Any]], dict[str, str]] | None = None


def invalidate_surge_cache() -> None:
    global _local_surge_cache
    _local_surge_cache = None


def classify_surge_level(ratio: float) -> str:
    settings = get_settings()
    if ratio >= settings.surge_high_threshold:
        return "HIGH_DEMAND"
    if ratio >= settings.surge_busy_threshold:
        return "BUSY"
    return "NORMAL"


def dispatch_priority_score(
    ready_at: datetime | None,
    surge_level: str,
    now: datetime | None = None,
) -> float:
    """Higher score = higher dispatch priority.

    Combines surge demand boost with age-based anti-starvation weighting so
    low-demand orders waiting longer always rise in priority.
    """
    current = now or datetime.now(UTC)
    age_seconds = max(0.0, (current - ready_at).total_seconds()) if ready_at else 0.0
    surge_boost = {"HIGH_DEMAND": 90.0, "BUSY": 40.0, "NORMAL": 0.0}.get(surge_level, 0.0)
    # Age dominates after ~90s, guaranteeing zero starvation of NORMAL-zone orders.
    return age_seconds + surge_boost


def effective_dispatch_radius_km(surge_level: str) -> float:
    settings = get_settings()
    base = settings.dispatch_radius_km
    if not settings.enable_surge:
        return base
    if surge_level == "HIGH_DEMAND":
        return min(settings.dispatch_max_radius_km, round(base * settings.surge_radius_multiplier, 2))
    if surge_level == "BUSY":
        return min(settings.dispatch_max_radius_km, round(base * ((settings.surge_radius_multiplier + 1.0) / 2.0), 2))
    return base


async def compute_surge_zones(
    session: AsyncSession,
    redis: Redis,
    *,
    use_cache: bool = False,
) -> list[dict[str, Any]]:
    """Compute city-zone demand/supply ratio across active grid cells.

    Uses lean column projections + optional 5s TTL cache to avoid repeated
    full-table scans and 200+ Redis calls during burst dispatch.
    """
    global _local_surge_cache
    now_mono = time.monotonic()
    if use_cache and _local_surge_cache is not None and (now_mono - _local_surge_cache[0]) < SURGE_CACHE_TTL_SECONDS:
        return _local_surge_cache[1]

    if use_cache:
        try:
            cached_raw = await redis.get(SURGE_CACHE_KEY)
            if cached_raw:
                zones = json.loads(cached_raw)
                level_map = {str(z["zone_id"]): str(z["surge_level"]) for z in zones}
                _local_surge_cache = (now_mono, zones, level_map)
                return zones
        except Exception:
            pass

    settings = get_settings()
    grid = settings.surge_grid_degrees

    # Scalar column projections only (far lighter than hydrating full ORM Order/Rider rows)
    ready_coords = (
        await session.execute(
            select(Order.pickup_latitude, Order.pickup_longitude).where(
                Order.status == OrderStatus.READY.value,
                Order.rider_id.is_(None),
            )
        )
    ).all()

    demand_by_zone: dict[str, int] = defaultdict(int)
    for lat, lng in ready_coords:
        zid = zone_id_for_coords(lat, lng, grid)
        demand_by_zone[zid] += 1

    rider_rows = (
        await session.execute(
            select(Rider.id, Rider.capacity, Rider.active_load, Rider.reserved_load).where(
                Rider.is_active.is_(True),
                Rider.is_online.is_(True),
            )
        )
    ).all()

    supply_by_zone: dict[str, int] = defaultdict(int)
    available_riders = [
        (rid, cap - active - reserved)
        for rid, cap, active, reserved in rider_rows
        if (cap - active - reserved) > 0
    ]
    if available_riders:
        pipe = redis.pipeline(transaction=False)
        for rid, _ in available_riders:
            pipe.exists(f"rider:presence:{rid}")
            pipe.hmget(f"rider:location:{rid}", "lat", "lng")
        results = await pipe.execute()
        for idx, (_, avail) in enumerate(available_riders):
            exists = results[idx * 2]
            coords = results[idx * 2 + 1]
            if not exists or not coords or coords[0] is None or coords[1] is None:
                continue
            zid = zone_id_for_coords(float(coords[0]), float(coords[1]), grid)
            supply_by_zone[zid] += avail

    all_zones = sorted(set(demand_by_zone.keys()) | set(supply_by_zone.keys()))
    zones: list[dict[str, Any]] = []
    for zid in all_zones:
        demand = demand_by_zone[zid]
        supply = supply_by_zone[zid]
        ratio = round(demand / max(supply, 1), 3)
        level = classify_surge_level(ratio)
        zones.append(
            {
                "zone_id": zid,
                "bounds": zone_bounds(zid, grid),
                "ready_unassigned_orders": demand,
                "available_rider_capacity": supply,
                "demand_supply_ratio": ratio,
                "surge_level": level,
                "dispatch_radius_km": effective_dispatch_radius_km(level),
            }
        )
    zones.sort(key=lambda z: (-z["demand_supply_ratio"], -z["ready_unassigned_orders"]))

    level_map = {z["zone_id"]: z["surge_level"] for z in zones}
    _local_surge_cache = (now_mono, zones, level_map)
    if use_cache:
        with suppress(Exception):
            await redis.set(SURGE_CACHE_KEY, json.dumps(zones), ex=int(SURGE_CACHE_TTL_SECONDS))
    return zones


async def get_zone_surge_map(session: AsyncSession, redis: Redis) -> dict[str, str]:
    """Return cached {zone_id: surge_level} map for batch priority scoring."""
    global _local_surge_cache
    settings = get_settings()
    if not settings.enable_surge:
        return {}
    now_mono = time.monotonic()
    if _local_surge_cache is not None and (now_mono - _local_surge_cache[0]) < SURGE_CACHE_TTL_SECONDS:
        return _local_surge_cache[2]
    await compute_surge_zones(session, redis, use_cache=True)
    return _local_surge_cache[2] if _local_surge_cache is not None else {}


async def get_zone_surge_level(
    session: AsyncSession, redis: Redis, lat: float, lng: float
) -> str:
    settings = get_settings()
    if not settings.enable_surge:
        return "NORMAL"
    target_zone = zone_id_for_coords(lat, lng, settings.surge_grid_degrees)
    level_map = await get_zone_surge_map(session, redis)
    return level_map.get(target_zone, "NORMAL")
