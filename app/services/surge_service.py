from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models import Order, OrderStatus, Rider
from app.utils.geo import zone_bounds, zone_id_for_coords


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


async def compute_surge_zones(session: AsyncSession, redis: Redis) -> list[dict[str, Any]]:
    """Compute city-zone demand/supply ratio across active grid cells."""
    settings = get_settings()
    grid = settings.surge_grid_degrees

    ready_orders = list(
        (
            await session.execute(
                select(Order).where(
                    Order.status == OrderStatus.READY.value,
                    Order.rider_id.is_(None),
                )
            )
        )
        .scalars()
        .all()
    )

    demand_by_zone: dict[str, int] = defaultdict(int)
    for order in ready_orders:
        zid = zone_id_for_coords(order.pickup_latitude, order.pickup_longitude, grid)
        demand_by_zone[zid] += 1

    # Supply: available capacity of online active riders per zone.
    supply_by_zone: dict[str, int] = defaultdict(int)
    riders = list(
        (
            await session.execute(
                select(Rider).where(Rider.is_active.is_(True), Rider.is_online.is_(True))
            )
        )
        .scalars()
        .all()
    )

    if riders:
        pipe = redis.pipeline(transaction=False)
        for r in riders:
            pipe.exists(f"rider:presence:{r.id}")
            pipe.hmget(f"rider:location:{r.id}", "lat", "lng")
        results = await pipe.execute()
        for idx, r in enumerate(riders):
            exists = results[idx * 2]
            coords = results[idx * 2 + 1]
            if not exists or not coords or coords[0] is None or coords[1] is None:
                continue
            avail = max(0, r.capacity - r.active_load - r.reserved_load)
            if avail > 0:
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
    return zones


async def get_zone_surge_level(
    session: AsyncSession, redis: Redis, lat: float, lng: float
) -> str:
    settings = get_settings()
    if not settings.enable_surge:
        return "NORMAL"
    target_zone = zone_id_for_coords(lat, lng, settings.surge_grid_degrees)
    zones = await compute_surge_zones(session, redis)
    for z in zones:
        if z["zone_id"] == target_zone:
            return str(z["surge_level"])
    return "NORMAL"
