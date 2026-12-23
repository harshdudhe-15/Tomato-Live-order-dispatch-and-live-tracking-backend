from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query
from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import AuthenticatedActor, require_roles
from app.core.metrics import (
    ONLINE_RIDERS_GAUGE,
    OUTBOX_BACKLOG_GAUGE,
    PENDING_OFFERS_GAUGE,
    READY_UNASSIGNED_ORDERS,
)
from app.db.redis import get_redis
from app.db.session import get_db
from app.models import (
    Assignment,
    AssignmentStatus,
    DelayClassification,
    DeliveryBatch,
    OfferStatus,
    Order,
    OrderStatus,
    Rider,
    RiderOffer,
    UserRole,
)
from app.services.location_service import count_online_riders
from app.services.outbox_service import count_unpublished_outbox
from app.services.surge_service import compute_surge_zones

router = APIRouter(prefix="/api/admin", tags=["Admin Operations"])


@router.get("/metrics", summary="Operational dispatch and fleet metrics (admin only)")
async def admin_metrics(
    actor: AuthenticatedActor = Depends(require_roles(UserRole.ADMIN)),
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict[str, Any]:
    now_db = (await session.execute(select(func.clock_timestamp()))).scalar_one()

    ready_unassigned = int(
        (
            await session.execute(
                select(func.count(Order.id)).where(
                    Order.status == OrderStatus.READY.value,
                    Order.rider_id.is_(None),
                )
            )
        ).scalar_one()
        or 0
    )
    pending_offers = int(
        (
            await session.execute(
                select(func.count(RiderOffer.id)).where(
                    RiderOffer.status == OfferStatus.PENDING.value,
                    RiderOffer.expires_at > now_db,
                )
            )
        ).scalar_one()
        or 0
    )
    expired_offers = int(
        (
            await session.execute(
                select(func.count(RiderOffer.id)).where(RiderOffer.status == OfferStatus.EXPIRED.value)
            )
        ).scalar_one()
        or 0
    )
    active_assignments = int(
        (
            await session.execute(
                select(func.count(Assignment.id)).where(Assignment.status == AssignmentStatus.ACTIVE.value)
            )
        ).scalar_one()
        or 0
    )
    total_capacity = int(
        (
            await session.execute(
                select(func.coalesce(func.sum(Rider.capacity - Rider.active_load - Rider.reserved_load), 0)).where(
                    Rider.is_active.is_(True),
                    Rider.is_online.is_(True),
                )
            )
        ).scalar_one()
        or 0
    )
    outbox_backlog = await count_unpublished_outbox(session)
    online_riders = await count_online_riders(redis)

    # Refresh Prometheus gauges
    READY_UNASSIGNED_ORDERS.set(ready_unassigned)
    PENDING_OFFERS_GAUGE.set(pending_offers)
    ONLINE_RIDERS_GAUGE.set(online_riders)
    OUTBOX_BACKLOG_GAUGE.set(outbox_backlog)

    orders_by_status_rows = (
        await session.execute(select(Order.status, func.count(Order.id)).group_by(Order.status))
    ).all()
    orders_by_status = {row[0]: int(row[1]) for row in orders_by_status_rows}

    return {
        "ready_unassigned_orders": ready_unassigned,
        "pending_offers": pending_offers,
        "expired_offers": expired_offers,
        "active_assignments": active_assignments,
        "online_riders": online_riders,
        "available_rider_capacity": total_capacity,
        "outbox_backlog": outbox_backlog,
        "orders_by_status": orders_by_status,
        "timestamp": now_db.isoformat(),
    }


@router.get("/delays", summary="Recent operational delay classifications (admin only)")
async def admin_delays(
    limit: int = Query(default=100, ge=1, le=500),
    actor: AuthenticatedActor = Depends(require_roles(UserRole.ADMIN)),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    rows = list(
        (
            await session.execute(
                select(DelayClassification)
                .order_by(DelayClassification.classified_at.desc())
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    counts_rows = (
        await session.execute(
            select(DelayClassification.reason, func.count(DelayClassification.id)).group_by(
                DelayClassification.reason
            )
        )
    ).all()
    return {
        "summary_by_reason": {r[0]: int(r[1]) for r in counts_rows},
        "classifications": [
            {
                "id": str(row.id),
                "order_id": str(row.order_id),
                "reason": row.reason,
                "severity": row.severity,
                "evidence": row.evidence,
                "classified_at": row.classified_at.isoformat(),
            }
            for row in rows
        ],
    }


@router.get("/surge", summary="City-zone demand/supply surge status (admin only)")
async def admin_surge(
    actor: AuthenticatedActor = Depends(require_roles(UserRole.ADMIN)),
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict[str, Any]:
    zones = await compute_surge_zones(session, redis)
    return {
        "zones": zones,
        "total_zones": len(zones),
    }


@router.get("/batches", summary="Active and planned multi-order delivery batches (admin only)")
async def admin_batches(
    limit: int = Query(default=50, ge=1, le=200),
    actor: AuthenticatedActor = Depends(require_roles(UserRole.ADMIN)),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    rows = list(
        (
            await session.execute(
                select(DeliveryBatch).order_by(DeliveryBatch.created_at.desc()).limit(limit)
            )
        )
        .scalars()
        .all()
    )
    return {
        "batches": [
            {
                "id": str(b.id),
                "rider_id": str(b.rider_id) if b.rider_id else None,
                "status": b.status,
                "route_stops": b.route_stops,
                "total_distance_km": b.total_distance_km,
                "estimated_duration_seconds": b.estimated_duration_seconds,
                "detour_ratio": b.detour_ratio,
                "created_at": b.created_at.isoformat(),
            }
            for b in rows
        ]
    }
