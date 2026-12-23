from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models import (
    DelayClassification,
    DelayReason,
    DelaySeverity,
    DeliveryBatch,
    OfferStatus,
    Order,
    OrderStatus,
    PaymentStatus,
    RiderOffer,
)
from app.services.location_service import is_rider_online


@dataclass(frozen=True)
class DelayResult:
    reason: str
    severity: str
    evidence: dict[str, Any]


async def classify_order_delay(
    session: AsyncSession,
    redis: Redis | None,
    order: Order,
    *,
    persist: bool = True,
) -> DelayResult:
    """Deterministically classify operational delay using authoritative timestamps and state.

    Never claims traffic congestion without real external traffic telemetry.
    """
    settings = get_settings()
    now = datetime.now(UTC)

    def _age_s(ts: datetime | None) -> float:
        if ts is None:
            return 0.0
        t = ts.astimezone(UTC) if ts.tzinfo else ts.replace(tzinfo=UTC)
        return max(0.0, (now - t).total_seconds())

    result: DelayResult

    if order.status in (OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value):
        result = DelayResult(
            reason=DelayReason.NONE.value,
            severity=DelaySeverity.LOW.value,
            evidence={"status": order.status, "terminal": True},
        )
    elif order.status == OrderStatus.PLACED.value:
        placed_age = _age_s(order.placed_at)
        if order.payment_status != PaymentStatus.PAID.value and placed_age >= settings.delay_payment_pending_seconds:
            result = DelayResult(
                reason=DelayReason.PAYMENT_PENDING.value,
                severity=DelaySeverity.MEDIUM.value,
                evidence={
                    "payment_status": order.payment_status,
                    "seconds_since_placed": round(placed_age, 1),
                    "threshold_seconds": settings.delay_payment_pending_seconds,
                },
            )
        elif order.payment_status == PaymentStatus.PAID.value and placed_age >= settings.delay_acceptance_seconds:
            result = DelayResult(
                reason=DelayReason.RESTAURANT_ACCEPTANCE_DELAY.value,
                severity=DelaySeverity.MEDIUM.value,
                evidence={
                    "seconds_since_placed": round(placed_age, 1),
                    "threshold_seconds": settings.delay_acceptance_seconds,
                },
            )
        else:
            result = DelayResult(
                reason=DelayReason.NONE.value,
                severity=DelaySeverity.LOW.value,
                evidence={
                    "payment_status": order.payment_status,
                    "seconds_since_placed": round(placed_age, 1),
                },
            )

    elif order.status == OrderStatus.ACCEPTED.value:
        accepted_age = _age_s(order.accepted_at)
        if accepted_age >= settings.delay_preparation_seconds:
            severity = (
                DelaySeverity.HIGH.value
                if accepted_age >= settings.delay_preparation_seconds * 1.5
                else DelaySeverity.MEDIUM.value
            )
            result = DelayResult(
                reason=DelayReason.FOOD_PREPARATION_DELAY.value,
                severity=severity,
                evidence={
                    "seconds_since_accepted": round(accepted_age, 1),
                    "threshold_seconds": settings.delay_preparation_seconds,
                },
            )
        else:
            result = DelayResult(
                reason=DelayReason.NONE.value,
                severity=DelaySeverity.LOW.value,
                evidence={"seconds_since_accepted": round(accepted_age, 1)},
            )

    elif order.status == OrderStatus.READY.value:
        ready_age = _age_s(order.ready_at)
        expired_count = int(
            (
                await session.execute(
                    select(func.count(RiderOffer.id)).where(
                        RiderOffer.order_id == order.id,
                        RiderOffer.status == OfferStatus.EXPIRED.value,
                    )
                )
            ).scalar_one()
            or 0
        )

        if order.rider_id is not None:
            online = await is_rider_online(redis, order.rider_id) if redis is not None else True
            assigned_age = _age_s(order.assigned_at)
            if not online:
                result = DelayResult(
                    reason=DelayReason.RIDER_OFFLINE.value,
                    severity=DelaySeverity.HIGH.value,
                    evidence={
                        "rider_id": str(order.rider_id),
                        "rider_online": False,
                        "seconds_since_assigned": round(assigned_age, 1),
                    },
                )
            elif assigned_age >= settings.delay_pickup_seconds:
                result = DelayResult(
                    reason=DelayReason.PICKUP_DELAY.value,
                    severity=DelaySeverity.MEDIUM.value,
                    evidence={
                        "rider_id": str(order.rider_id),
                        "seconds_since_assigned": round(assigned_age, 1),
                        "threshold_seconds": settings.delay_pickup_seconds,
                    },
                )
            else:
                result = DelayResult(
                    reason=DelayReason.NONE.value,
                    severity=DelaySeverity.LOW.value,
                    evidence={"rider_id": str(order.rider_id), "seconds_since_assigned": round(assigned_age, 1)},
                )
        elif expired_count >= settings.delay_offer_timeout_count:
            result = DelayResult(
                reason=DelayReason.OFFER_TIMEOUT.value,
                severity=DelaySeverity.HIGH.value if expired_count >= 3 else DelaySeverity.MEDIUM.value,
                evidence={
                    "expired_offer_count": expired_count,
                    "threshold_count": settings.delay_offer_timeout_count,
                    "seconds_since_ready": round(ready_age, 1),
                },
            )
        elif (
            order.dispatch_wait_reason in ("NO_AVAILABLE_RIDER", "ALL_CANDIDATES_EXHAUSTED_RETRYING")
            or ready_age >= settings.delay_no_rider_seconds
        ):
            result = DelayResult(
                reason=DelayReason.NO_AVAILABLE_RIDER.value,
                severity=DelaySeverity.HIGH.value if ready_age >= 180 else DelaySeverity.MEDIUM.value,
                evidence={
                    "dispatch_wait_reason": order.dispatch_wait_reason,
                    "seconds_since_ready": round(ready_age, 1),
                    "expired_offer_count": expired_count,
                },
            )
        else:
            result = DelayResult(
                reason=DelayReason.NONE.value,
                severity=DelaySeverity.LOW.value,
                evidence={"seconds_since_ready": round(ready_age, 1), "expired_offer_count": expired_count},
            )

    elif order.status == OrderStatus.PICKED_UP.value:
        online = (
            await is_rider_online(redis, order.rider_id)
            if (redis is not None and order.rider_id is not None)
            else True
        )
        if not online:
            result = DelayResult(
                reason=DelayReason.RIDER_OFFLINE.value,
                severity=DelaySeverity.HIGH.value,
                evidence={
                    "rider_id": str(order.rider_id) if order.rider_id else None,
                    "rider_online": False,
                    "seconds_since_pickup": round(_age_s(order.picked_up_at), 1),
                },
            )
        elif order.batch_id is not None:
            batch = (
                await session.execute(select(DeliveryBatch).where(DeliveryBatch.id == order.batch_id))
            ).scalar_one_or_none()
            if batch is not None and batch.detour_ratio > 0.05 and _age_s(order.picked_up_at) > 600:
                result = DelayResult(
                    reason=DelayReason.BATCH_ROUTE_DELAY.value,
                    severity=DelaySeverity.LOW.value,
                    evidence={
                        "batch_id": str(order.batch_id),
                        "detour_ratio": batch.detour_ratio,
                        "seconds_since_pickup": round(_age_s(order.picked_up_at), 1),
                    },
                )
            else:
                result = DelayResult(
                    reason=DelayReason.NONE.value,
                    severity=DelaySeverity.LOW.value,
                    evidence={"batch_id": str(order.batch_id), "seconds_since_pickup": round(_age_s(order.picked_up_at), 1)},
                )
        elif order.estimated_delivery_at is not None:
            overdue = _age_s(order.estimated_delivery_at)
            if overdue >= settings.delay_delivery_buffer_seconds:
                result = DelayResult(
                    reason=DelayReason.DELIVERY_DELAY.value,
                    severity=DelaySeverity.HIGH.value if overdue >= 600 else DelaySeverity.MEDIUM.value,
                    evidence={
                        "seconds_past_eta": round(overdue, 1),
                        "estimated_delivery_at": order.estimated_delivery_at.isoformat(),
                    },
                )
            else:
                result = DelayResult(
                    reason=DelayReason.NONE.value,
                    severity=DelaySeverity.LOW.value,
                    evidence={"seconds_since_pickup": round(_age_s(order.picked_up_at), 1)},
                )
        else:
            result = DelayResult(
                reason=DelayReason.NONE.value,
                severity=DelaySeverity.LOW.value,
                evidence={"seconds_since_pickup": round(_age_s(order.picked_up_at), 1)},
            )
    else:
        result = DelayResult(
            reason=DelayReason.UNKNOWN.value,
            severity=DelaySeverity.LOW.value,
            evidence={"status": order.status},
        )

    if persist and result.reason != DelayReason.NONE.value:
        session.add(
            DelayClassification(
                id=uuid.uuid4(),
                order_id=order.id,
                reason=result.reason,
                severity=result.severity,
                evidence=result.evidence,
            )
        )
        await session.commit()

    return result
