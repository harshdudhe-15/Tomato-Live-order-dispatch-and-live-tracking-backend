from __future__ import annotations

import uuid
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.ai.delay_classifier import classify_order_delay
from app.core.errors import AuthorizationError
from app.models import (
    Assignment,
    AssignmentStatus,
    OfferStatus,
    Order,
    OrderStatusHistory,
    Payment,
    RiderOffer,
    UserRole,
)
from app.services.location_service import get_rider_location
from app.services.tracking_service import build_tracking_snapshot


class SupportToolContext:
    """Authorized, single-order-scoped execution context for AI support tools.

    Prevents any prompt-injected tool call from inspecting another customer's order.
    """

    def __init__(
        self,
        *,
        session: AsyncSession,
        redis: Redis | None,
        allowed_order: Order,
        role: str,
        actor_id: uuid.UUID,
    ) -> None:
        self.session = session
        self.redis = redis
        self.allowed_order = allowed_order
        self.allowed_order_id = str(allowed_order.id)
        self.role = role
        self.actor_id = actor_id
        self.sources_used: list[str] = []
        self.tool_call_count = 0

    def _check_access(self, order_id: str) -> None:
        if str(order_id) != self.allowed_order_id:
            raise AuthorizationError(
                "Support tool rejected access to an unauthorized order ID.",
                code="SUPPORT_TOOL_FORBIDDEN",
            )
        if self.role == UserRole.CUSTOMER.value and self.allowed_order.customer_id != self.actor_id:
            raise AuthorizationError("Customer does not own this order.", code="ORDER_ACCESS_DENIED")
        if self.role == UserRole.RESTAURANT.value and self.allowed_order.restaurant_id != self.actor_id:
            raise AuthorizationError("Restaurant does not own this order.", code="ORDER_ACCESS_DENIED")
        if self.role == UserRole.RIDER.value and self.allowed_order.rider_id != self.actor_id:
            raise AuthorizationError("Rider is not assigned to this order.", code="ORDER_ACCESS_DENIED")

    def _record(self, source: str) -> None:
        self.tool_call_count += 1
        if source not in self.sources_used:
            self.sources_used.append(source)

    async def get_order_details(self, order_id: str) -> dict[str, Any]:
        self._check_access(order_id)
        self._record("order_status")
        o = self.allowed_order
        return {
            "order_id": str(o.id),
            "status": o.status,
            "payment_status": o.payment_status,
            "total": float(o.total),
            "currency": o.currency,
            "rider_assigned": o.rider_id is not None,
            "batch_id": str(o.batch_id) if o.batch_id else None,
            "placed_at": o.placed_at.isoformat() if o.placed_at else None,
            "accepted_at": o.accepted_at.isoformat() if o.accepted_at else None,
            "ready_at": o.ready_at.isoformat() if o.ready_at else None,
            "assigned_at": o.assigned_at.isoformat() if o.assigned_at else None,
            "picked_up_at": o.picked_up_at.isoformat() if o.picked_up_at else None,
            "delivered_at": o.delivered_at.isoformat() if o.delivered_at else None,
            "cancelled_at": o.cancelled_at.isoformat() if o.cancelled_at else None,
            "cancellation_reason": o.cancellation_reason,
        }

    async def get_order_status_history(self, order_id: str) -> dict[str, Any]:
        self._check_access(order_id)
        self._record("status_history")
        rows = list(
            (
                await self.session.execute(
                    select(OrderStatusHistory)
                    .where(OrderStatusHistory.order_id == self.allowed_order.id)
                    .order_by(OrderStatusHistory.created_at.asc())
                )
            )
            .scalars()
            .all()
        )
        return {
            "order_id": self.allowed_order_id,
            "history": [
                {
                    "previous_status": r.previous_status,
                    "new_status": r.new_status,
                    "reason": r.reason,
                    "created_at": r.created_at.isoformat() if r.created_at else None,
                }
                for r in rows
            ],
        }

    async def get_payment_status(self, order_id: str) -> dict[str, Any]:
        self._check_access(order_id)
        self._record("payment_status")
        rows = list(
            (
                await self.session.execute(
                    select(Payment)
                    .where(Payment.order_id == self.allowed_order.id)
                    .order_by(Payment.created_at.desc())
                )
            )
            .scalars()
            .all()
        )
        return {
            "order_id": self.allowed_order_id,
            "payment_status": self.allowed_order.payment_status,
            "payments": [
                {
                    "status": p.status,
                    "amount": float(p.amount),
                    "currency": p.currency,
                    "paid_at": p.paid_at.isoformat() if p.paid_at else None,
                }
                for p in rows
            ],
        }

    async def get_rider_location(self, order_id: str) -> dict[str, Any]:
        self._check_access(order_id)
        self._record("rider_location")
        if self.allowed_order.rider_id is None:
            return {"order_id": self.allowed_order_id, "rider_assigned": False, "location": None, "online": False}
        if self.redis is None:
            return {"order_id": self.allowed_order_id, "rider_assigned": True, "location": None, "online": False}
        loc = await get_rider_location(self.redis, self.allowed_order.rider_id)
        return {
            "order_id": self.allowed_order_id,
            "rider_assigned": True,
            "online": loc["online"] if loc else False,
            "location": {"lat": loc["lat"], "lng": loc["lng"]} if loc else None,
            "updated_at": loc.get("updated_at") if loc else None,
        }

    async def get_current_eta(self, order_id: str) -> dict[str, Any]:
        self._check_access(order_id)
        self._record("eta")
        if self.redis is None:
            return {
                "order_id": self.allowed_order_id,
                "eta_seconds": 0 if self.allowed_order.status == "DELIVERED" else None,
                "distance_remaining_km": 0.0 if self.allowed_order.status == "DELIVERED" else None,
                "estimated_delivery_at": None,
            }
        snap = await build_tracking_snapshot(self.session, self.redis, self.allowed_order)
        return {
            "order_id": self.allowed_order_id,
            "eta_seconds": snap["eta_seconds"],
            "distance_remaining_km": snap["distance_remaining_km"],
            "estimated_delivery_at": snap["estimated_delivery_at"],
            "tracking_phase": snap["tracking_phase"],
            "eta_method": snap["eta_method"],
        }

    async def get_dispatch_state(self, order_id: str) -> dict[str, Any]:
        self._check_access(order_id)
        self._record("dispatch_state")
        offers = list(
            (
                await self.session.execute(
                    select(RiderOffer)
                    .where(RiderOffer.order_id == self.allowed_order.id)
                    .order_by(RiderOffer.created_at.desc())
                )
            )
            .scalars()
            .all()
        )
        active_assign = (
            await self.session.execute(
                select(Assignment).where(
                    Assignment.order_id == self.allowed_order.id,
                    Assignment.status == AssignmentStatus.ACTIVE.value,
                )
            )
        ).scalar_one_or_none()
        return {
            "order_id": self.allowed_order_id,
            "dispatch_cycle": self.allowed_order.dispatch_cycle,
            "dispatch_wait_reason": self.allowed_order.dispatch_wait_reason,
            "has_active_assignment": active_assign is not None,
            "total_offers": len(offers),
            "pending_offers": sum(1 for o in offers if o.status == OfferStatus.PENDING.value),
            "expired_offers": sum(1 for o in offers if o.status == OfferStatus.EXPIRED.value),
            "requires_ops_review": self.allowed_order.requires_ops_review,
        }

    async def classify_order_delay(self, order_id: str) -> dict[str, Any]:
        self._check_access(order_id)
        self._record("delay_classification")
        res = await classify_order_delay(self.session, self.redis, self.allowed_order, persist=True)
        return {
            "order_id": self.allowed_order_id,
            "reason": res.reason,
            "severity": res.severity,
            "evidence": res.evidence,
        }

    async def execute(self, tool_name: str, args: dict[str, Any]) -> dict[str, Any]:
        target_id = str(args.get("order_id", self.allowed_order_id))
        handlers = {
            "get_order_details": self.get_order_details,
            "get_order_status_history": self.get_order_status_history,
            "get_payment_status": self.get_payment_status,
            "get_rider_location": self.get_rider_location,
            "get_current_eta": self.get_current_eta,
            "get_dispatch_state": self.get_dispatch_state,
            "classify_order_delay": self.classify_order_delay,
        }
        fn = handlers.get(tool_name)
        if fn is None:
            return {"error": f"Unknown tool '{tool_name}'."}
        return await fn(target_id)
