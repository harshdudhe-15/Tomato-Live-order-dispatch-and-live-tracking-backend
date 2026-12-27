from __future__ import annotations

import hashlib
import json
import uuid
from datetime import timedelta
from decimal import Decimal
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.core.errors import (
    AuthorizationError,
    BusinessRuleError,
    ConflictError,
    NotFoundError,
)
from app.core.logging import get_logger
from app.models import (
    Assignment,
    AssignmentStatus,
    BatchStatus,
    DeliveryBatch,
    IdempotencyRecord,
    OfferStatus,
    Order,
    OrderItem,
    OrderStatus,
    OrderStatusHistory,
    PaymentStatus,
    Restaurant,
    Rider,
    RiderOffer,
    UserRole,
)
from app.schemas.orders import OrderCreateRequest, serialize_order
from app.services.batching_service import mark_batch_stop_completed
from app.services.outbox_service import enqueue_outbox_event
from app.services.tracking_service import (
    build_tracking_snapshot,
    publish_tracking_event,
    remove_rider_active_order,
)
from app.utils.geo import validate_coordinates

logger = get_logger(__name__)

ALLOWED_TRANSITIONS: dict[str, set[str]] = {
    OrderStatus.PLACED.value: {OrderStatus.ACCEPTED.value, OrderStatus.CANCELLED.value},
    OrderStatus.ACCEPTED.value: {OrderStatus.READY.value, OrderStatus.CANCELLED.value},
    OrderStatus.READY.value: {OrderStatus.PICKED_UP.value, OrderStatus.CANCELLED.value},
    OrderStatus.PICKED_UP.value: {OrderStatus.DELIVERED.value},
    OrderStatus.DELIVERED.value: set(),
    OrderStatus.CANCELLED.value: set(),
}


def compute_canonical_order_hash(payload: OrderCreateRequest) -> str:
    canonical = {
        "restaurant_id": str(payload.resolved_restaurant_id),
        "currency": payload.currency.upper(),
        "total": str(payload.resolved_total),
        "delivery_lat": round(float(payload.resolved_delivery_lat or 0.0), 6),
        "delivery_lng": round(float(payload.resolved_delivery_lng or 0.0), 6),
        "delivery_address": payload.delivery_address.strip(),
        "items": [
            {
                "name": item.name.strip(),
                "quantity": item.quantity,
                "unit_price": str(item.unit_price),
            }
            for item in payload.items
        ],
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


async def create_order_idempotent(
    *,
    session: AsyncSession,
    customer_id: uuid.UUID,
    user_id: uuid.UUID,
    idempotency_key: str,
    payload: OrderCreateRequest,
) -> tuple[dict[str, Any], int, bool]:
    """Create an order atomically with database-enforced idempotency.

    Returns (response_body, status_code, is_replay).
    """
    if not idempotency_key or not idempotency_key.strip():
        raise BusinessRuleError(
            "Idempotency-Key header is required for order creation.",
            code="MISSING_IDEMPOTENCY_KEY",
            status_code=400,
        )
    idem_key = idempotency_key.strip()
    if len(idem_key) > 255:
        raise BusinessRuleError("Idempotency-Key exceeds maximum length of 255.", code="INVALID_IDEMPOTENCY_KEY")

    request_hash = compute_canonical_order_hash(payload)

    # Validate restaurant exists before reserving idempotency record
    restaurant = (
        await session.execute(
            select(Restaurant).where(Restaurant.id == payload.resolved_restaurant_id)
        )
    ).scalar_one_or_none()
    if restaurant is None:
        raise NotFoundError("Restaurant not found.", code="RESTAURANT_NOT_FOUND")

    # Pickup coordinates default to restaurant location unless explicitly provided.
    pickup_lat = restaurant.latitude
    pickup_lng = restaurant.longitude
    if payload.pickup_location is not None:
        pickup_lat = payload.pickup_location.lat
        pickup_lng = payload.pickup_location.lng
    try:
        validate_coordinates(pickup_lat, pickup_lng)
        validate_coordinates(payload.resolved_delivery_lat or 0.0, payload.resolved_delivery_lng or 0.0)
    except ValueError as exc:
        raise BusinessRuleError(str(exc), code="INVALID_COORDINATES", status_code=422) from exc

    # Reserve the (customer_id, idempotency_key) slot atomically using UNIQUE constraint.
    idem_record = IdempotencyRecord(
        id=uuid.uuid4(),
        customer_id=customer_id,
        idempotency_key=idem_key,
        request_hash=request_hash,
    )
    session.add(idem_record)
    try:
        await session.flush()
    except IntegrityError as exc:
        await session.rollback()
        existing = (
            await session.execute(
                select(IdempotencyRecord)
                .where(
                    IdempotencyRecord.customer_id == customer_id,
                    IdempotencyRecord.idempotency_key == idem_key,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if existing is None:
            raise ConflictError("Idempotency conflict; please retry.", code="IDEMPOTENCY_CONFLICT") from exc
        if existing.request_hash != request_hash:
            raise ConflictError(
                "Idempotency-Key was already used with a different request payload.",
                code="IDEMPOTENCY_PAYLOAD_MISMATCH",
            ) from exc
        if existing.response_body is not None:
            return existing.response_body, int(existing.response_status or 200), True
        raise ConflictError(
            "Request with this Idempotency-Key is currently in progress.",
            code="IDEMPOTENCY_IN_PROGRESS",
        ) from exc

    # Create order + items + status history + idempotency response in one transaction.
    order = Order(
        id=uuid.uuid4(),
        customer_id=customer_id,
        restaurant_id=restaurant.id,
        status=OrderStatus.PLACED.value,
        payment_status=PaymentStatus.PENDING.value,
        total=payload.resolved_total,
        currency=payload.currency.upper(),
        pickup_latitude=pickup_lat,
        pickup_longitude=pickup_lng,
        delivery_latitude=payload.resolved_delivery_lat,
        delivery_longitude=payload.resolved_delivery_lng,
        delivery_address=payload.delivery_address.strip(),
        version=1,
    )
    session.add(order)
    await session.flush()

    created_items: list[OrderItem] = []
    for item_in in payload.items:
        unit_price = item_in.unit_price or Decimal("0.00")
        subtotal = (unit_price * item_in.quantity).quantize(Decimal("0.01"))
        item = OrderItem(
            id=uuid.uuid4(),
            order_id=order.id,
            name=item_in.name.strip(),
            quantity=item_in.quantity,
            unit_price=unit_price,
            subtotal=subtotal,
        )
        session.add(item)
        created_items.append(item)

    session.add(
        OrderStatusHistory(
            id=uuid.uuid4(),
            order_id=order.id,
            previous_status=None,
            new_status=OrderStatus.PLACED.value,
            changed_by=user_id,
            reason="order_created",
        )
    )
    await session.flush()
    await session.refresh(order)

    body = serialize_order(order, created_items)
    idem_record.order_id = order.id
    idem_record.response_status = 201
    idem_record.response_body = body

    await session.commit()
    return body, 201, False


def verify_order_read_access(order: Order, role: str, actor_id: uuid.UUID) -> None:
    if role == UserRole.ADMIN.value:
        return
    if role == UserRole.CUSTOMER.value and order.customer_id == actor_id:
        return
    if role == UserRole.RESTAURANT.value and order.restaurant_id == actor_id:
        return
    if role == UserRole.RIDER.value and order.rider_id == actor_id:
        return
    raise AuthorizationError("You do not have access to this order.", code="ORDER_ACCESS_DENIED")


async def get_order_with_items(session: AsyncSession, order_id: uuid.UUID) -> Order:
    stmt = select(Order).options(selectinload(Order.items)).where(Order.id == order_id)
    order = (await session.execute(stmt)).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order not found.", code="ORDER_NOT_FOUND")
    return order


async def transition_order_status(
    *,
    session: AsyncSession,
    redis: Redis | None,
    order_id: uuid.UUID,
    target_status: str,
    role: str,
    actor_id: uuid.UUID,
    user_id: uuid.UUID,
    reason: str | None = None,
) -> dict[str, Any]:
    """Perform an authorized, locked, invariant-preserving order state transition.

    Lock order: Order -> Rider -> Offer -> Assignment
    Never performs rider search or offer creation inside the HTTP request.
    """
    if target_status not in ALLOWED_TRANSITIONS:
        raise BusinessRuleError(
            f"Unsupported order status '{target_status}'.",
            code="INVALID_ORDER_STATUS",
            status_code=422,
        )

    # 1. Lock Order first.
    order = (
        await session.execute(select(Order).where(Order.id == order_id).with_for_update())
    ).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order not found.", code="ORDER_NOT_FOUND")

    current_status = order.status

    # Authorization checks (ownership verified even on idempotent same-state requests)
    _authorize_status_transition(order, target_status, current_status, role, actor_id)

    # Safe duplicate request for current state: no repeated side effects.
    if target_status == current_status:
        items = list(
            (await session.execute(select(OrderItem).where(OrderItem.order_id == order.id))).scalars().all()
        )
        return serialize_order(order, items)

    if target_status not in ALLOWED_TRANSITIONS.get(current_status, set()):
        raise ConflictError(
            f"Transition from {current_status} to {target_status} is not permitted.",
            code="INVALID_STATE_TRANSITION",
            details={"current_status": current_status, "requested_status": target_status},
        )

    # Business rules per transition
    released_rider_id: uuid.UUID | None = None
    event_to_publish: str | None = None

    if target_status == OrderStatus.ACCEPTED.value:
        if order.payment_status != PaymentStatus.PAID.value:
            raise ConflictError(
                "Order cannot be accepted before payment succeeds.",
                code="PAYMENT_REQUIRED",
                details={"payment_status": order.payment_status},
            )
        order.accepted_at = func.now()
        event_to_publish = "order_status"

    elif target_status == OrderStatus.READY.value:
        order.ready_at = func.now()
        order.dispatch_wait_reason = "QUEUED_FOR_DISPATCH"
        # Give immediate outbox->Celery dispatch a grace window before reconciliation retries
        order.next_dispatch_at = func.now() + timedelta(seconds=15)
        # Async dispatch strictly via transactional outbox!
        await enqueue_outbox_event(
            session,
            event_type="ORDER_READY",
            aggregate_id=order.id,
            payload={"order_id": str(order.id), "cycle": order.dispatch_cycle},
        )
        event_to_publish = "order_status"

    elif target_status == OrderStatus.PICKED_UP.value:
        if order.rider_id is None:
            raise ConflictError(
                "Order cannot be picked up without an assigned rider.",
                code="RIDER_NOT_ASSIGNED",
            )
        # Lock order already held; verify active assignment exists.
        active_assignment = (
            await session.execute(
                select(Assignment)
                .where(
                    Assignment.order_id == order.id,
                    Assignment.rider_id == order.rider_id,
                    Assignment.status == AssignmentStatus.ACTIVE.value,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if active_assignment is None:
            raise ConflictError(
                "No active assignment exists for this rider and order.",
                code="ASSIGNMENT_REQUIRED",
            )
        order.picked_up_at = func.now()
        if order.batch_id is not None:
            batch = (
                await session.execute(
                    select(DeliveryBatch).where(DeliveryBatch.id == order.batch_id).with_for_update()
                )
            ).scalar_one_or_none()
            if batch is not None:
                new_stops, _ = mark_batch_stop_completed(batch.route_stops, order.id, "pickup")
                batch.route_stops = new_stops
                batch.status = BatchStatus.ACTIVE.value
        event_to_publish = "order_status"

    elif target_status == OrderStatus.DELIVERED.value:
        if order.rider_id is None:
            raise ConflictError("Order has no assigned rider.", code="RIDER_NOT_ASSIGNED")
        released_rider_id = order.rider_id
        # Lock order -> rider -> offer -> assignment
        rider = (
            await session.execute(select(Rider).where(Rider.id == order.rider_id).with_for_update())
        ).scalar_one_or_none()
        assignment = (
            await session.execute(
                select(Assignment)
                .where(
                    Assignment.order_id == order.id,
                    Assignment.status == AssignmentStatus.ACTIVE.value,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if assignment is not None:
            assignment.status = AssignmentStatus.COMPLETED.value
            assignment.released_at = func.now()
            assignment.release_reason = "delivered"
            if rider is not None and rider.active_load > 0:
                rider.active_load -= 1
                await enqueue_outbox_event(
                    session,
                    event_type="RIDER_CAPACITY_FREED",
                    aggregate_id=rider.id,
                    payload={"rider_id": str(rider.id), "reason": "delivered"},
                )
        if order.batch_id is not None:
            batch = (
                await session.execute(
                    select(DeliveryBatch).where(DeliveryBatch.id == order.batch_id).with_for_update()
                )
            ).scalar_one_or_none()
            if batch is not None:
                new_stops, all_done = mark_batch_stop_completed(batch.route_stops, order.id, "dropoff")
                batch.route_stops = new_stops
                if all_done:
                    batch.status = BatchStatus.COMPLETED.value
        order.delivered_at = func.now()
        event_to_publish = "delivered"

    elif target_status == OrderStatus.CANCELLED.value:
        released_rider_id = order.rider_id
        # Lock Rider(s) involved in pending offers or active assignment in deterministic sorted order.
        # Fetch scalar rider_id only so no stale RiderOffer enters the identity map before locking.
        pending_rider_ids = list(
            (
                await session.execute(
                    select(RiderOffer.rider_id).where(
                        RiderOffer.order_id == order.id,
                        RiderOffer.status == OfferStatus.PENDING.value,
                    )
                )
            )
            .scalars()
            .all()
        )
        rider_ids_to_lock: set[uuid.UUID] = set(pending_rider_ids)
        if order.rider_id is not None:
            rider_ids_to_lock.add(order.rider_id)

        riders_map: dict[uuid.UUID, Rider] = {}
        for rid in sorted(rider_ids_to_lock, key=str):
            r = (
                await session.execute(
                    select(Rider)
                    .where(Rider.id == rid)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if r is not None:
                riders_map[rid] = r

        # Re-read & cancel pending offers under lock
        pending_offers = list(
            (
                await session.execute(
                    select(RiderOffer)
                    .where(
                        RiderOffer.order_id == order.id,
                        RiderOffer.status == OfferStatus.PENDING.value,
                    )
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            )
            .scalars()
            .all()
        )
        for offer in pending_offers:
            offer.status = OfferStatus.CANCELLED.value
            r = riders_map.get(offer.rider_id)
            if r is not None and r.reserved_load > 0:
                r.reserved_load -= 1
                await enqueue_outbox_event(
                    session,
                    event_type="RIDER_CAPACITY_FREED",
                    aggregate_id=r.id,
                    payload={"rider_id": str(r.id), "reason": "offer_cancelled"},
                )

        # Cancel active assignment if any (release active_load exactly once)
        active_assignment = (
            await session.execute(
                select(Assignment)
                .where(
                    Assignment.order_id == order.id,
                    Assignment.status == AssignmentStatus.ACTIVE.value,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if active_assignment is not None:
            active_assignment.status = AssignmentStatus.CANCELLED.value
            active_assignment.released_at = func.now()
            active_assignment.release_reason = "order_cancelled"
            r = riders_map.get(active_assignment.rider_id)
            if r is not None and r.active_load > 0:
                r.active_load -= 1
                await enqueue_outbox_event(
                    session,
                    event_type="RIDER_CAPACITY_FREED",
                    aggregate_id=r.id,
                    payload={"rider_id": str(r.id), "reason": "order_cancelled"},
                )

        # Mock refund state for paid cancellations (does not call external refund processor).
        if order.payment_status == PaymentStatus.PAID.value:
            order.payment_status = PaymentStatus.REFUND_REQUIRED.value

        if order.batch_id is not None:
            batch = (
                await session.execute(
                    select(DeliveryBatch).where(DeliveryBatch.id == order.batch_id).with_for_update()
                )
            ).scalar_one_or_none()
            if batch is not None:
                batch.route_stops = [
                    s for s in batch.route_stops if s.get("order_id") != str(order.id)
                ]
                if not batch.route_stops:
                    batch.status = BatchStatus.CANCELLED.value

        order.cancelled_at = func.now()
        order.cancellation_reason = reason or "cancelled"
        order.dispatch_wait_reason = None
        event_to_publish = "cancelled"

    order.status = target_status
    order.version = (order.version or 1) + 1
    session.add(
        OrderStatusHistory(
            id=uuid.uuid4(),
            order_id=order.id,
            previous_status=current_status,
            new_status=target_status,
            changed_by=user_id,
            reason=reason,
        )
    )
    await session.flush()
    await session.refresh(order)

    items = list(
        (await session.execute(select(OrderItem).where(OrderItem.order_id == order.id))).scalars().all()
    )
    body = serialize_order(order, items)
    await session.commit()

    # Post-commit Redis tracking & rider active-order map cleanup
    if redis is not None:
        if target_status in (OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value) and released_rider_id:
            await remove_rider_active_order(redis, released_rider_id, order.id)
        if event_to_publish:
            snapshot = await build_tracking_snapshot(session, redis, order)
            await publish_tracking_event(redis, order.id, event_to_publish, snapshot)

    return body


def _authorize_status_transition(
    order: Order,
    target_status: str,
    current_status: str,
    role: str,
    actor_id: uuid.UUID,
) -> None:
    if role == UserRole.ADMIN.value:
        # Admins cannot bypass pickup assignment or cancel picked-up orders via standard endpoint.
        if target_status == OrderStatus.CANCELLED.value and current_status == OrderStatus.PICKED_UP.value:
            raise ConflictError(
                "Cancellation after pickup is not allowed through the standard endpoint.",
                code="CANCELLATION_NOT_ALLOWED",
            )
        return

    if target_status in (OrderStatus.ACCEPTED.value, OrderStatus.READY.value):
        if role != UserRole.RESTAURANT.value or order.restaurant_id != actor_id:
            raise AuthorizationError(
                "Only the owning restaurant or admin may perform this transition.",
                code="FORBIDDEN_TRANSITION",
            )
        return

    if target_status in (OrderStatus.PICKED_UP.value, OrderStatus.DELIVERED.value):
        if role != UserRole.RIDER.value or order.rider_id != actor_id:
            raise AuthorizationError(
                "Only the assigned rider may mark an order picked up or delivered.",
                code="FORBIDDEN_TRANSITION",
            )
        return

    if target_status == OrderStatus.CANCELLED.value:
        if current_status == OrderStatus.PICKED_UP.value:
            raise ConflictError(
                "Orders cannot be cancelled after pickup.",
                code="CANCELLATION_NOT_ALLOWED",
            )
        if role == UserRole.CUSTOMER.value and order.customer_id == actor_id:
            if current_status not in (OrderStatus.PLACED.value, OrderStatus.ACCEPTED.value):
                raise ConflictError(
                    "Customers may only cancel orders while PLACED or ACCEPTED.",
                    code="CANCELLATION_NOT_ALLOWED",
                )
            return
        if role == UserRole.RESTAURANT.value and order.restaurant_id == actor_id:
            if current_status not in (
                OrderStatus.PLACED.value,
                OrderStatus.ACCEPTED.value,
                OrderStatus.READY.value,
            ):
                raise ConflictError(
                    "Restaurant cannot cancel order in its current state.",
                    code="CANCELLATION_NOT_ALLOWED",
                )
            return
        raise AuthorizationError(
            "You do not have permission to cancel this order.",
            code="FORBIDDEN_TRANSITION",
        )

    raise AuthorizationError("Forbidden order transition.", code="FORBIDDEN_TRANSITION")
