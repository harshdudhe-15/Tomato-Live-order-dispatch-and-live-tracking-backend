from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import exists, func, select
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AuthorizationError, ConflictError, NotFoundError
from app.core.logging import get_logger
from app.core.metrics import DISPATCH_LATENCY_SECONDS, OFFERS_CREATED_TOTAL, OFFERS_EXPIRED_TOTAL
from app.models import (
    Assignment,
    AssignmentStatus,
    BatchStatus,
    DeliveryBatch,
    OfferStatus,
    Order,
    OrderStatus,
    OutboxEvent,
    Rider,
    RiderOffer,
)
from app.services.batching_service import evaluate_two_order_batch
from app.services.location_service import (
    filter_online_rider_ids,
    get_rider_location,
    is_rider_online,
    search_nearest_riders,
)
from app.services.outbox_service import enqueue_outbox_event
from app.services.surge_service import (
    dispatch_priority_score,
    effective_dispatch_radius_km,
    get_zone_surge_level,
    get_zone_surge_map,
)
from app.services.tracking_service import (
    build_tracking_snapshot,
    publish_tracking_event,
    set_rider_active_order,
)
from app.utils.geo import zone_id_for_coords
from app.utils.redis_queue import get_async_queue_depth

logger = get_logger(__name__)

# Bounded retries on deadlock/serialization failures
MAX_TX_RETRIES = 3


async def _db_now(session: AsyncSession) -> datetime:
    """Return PostgreSQL transaction clock_timestamp() for authoritative time comparisons."""
    return (await session.execute(select(func.clock_timestamp()))).scalar_one()


async def dispatch_order(
    session: AsyncSession,
    redis: Redis,
    order_id: uuid.UUID,
) -> dict[str, Any]:
    """Asynchronously select the nearest eligible rider and create a PENDING offer.

    Strictly follows global lock order: Order -> Rider -> Offer -> Assignment.
    Idempotent across duplicate deliveries and concurrent workers.
    """
    settings = get_settings()

    # Check order state quickly using scalar projection before querying Redis
    order_peek = (
        await session.execute(
            select(
                Order.status,
                Order.rider_id,
                Order.pickup_latitude,
                Order.pickup_longitude,
                Order.dispatch_cycle,
            ).where(Order.id == order_id)
        )
    ).one_or_none()
    if order_peek is None:
        return {"dispatched": False, "reason": "order_not_found"}
    if order_peek.status != OrderStatus.READY.value:
        return {"dispatched": False, "reason": f"order_status_{order_peek.status}"}
    if order_peek.rider_id is not None:
        return {"dispatched": False, "reason": "already_assigned"}

    # Surge-aware effective candidate search radius (5s cached map)
    surge_level = await get_zone_surge_level(
        session, redis, order_peek.pickup_latitude, order_peek.pickup_longitude
    )
    radius_km = effective_dispatch_radius_km(surge_level)

    # Search Redis GEO sorted by ascending distance
    candidates = await search_nearest_riders(
        redis,
        order_peek.pickup_latitude,
        order_peek.pickup_longitude,
        radius_km=radius_km,
        count=settings.dispatch_candidate_page_size,
    )
    if not candidates and radius_km < settings.dispatch_max_radius_km:
        # Expand search once up to max radius
        candidates = await search_nearest_riders(
            redis,
            order_peek.pickup_latitude,
            order_peek.pickup_longitude,
            radius_km=settings.dispatch_max_radius_km,
            count=settings.dispatch_candidate_page_size,
        )

    online_set = await filter_online_rider_ids(redis, [rid for rid, _ in candidates])
    online_candidates = [(rid, dist) for rid, dist in candidates if rid in online_set]

    # Single query returning both tried riders in the current cycle and total attempt count
    offer_rows = (
        await session.execute(
            select(RiderOffer.rider_id, RiderOffer.dispatch_cycle).where(
                RiderOffer.order_id == order_id,
            )
        )
    ).all()
    total_attempts = len(offer_rows)
    tried_in_cycle = {
        str(rid) for rid, cycle in offer_rows if cycle == order_peek.dispatch_cycle
    }

    # Try eligible riders in ascending distance order.
    # For riders with existing active assignments and spare capacity, evaluate route batching.
    for rid_str, dist_km in online_candidates:
        if rid_str in tried_in_cycle:
            continue
        try:
            rider_uuid = uuid.UUID(rid_str)
        except ValueError:
            continue

        result = await _try_create_offer_for_rider(
            session=session,
            redis=redis,
            order_id=order_id,
            rider_id=rider_uuid,
            distance_km=dist_km,
            attempt_number=total_attempts + 1,
            offer_ttl_seconds=settings.offer_ttl_seconds,
        )
        if result["status"] == "created":
            return result
        if result["status"] in ("skip_order_terminal", "already_has_pending_offer", "already_assigned"):
            return result
        # Otherwise candidate rider became ineligible; continue to next nearest.

    # No candidate available right now: keep READY, record wait reason, advance cycle after cooldown.
    order = (
        await session.execute(
            select(Order)
            .where(Order.id == order_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if order is not None and order.status == OrderStatus.READY.value and order.rider_id is None:
        now_db = await _db_now(session)
        existing_pending = (
            await session.execute(
                select(RiderOffer).where(
                    RiderOffer.order_id == order.id,
                    RiderOffer.status == OfferStatus.PENDING.value,
                    RiderOffer.expires_at > now_db,
                )
            )
        ).scalar_one_or_none()
        if existing_pending is not None:
            await session.commit()
            return {"dispatched": False, "reason": "already_has_pending_offer"}

        if online_candidates and tried_in_cycle:
            # All online candidates in this cycle were exhausted -> start new cycle after cooldown
            order.dispatch_cycle = (order.dispatch_cycle or 1) + 1
            order.dispatch_wait_reason = "ALL_CANDIDATES_EXHAUSTED_RETRYING"
            cooldown = settings.dispatch_cycle_cooldown_seconds
        else:
            order.dispatch_wait_reason = "NO_AVAILABLE_RIDER"
            cooldown = settings.dispatch_retry_seconds

        order.next_dispatch_at = now_db + timedelta(seconds=cooldown)
        await session.commit()
        return {
            "dispatched": False,
            "reason": order.dispatch_wait_reason,
            "retry_after_seconds": cooldown,
        }

    await session.rollback()
    return {"dispatched": False, "reason": "no_eligible_order"}


async def _try_create_offer_for_rider(
    *,
    session: AsyncSession,
    redis: Redis,
    order_id: uuid.UUID,
    rider_id: uuid.UUID,
    distance_km: float,
    attempt_number: int,
    offer_ttl_seconds: int,
) -> dict[str, Any]:
    """Transactionally lock Order -> Rider and create a PENDING offer reserving 1 unit of capacity."""
    settings = get_settings()
    try:
        # 1. Lock Order first
        order = (
            await session.execute(
                select(Order)
                .where(Order.id == order_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()
        if order is None or order.status != OrderStatus.READY.value:
            await session.rollback()
            return {"dispatched": False, "status": "skip_order_terminal"}
        if order.rider_id is not None:
            await session.rollback()
            return {"dispatched": False, "status": "already_assigned"}

        active_assign = (
            await session.execute(
                select(Assignment.id).where(
                    Assignment.order_id == order.id,
                    Assignment.status == AssignmentStatus.ACTIVE.value,
                )
            )
        ).scalar_one_or_none()
        if active_assign is not None:
            await session.rollback()
            return {"dispatched": False, "status": "already_assigned"}

        now_db = await _db_now(session)
        existing_pending = (
            await session.execute(
                select(RiderOffer)
                .where(
                    RiderOffer.order_id == order.id,
                    RiderOffer.status == OfferStatus.PENDING.value,
                )
                .with_for_update()
            )
        ).scalar_one_or_none()
        if existing_pending is not None:
            if existing_pending.expires_at > now_db:
                existing_offer_id = str(existing_pending.id)
                await session.rollback()
                return {
                    "dispatched": False,
                    "status": "already_has_pending_offer",
                    "offer_id": existing_offer_id,
                }
            # Stale pending offer past expires_at: expire inline inside this transaction.
            stale_rider = (
                await session.execute(
                    select(Rider).where(Rider.id == existing_pending.rider_id).with_for_update()
                )
            ).scalar_one_or_none()
            existing_pending.status = OfferStatus.EXPIRED.value
            if stale_rider is not None and stale_rider.reserved_load > 0:
                stale_rider.reserved_load -= 1
            OFFERS_EXPIRED_TOTAL.inc()

        # 2. Lock candidate Rider
        rider = (
            await session.execute(
                select(Rider)
                .where(Rider.id == rider_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()
        if rider is None or not rider.is_active:
            await session.rollback()
            return {"dispatched": False, "status": "rider_inactive"}

        if not await is_rider_online(redis, rider.id):
            await session.rollback()
            return {"dispatched": False, "status": "rider_offline"}

        available_capacity = rider.capacity - rider.active_load - rider.reserved_load
        if available_capacity <= 0:
            await session.rollback()
            return {"dispatched": False, "status": "rider_full"}

        # Prevent duplicate pending offer to the same rider on this order (already checked)
        # Bonus B1: if rider already carries an active order, validate route compatibility before batching.
        planned_batch_id: uuid.UUID | None = None
        if rider.active_load >= 1:
            if not settings.enable_batching or rider.active_load >= settings.max_batch_size:
                await session.rollback()
                return {"dispatched": False, "status": "rider_busy_no_batch"}

            active_orders = list(
                (
                    await session.execute(
                        select(Order)
                        .join(Assignment, Assignment.order_id == Order.id)
                        .where(
                            Assignment.rider_id == rider.id,
                            Assignment.status == AssignmentStatus.ACTIVE.value,
                            Order.status.in_([OrderStatus.READY.value, OrderStatus.PICKED_UP.value]),
                        )
                    )
                )
                .scalars()
                .all()
            )
            if len(active_orders) != 1:
                await session.rollback()
                return {"dispatched": False, "status": "batch_size_limit"}

            rider_loc = await get_rider_location(redis, rider.id)
            if rider_loc is None:
                await session.rollback()
                return {"dispatched": False, "status": "rider_location_missing"}

            plan = evaluate_two_order_batch(
                rider_lat=rider_loc["lat"],
                rider_lng=rider_loc["lng"],
                existing_order=active_orders[0],
                candidate_order=order,
            )
            if not plan.compatible:
                await session.rollback()
                return {"dispatched": False, "status": f"batch_rejected:{plan.reason}"}

            batch = DeliveryBatch(
                id=uuid.uuid4(),
                rider_id=rider.id,
                status=BatchStatus.PLANNED.value,
                route_stops=plan.route_stops,
                total_distance_km=plan.total_distance_km,
                estimated_duration_seconds=plan.estimated_duration_seconds,
                detour_ratio=plan.detour_ratio,
            )
            session.add(batch)
            await session.flush()
            planned_batch_id = batch.id

        # 3. Atomically reserve 1 unit of capacity and create offer with DB-based expiry.
        rider.reserved_load += 1
        expires_at = now_db + timedelta(seconds=offer_ttl_seconds)
        offer = RiderOffer(
            id=uuid.uuid4(),
            order_id=order.id,
            rider_id=rider.id,
            batch_id=planned_batch_id,
            status=OfferStatus.PENDING.value,
            expires_at=expires_at,
            attempt_number=attempt_number,
            dispatch_cycle=order.dispatch_cycle,
            distance_km=distance_km,
        )
        session.add(offer)
        order.dispatch_wait_reason = "OFFER_PENDING"
        order.next_dispatch_at = expires_at

        await enqueue_outbox_event(
            session,
            event_type="OFFER_CREATED",
            aggregate_id=offer.id,
            payload={
                "offer_id": str(offer.id),
                "order_id": str(order.id),
                "rider_id": str(rider.id),
                "expires_at": expires_at.isoformat(),
            },
        )
        await session.commit()

        OFFERS_CREATED_TOTAL.inc()
        if order.ready_at is not None and attempt_number == 1:
            latency = max(0.0, (now_db - order.ready_at).total_seconds())
            DISPATCH_LATENCY_SECONDS.observe(latency)

        logger.info(
            "Created rider offer",
            extra={
                "event_type": "offer_created",
                "order_id": str(order.id),
                "rider_id": str(rider.id),
                "offer_id": str(offer.id),
                "distance_km": distance_km,
                "batched": planned_batch_id is not None,
            },
        )
        return {
            "dispatched": True,
            "status": "created",
            "offer_id": str(offer.id),
            "order_id": str(order.id),
            "rider_id": str(rider.id),
            "expires_at": expires_at.isoformat(),
            "batch_id": str(planned_batch_id) if planned_batch_id else None,
        }
    except IntegrityError:
        await session.rollback()
        return {"dispatched": False, "status": "already_has_pending_offer"}
    except DBAPIError as exc:
        await session.rollback()
        logger.warning("Transient DB error during offer creation", extra={"error": str(exc)})
        return {"dispatched": False, "status": "db_retry"}


async def list_valid_rider_offers(
    session: AsyncSession,
    rider_id: uuid.UUID,
) -> list[dict[str, Any]]:
    """Return ONLY currently valid (non-expired) PENDING offers addressed to rider_id."""
    now_db = await _db_now(session)
    stmt = (
        select(RiderOffer, Order)
        .join(Order, Order.id == RiderOffer.order_id)
        .where(
            RiderOffer.rider_id == rider_id,
            RiderOffer.status == OfferStatus.PENDING.value,
            RiderOffer.expires_at > now_db,
            Order.status == OrderStatus.READY.value,
            Order.rider_id.is_(None),
        )
        .order_by(RiderOffer.expires_at.asc())
    )
    rows = (await session.execute(stmt)).all()
    offers: list[dict[str, Any]] = []
    for offer, order in rows:
        remaining = max(0, int((offer.expires_at - now_db).total_seconds()))
        offers.append(
            {
                "offer_id": str(offer.id),
                "order_id": str(offer.order_id),
                "status": offer.status,
                "expires_at": offer.expires_at.isoformat(),
                "seconds_remaining": remaining,
                "distance_km": offer.distance_km,
                "attempt_number": offer.attempt_number,
                "batch_id": str(offer.batch_id) if offer.batch_id else None,
                "pickup_location": {
                    "lat": order.pickup_latitude,
                    "lng": order.pickup_longitude,
                },
                "delivery_location": {
                    "lat": order.delivery_latitude,
                    "lng": order.delivery_longitude,
                },
            }
        )
    return offers


async def accept_offer(
    *,
    session: AsyncSession,
    redis: Redis,
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
) -> dict[str, Any]:
    """Transactionally accept a rider offer.

    Strictly follows global lock order: Order -> Rider -> Offer -> Assignment.
    Acceptance and expiration are mutually exclusive via DB row locks and DB clock.
    """
    # Resolve offer -> (rider_id, order_id) as scalar columns so no stale ORM row
    # enters the identity map before we acquire row locks in global order.
    offer_peek = (
        await session.execute(
            select(RiderOffer.rider_id, RiderOffer.order_id).where(RiderOffer.id == offer_id)
        )
    ).one_or_none()
    if offer_peek is None:
        raise NotFoundError("Offer not found.", code="OFFER_NOT_FOUND")
    peek_rider_id, order_id = offer_peek
    if peek_rider_id != rider_id:
        raise AuthorizationError("This offer is not addressed to you.", code="OFFER_FORBIDDEN")

    for attempt in range(MAX_TX_RETRIES):
        try:
            # 1. Lock Order (populate_existing refreshes any previously cached state)
            order = (
                await session.execute(
                    select(Order)
                    .where(Order.id == order_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if order is None:
                raise NotFoundError("Order not found.", code="ORDER_NOT_FOUND")

            # 2. Lock Rider
            rider = (
                await session.execute(
                    select(Rider)
                    .where(Rider.id == rider_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if rider is None or not rider.is_active:
                raise AuthorizationError("Rider is inactive or not found.", code="RIDER_INACTIVE")

            # 3. Lock Offer
            offer = (
                await session.execute(
                    select(RiderOffer)
                    .where(RiderOffer.id == offer_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if offer is None:
                raise NotFoundError("Offer not found.", code="OFFER_NOT_FOUND")
            if offer.rider_id != rider_id:
                raise AuthorizationError("This offer is not addressed to you.", code="OFFER_FORBIDDEN")

            # Idempotent retry for an already accepted offer by the same rider
            if offer.status == OfferStatus.ACCEPTED.value:
                existing_assignment = (
                    await session.execute(
                        select(Assignment).where(
                            Assignment.order_id == order.id,
                            Assignment.rider_id == rider.id,
                            Assignment.status == AssignmentStatus.ACTIVE.value,
                        )
                    )
                ).scalar_one_or_none()
                if existing_assignment is not None:
                    await session.commit()
                    return {
                        "assignment_id": str(existing_assignment.id),
                        "order_id": str(order.id),
                        "rider_id": str(rider.id),
                        "offer_id": str(offer.id),
                        "status": "ACCEPTED",
                        "order_status": order.status,
                        "batch_id": str(existing_assignment.batch_id) if existing_assignment.batch_id else None,
                        "active_load": rider.active_load,
                        "reserved_load": rider.reserved_load,
                        "capacity": rider.capacity,
                        "idempotent_replay": True,
                        "assigned_at": existing_assignment.assigned_at.isoformat(),
                    }

            if offer.status != OfferStatus.PENDING.value:
                raise ConflictError(
                    f"Offer can no longer be accepted (current status: {offer.status}).",
                    code="OFFER_NOT_PENDING",
                )

            now_db = await _db_now(session)
            # Authoritative DB-time expiry check: even if cleanup worker hasn't run yet!
            if now_db >= offer.expires_at:
                offer.status = OfferStatus.EXPIRED.value
                if rider.reserved_load > 0:
                    rider.reserved_load -= 1
                await enqueue_outbox_event(
                    session,
                    event_type="ORDER_READY",
                    aggregate_id=order.id,
                    payload={"order_id": str(order.id), "reason": "offer_expired_on_accept"},
                )
                await session.commit()
                OFFERS_EXPIRED_TOTAL.inc()
                raise ConflictError(
                    "Offer has expired and can no longer be accepted.",
                    code="OFFER_EXPIRED",
                )

            if order.status != OrderStatus.READY.value:
                raise ConflictError(
                    f"Order is not ready for assignment (status: {order.status}).",
                    code="ORDER_NOT_READY",
                )

            existing_active = (
                await session.execute(
                    select(Assignment)
                    .where(
                        Assignment.order_id == order.id,
                        Assignment.status == AssignmentStatus.ACTIVE.value,
                    )
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if existing_active is not None or order.rider_id is not None:
                raise ConflictError("Order has already been assigned to a rider.", code="ORDER_ALREADY_ASSIGNED")

            if not await is_rider_online(redis, rider.id):
                raise ConflictError("Rider must be online to accept offers.", code="RIDER_OFFLINE")

            if rider.reserved_load <= 0:
                raise ConflictError(
                    "Rider capacity reservation is no longer valid.",
                    code="RESERVATION_INVALID",
                )
            if rider.active_load + rider.reserved_load > rider.capacity:
                raise ConflictError("Rider capacity limit would be exceeded.", code="CAPACITY_EXCEEDED")

            # Convert 1 reserved capacity -> 1 active capacity atomically
            rider.reserved_load -= 1
            rider.active_load += 1

            batch_stops: list[dict[str, Any]] | None = None
            if offer.batch_id is not None:
                batch = (
                    await session.execute(
                        select(DeliveryBatch).where(DeliveryBatch.id == offer.batch_id).with_for_update()
                    )
                ).scalar_one_or_none()
                if batch is not None:
                    batch.status = BatchStatus.ACTIVE.value
                    batch_stops = batch.route_stops
                    # Attach batch_id to any other active order owned by this rider in the batch
                    other_ids = {
                        uuid.UUID(s["order_id"])
                        for s in batch.route_stops
                        if s.get("order_id") and s["order_id"] != str(order.id)
                    }
                    if other_ids:
                        other_orders = list(
                            (await session.execute(select(Order).where(Order.id.in_(other_ids)))).scalars().all()
                        )
                        for other in other_orders:
                            other.batch_id = batch.id
                    order.batch_id = batch.id

            assignment = Assignment(
                id=uuid.uuid4(),
                order_id=order.id,
                rider_id=rider.id,
                batch_id=offer.batch_id,
                status=AssignmentStatus.ACTIVE.value,
                assigned_at=now_db,
            )
            session.add(assignment)

            offer.status = OfferStatus.ACCEPTED.value
            offer.accepted_at = now_db

            # Order status remains READY until pickup!
            order.rider_id = rider.id
            order.assigned_at = now_db
            order.dispatch_wait_reason = None
            order.next_dispatch_at = None
            order.version = (order.version or 1) + 1

            await enqueue_outbox_event(
                session,
                event_type="ORDER_ASSIGNED",
                aggregate_id=order.id,
                payload={
                    "order_id": str(order.id),
                    "rider_id": str(rider.id),
                    "offer_id": str(offer.id),
                    "assignment_id": str(assignment.id),
                },
            )
            await session.commit()

            # Update Redis rider->active_orders map & broadcast tracking event
            await set_rider_active_order(redis, rider.id, order.id)
            snapshot = await build_tracking_snapshot(session, redis, order)
            await publish_tracking_event(redis, order.id, "rider_assigned", snapshot)

            return {
                "assignment_id": str(assignment.id),
                "order_id": str(order.id),
                "rider_id": str(rider.id),
                "offer_id": str(offer.id),
                "status": "ACCEPTED",
                "order_status": order.status,
                "batch_id": str(offer.batch_id) if offer.batch_id else None,
                "active_load": rider.active_load,
                "reserved_load": rider.reserved_load,
                "capacity": rider.capacity,
                "idempotent_replay": False,
                "assigned_at": now_db.isoformat(),
                "route_stops": batch_stops,
            }
        except IntegrityError as exc:
            await session.rollback()
            raise ConflictError("Order was concurrently assigned.", code="ORDER_ALREADY_ASSIGNED") from exc
        except DBAPIError as exc:
            await session.rollback()
            if attempt == MAX_TX_RETRIES - 1:
                raise ConflictError("Concurrent update conflict; please retry.", code="DEADLOCK_RETRY") from exc
    raise ConflictError("Could not accept offer due to contention.", code="CONTENTION")


async def expire_due_offers(session: AsyncSession, limit: int = 100) -> list[str]:
    """Expire PENDING offers whose expires_at <= DB clock_timestamp().

    Releases reserved capacity exactly once and enqueues redispatch outbox event.
    """
    now_db = await _db_now(session)
    due_rows = (
        await session.execute(
            select(RiderOffer.id, RiderOffer.order_id, RiderOffer.rider_id)
            .where(
                RiderOffer.status == OfferStatus.PENDING.value,
                RiderOffer.expires_at <= now_db,
            )
            .order_by(RiderOffer.expires_at.asc())
            .limit(limit)
        )
    ).all()

    expired_order_ids: list[str] = []
    for offer_id, order_id, rider_id in due_rows:
        try:
            # Strict global lock order: Order -> Rider -> Offer
            order = (
                await session.execute(
                    select(Order)
                    .where(Order.id == order_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            rider = (
                await session.execute(
                    select(Rider)
                    .where(Rider.id == rider_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            offer = (
                await session.execute(
                    select(RiderOffer)
                    .where(RiderOffer.id == offer_id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            ).scalar_one_or_none()
            if offer is None or offer.status != OfferStatus.PENDING.value:
                await session.rollback()
                continue
            check_now = await _db_now(session)
            if check_now < offer.expires_at:
                await session.rollback()
                continue

            offer.status = OfferStatus.EXPIRED.value
            if rider is not None and rider.reserved_load > 0:
                rider.reserved_load -= 1

            if order is not None and order.status == OrderStatus.READY.value and order.rider_id is None:
                order.dispatch_wait_reason = "OFFER_TIMEOUT"
                await enqueue_outbox_event(
                    session,
                    event_type="ORDER_READY",
                    aggregate_id=order.id,
                    payload={"order_id": str(order.id), "reason": "offer_expired"},
                )
                expired_order_ids.append(str(order.id))
            await session.commit()
            OFFERS_EXPIRED_TOTAL.inc()
        except Exception as exc:
            await session.rollback()
            logger.warning("Error expiring offer", extra={"offer_id": str(offer_id), "error": str(exc)})
    return expired_order_ids


async def handle_offline_riders(
    session: AsyncSession,
    redis: Redis,
    rider_ids: list[str],
) -> dict[str, int]:
    """Process riders detected offline (> 60s silent).

    - Expire/revoke their PENDING offers and release reserved_load exactly once.
    - Redispatch affected READY unassigned orders.
    - Do NOT silently reassign PICKED_UP orders; flag active assignments for ops review
      and emit rider_offline tracking events.
    """
    revoked_offers = 0
    flagged_orders = 0
    for rid_str in rider_ids:
        try:
            rid = uuid.UUID(rid_str)
        except ValueError:
            continue

        # Revoke pending offers in Order -> Rider -> Offer lock order
        pending_peek = (
            await session.execute(
                select(RiderOffer.id, RiderOffer.order_id).where(
                    RiderOffer.rider_id == rid,
                    RiderOffer.status == OfferStatus.PENDING.value,
                )
            )
        ).all()
        for oid_offer, order_id in sorted(pending_peek, key=lambda x: str(x[1])):
            order = (
                await session.execute(select(Order).where(Order.id == order_id).with_for_update())
            ).scalar_one_or_none()
            rider = (
                await session.execute(select(Rider).where(Rider.id == rid).with_for_update())
            ).scalar_one_or_none()
            offer = (
                await session.execute(
                    select(RiderOffer).where(RiderOffer.id == oid_offer).with_for_update()
                )
            ).scalar_one_or_none()
            if offer is not None and offer.status == OfferStatus.PENDING.value:
                offer.status = OfferStatus.EXPIRED.value
                if rider is not None and rider.reserved_load > 0:
                    rider.reserved_load -= 1
                if order is not None and order.status == OrderStatus.READY.value and order.rider_id is None:
                    order.dispatch_wait_reason = "RIDER_OFFLINE_REDISPATCH"
                    await enqueue_outbox_event(
                        session,
                        event_type="ORDER_READY",
                        aggregate_id=order.id,
                        payload={"order_id": str(order.id), "reason": "rider_offline"},
                    )
                revoked_offers += 1
            await session.commit()

        # Mark rider offline & flag active orders for operational review (never silently drop picked-up orders)
        rider = (await session.execute(select(Rider).where(Rider.id == rid))).scalar_one_or_none()
        if rider is not None:
            rider.is_online = False
        active_orders = list(
            (
                await session.execute(
                    select(Order).where(
                        Order.rider_id == rid,
                        Order.status.in_([OrderStatus.READY.value, OrderStatus.PICKED_UP.value]),
                    )
                )
            )
            .scalars()
            .all()
        )
        for ao in active_orders:
            ao.requires_ops_review = True
            flagged_orders += 1
        await session.commit()

        for ao in active_orders:
            snapshot = await build_tracking_snapshot(session, redis, ao)
            snapshot["rider_online"] = False
            snapshot["tracking_phase"] = "RIDER_CONNECTIVITY_LOST"
            await publish_tracking_event(redis, ao.id, "rider_offline", snapshot)

    return {"revoked_offers": revoked_offers, "flagged_orders": flagged_orders}


async def reconcile_waiting_ready_orders(
    session: AsyncSession,
    redis: Redis,
    limit: int = 25,
) -> list[str]:
    """Find READY unassigned orders with no active PENDING offer and enqueue dispatch events.

    Uses a single NOT EXISTS query (eliminates N+1 offer checks), skips orders that
    already have an unpublished ORDER_READY outbox event, applies queue backpressure
    so reconciliation never amplifies a backlog into a duplicate storm, and fetches
    the surge map once per batch.
    """
    settings = get_settings()
    try:
        backlog = await get_async_queue_depth(redis, "dispatch")
        if backlog >= settings.redis_dispatch_backlog_limit:
            return []
        mem_info = await redis.info(section="memory")
        used = int(mem_info.get("used_memory") or 0)
        maxmem = int(mem_info.get("maxmemory") or 0)
        if maxmem > 0 and (used / maxmem) * 100.0 >= settings.redis_memory_critical_pct:
            logger.warning(
                "Skipping dispatch reconciliation due to critical Redis memory usage",
                extra={
                    "event_type": "redis_memory_backpressure",
                    "used_memory": used,
                    "maxmemory": maxmem,
                },
            )
            return []
    except Exception:
        pass

    now_db = await _db_now(session)
    has_active_pending = exists(
        select(1).where(
            RiderOffer.order_id == Order.id,
            RiderOffer.status == OfferStatus.PENDING.value,
            RiderOffer.expires_at > now_db,
        )
    )
    has_unpublished_outbox = exists(
        select(1).where(
            OutboxEvent.aggregate_id == Order.id,
            OutboxEvent.event_type == "ORDER_READY",
            OutboxEvent.published_at.is_(None),
            OutboxEvent.attempts < settings.outbox_max_attempts,
        )
    )
    ready_orders = list(
        (
            await session.execute(
                select(Order)
                .where(
                    Order.status == OrderStatus.READY.value,
                    Order.rider_id.is_(None),
                    (Order.next_dispatch_at.is_(None) | (Order.next_dispatch_at <= now_db)),
                    ~has_active_pending,
                    ~has_unpublished_outbox,
                )
                .order_by(Order.next_dispatch_at.asc().nullsfirst(), Order.ready_at.asc())
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )
    if not ready_orders:
        return []

    surge_map = await get_zone_surge_map(session, redis)
    grid = settings.surge_grid_degrees

    # Surge-aware + age-based anti-starvation priority ordering
    prioritized: list[tuple[float, Order]] = []
    for order in ready_orders:
        zid = zone_id_for_coords(order.pickup_latitude, order.pickup_longitude, grid)
        surge = surge_map.get(zid, "NORMAL")
        score = dispatch_priority_score(order.ready_at, surge, now=now_db)
        prioritized.append((score, order))

    prioritized.sort(key=lambda pair: -pair[0])
    enqueued: list[str] = []
    next_retry_at = now_db + timedelta(seconds=max(settings.dispatch_retry_seconds, 15))
    for _, order in prioritized:
        await enqueue_outbox_event(
            session,
            event_type="ORDER_READY",
            aggregate_id=order.id,
            payload={"order_id": str(order.id), "reason": "reconcile"},
        )
        order.next_dispatch_at = next_retry_at
        enqueued.append(str(order.id))
    if enqueued:
        await session.commit()
    return enqueued


async def reconcile_rider_capacity_counters(session: AsyncSession) -> int:
    """Repair rider active_load / reserved_load counters against authoritative DB rows.

    Uses 3 bulk queries to detect mismatches instead of 4 round trips per rider;
    only acquires row locks on riders whose counters actually diverge.
    """
    active_counts = dict(
        (
            await session.execute(
                select(Assignment.rider_id, func.count(Assignment.id))
                .where(Assignment.status == AssignmentStatus.ACTIVE.value)
                .group_by(Assignment.rider_id)
            )
        ).all()
    )
    reserved_counts = dict(
        (
            await session.execute(
                select(RiderOffer.rider_id, func.count(RiderOffer.id))
                .where(RiderOffer.status == OfferStatus.PENDING.value)
                .group_by(RiderOffer.rider_id)
            )
        ).all()
    )
    rider_rows = (
        await session.execute(
            select(Rider.id, Rider.active_load, Rider.reserved_load, Rider.capacity).order_by(Rider.id.asc())
        )
    ).all()

    mismatched_ids = [
        rid
        for rid, active_load, reserved_load, _ in rider_rows
        if active_load != int(active_counts.get(rid, 0))
        or reserved_load != int(reserved_counts.get(rid, 0))
    ]
    if not mismatched_ids:
        return 0

    repaired = 0
    for rider_id in mismatched_ids:
        r_locked = (
            await session.execute(
                select(Rider).where(Rider.id == rider_id).with_for_update().execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()
        if r_locked is None:
            await session.rollback()
            continue
        true_active = int(
            (
                await session.execute(
                    select(func.count(Assignment.id)).where(
                        Assignment.rider_id == r_locked.id,
                        Assignment.status == AssignmentStatus.ACTIVE.value,
                    )
                )
            ).scalar_one()
            or 0
        )
        true_reserved = int(
            (
                await session.execute(
                    select(func.count(RiderOffer.id)).where(
                        RiderOffer.rider_id == r_locked.id,
                        RiderOffer.status == OfferStatus.PENDING.value,
                    )
                )
            ).scalar_one()
            or 0
        )
        if true_active + true_reserved <= r_locked.capacity and (
            r_locked.active_load != true_active or r_locked.reserved_load != true_reserved
        ):
            r_locked.active_load = true_active
            r_locked.reserved_load = true_reserved
            repaired += 1
        await session.commit()
    return repaired
