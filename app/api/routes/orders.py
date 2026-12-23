from __future__ import annotations

import uuid
from typing import Any

from fastapi import APIRouter, Depends, Header, Response, status
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import AuthenticatedActor, get_current_actor, require_roles
from app.core.config import get_settings
from app.core.rate_limit import check_rate_limit
from app.core.security import create_tracking_token
from app.db.redis import get_redis
from app.db.session import get_db
from app.models import Order, OrderItem, UserRole
from app.schemas.orders import (
    OrderCreateRequest,
    OrderResponse,
    OrderStatusUpdateRequest,
    TrackingTokenResponse,
    serialize_order,
)
from app.services.order_service import (
    create_order_idempotent,
    get_order_with_items,
    transition_order_status,
    verify_order_read_access,
)

router = APIRouter(prefix="/api/orders", tags=["Orders"])


@router.post(
    "",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create an order idempotently (requires Idempotency-Key)",
)
async def create_order(
    payload: OrderCreateRequest,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: AuthenticatedActor = Depends(require_roles(UserRole.CUSTOMER)),
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict[str, Any]:
    settings = get_settings()
    await check_rate_limit(
        redis=redis,
        category="order_create",
        identity=str(actor.actor_id),
        limit=settings.rate_limit_order_create_per_min,
    )
    body, status_code, is_replay = await create_order_idempotent(
        session=session,
        customer_id=actor.actor_id,
        user_id=actor.user_id,
        idempotency_key=idempotency_key or "",
        payload=payload,
    )
    response.status_code = status.HTTP_200_OK if is_replay else status_code
    if is_replay:
        response.headers["X-Idempotent-Replay"] = "true"
    return body


@router.get("", summary="List orders visible to the authenticated actor")
async def list_orders(
    actor: AuthenticatedActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
) -> list[dict[str, Any]]:
    stmt = select(Order).order_by(Order.created_at.desc()).limit(100)
    if actor.role == UserRole.CUSTOMER.value:
        stmt = stmt.where(Order.customer_id == actor.actor_id)
    elif actor.role == UserRole.RESTAURANT.value:
        stmt = stmt.where(Order.restaurant_id == actor.actor_id)
    elif actor.role == UserRole.RIDER.value:
        stmt = stmt.where(Order.rider_id == actor.actor_id)

    orders = list((await session.execute(stmt)).scalars().all())
    if not orders:
        return []
    order_ids = [o.id for o in orders]
    all_items = list(
        (await session.execute(select(OrderItem).where(OrderItem.order_id.in_(order_ids)))).scalars().all()
    )
    items_by_order: dict[uuid.UUID, list[OrderItem]] = {}
    for it in all_items:
        items_by_order.setdefault(it.order_id, []).append(it)
    return [serialize_order(o, items_by_order.get(o.id, [])) for o in orders]


@router.get("/{id}", response_model=OrderResponse, summary="Retrieve an order by UUID")
async def get_order(
    id: uuid.UUID,
    actor: AuthenticatedActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    order = await get_order_with_items(session, id)
    verify_order_read_access(order, actor.role, actor.actor_id)
    return serialize_order(order, order.items)


@router.post(
    "/{id}/status",
    response_model=OrderResponse,
    summary="Transition order status according to role and state machine rules",
)
async def update_order_status(
    id: uuid.UUID,
    payload: OrderStatusUpdateRequest,
    actor: AuthenticatedActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict[str, Any]:
    return await transition_order_status(
        session=session,
        redis=redis,
        order_id=id,
        target_status=payload.resolved_status,
        role=actor.role,
        actor_id=actor.actor_id,
        user_id=actor.user_id,
        reason=payload.reason,
    )


@router.post(
    "/{id}/tracking-token",
    response_model=TrackingTokenResponse,
    summary="Mint a short-lived order-scoped token for browser EventSource clients",
)
async def create_order_tracking_token(
    id: uuid.UUID,
    actor: AuthenticatedActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
) -> TrackingTokenResponse:
    settings = get_settings()
    order = await get_order_with_items(session, id)
    verify_order_read_access(order, actor.role, actor.actor_id)
    token = create_tracking_token(
        subject=str(actor.user_id),
        role=actor.role,
        actor_id=str(actor.actor_id),
        order_id=str(order.id),
    )
    return TrackingTokenResponse(
        order_id=str(order.id),
        tracking_token=token,
        expires_in=settings.tracking_token_expire_minutes * 60,
    )
