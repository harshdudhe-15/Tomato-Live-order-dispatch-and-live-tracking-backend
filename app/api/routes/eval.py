from __future__ import annotations

import math
import uuid

from fastapi import APIRouter, Depends
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import NotFoundError
from app.core.security import create_access_token, hash_password
from app.db.redis import get_redis
from app.db.session import get_db
from app.models import Customer, Restaurant, Rider, User, UserRole
from app.schemas.auth import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderActor,
    EvalSimpleActor,
)
from app.services.location_service import seed_rider_locations_bulk

router = APIRouter(prefix="/api/eval", tags=["Evaluation"])

# Precompute one dummy hash for bulk eval actors so seeding 100+ actors is fast.
_EVAL_PASSWORD_HASH: str | None = None


def _get_eval_password_hash() -> str:
    global _EVAL_PASSWORD_HASH
    if _EVAL_PASSWORD_HASH is None:
        _EVAL_PASSWORD_HASH = hash_password("eval-only-generated-account")
    return _EVAL_PASSWORD_HASH


def _offset_coord(base_lat: float, base_lng: float, index: int, spread_km: float = 0.8) -> tuple[float, float]:
    """Deterministically scatter actors near (base_lat, base_lng)."""
    angle = (index * 2.399963229728653)  # golden angle radians
    radius_km = spread_km * math.sqrt((index + 1) / max(1, 50))
    radius_km = min(spread_km, radius_km)
    d_lat = (radius_km / 111.0) * math.cos(angle)
    cos_lat = max(0.2, math.cos(math.radians(base_lat)))
    d_lng = (radius_km / (111.0 * cos_lat)) * math.sin(angle)
    return round(max(-85.0, min(85.0, base_lat + d_lat)), 6), round(
        max(-180.0, min(180.0, base_lng + d_lng)), 6
    )


@router.post(
    "/actors",
    response_model=EvalActorsResponse,
    summary="Bulk-create evaluator actors with valid JWTs and fresh Redis rider locations",
)
async def create_eval_actors(
    payload: EvalActorsRequest,
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> EvalActorsResponse:
    """Enabled only when ENABLE_EVAL_ENDPOINTS=true. Must be disabled in normal production."""
    settings = get_settings()
    if not settings.enable_eval_endpoints:
        raise NotFoundError("Evaluation endpoints are disabled.", code="EVAL_DISABLED")

    pw_hash = _get_eval_password_hash()
    base_lat, base_lng = payload.near.lat, payload.near.lng
    batch_tag = uuid.uuid4().hex[:8]

    users: list[User] = []
    riders: list[Rider] = []
    restaurants: list[Restaurant] = []
    customers: list[Customer] = []

    rider_out: list[EvalRiderActor] = []
    restaurant_out: list[EvalSimpleActor] = []
    customer_out: list[EvalSimpleActor] = []
    redis_seed_entries: list[tuple[str, float, float]] = []

    for i in range(payload.riders):
        uid = uuid.uuid4()
        rid = uuid.uuid4()
        users.append(
            User(
                id=uid,
                email=f"eval.rider.{batch_tag}.{i}@tomato.local",
                password_hash=pw_hash,
                role=UserRole.RIDER.value,
                is_active=True,
            )
        )
        riders.append(
            Rider(
                id=rid,
                user_id=uid,
                name=f"Eval Rider {i + 1}",
                capacity=payload.rider_capacity,
                active_load=0,
                reserved_load=0,
                is_active=True,
                is_online=True,
            )
        )
        lat, lng = _offset_coord(base_lat, base_lng, i, spread_km=1.2)
        redis_seed_entries.append((str(rid), lat, lng))
        token = create_access_token(subject=str(uid), role=UserRole.RIDER.value, actor_id=str(rid))
        rider_out.append(EvalRiderActor(id=str(rid), token=token, capacity=payload.rider_capacity))

    for i in range(payload.restaurants):
        uid = uuid.uuid4()
        rest_id = uuid.uuid4()
        lat, lng = _offset_coord(base_lat, base_lng, i, spread_km=0.5)
        users.append(
            User(
                id=uid,
                email=f"eval.restaurant.{batch_tag}.{i}@tomato.local",
                password_hash=pw_hash,
                role=UserRole.RESTAURANT.value,
                is_active=True,
            )
        )
        restaurants.append(
            Restaurant(
                id=rest_id,
                user_id=uid,
                name=f"Eval Restaurant {i + 1}",
                latitude=lat,
                longitude=lng,
            )
        )
        token = create_access_token(subject=str(uid), role=UserRole.RESTAURANT.value, actor_id=str(rest_id))
        restaurant_out.append(EvalSimpleActor(id=str(rest_id), token=token))

    for i in range(payload.customers):
        uid = uuid.uuid4()
        cust_id = uuid.uuid4()
        users.append(
            User(
                id=uid,
                email=f"eval.customer.{batch_tag}.{i}@tomato.local",
                password_hash=pw_hash,
                role=UserRole.CUSTOMER.value,
                is_active=True,
            )
        )
        customers.append(
            Customer(
                id=cust_id,
                user_id=uid,
                name=f"Eval Customer {i + 1}",
            )
        )
        token = create_access_token(subject=str(uid), role=UserRole.CUSTOMER.value, actor_id=str(cust_id))
        customer_out.append(EvalSimpleActor(id=str(cust_id), token=token))

    if users:
        session.add_all(users)
        await session.flush()
    if riders:
        session.add_all(riders)
    if restaurants:
        session.add_all(restaurants)
    if customers:
        session.add_all(customers)
    await session.commit()

    if redis_seed_entries:
        await seed_rider_locations_bulk(redis, redis_seed_entries)

    return EvalActorsResponse(
        riders=rider_out,
        restaurants=restaurant_out,
        customers=customer_out,
    )
