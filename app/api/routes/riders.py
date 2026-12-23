from __future__ import annotations

import time
import uuid

from fastapi import APIRouter, Depends
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import AuthenticatedActor, require_roles
from app.core.config import get_settings
from app.core.errors import AuthorizationError
from app.core.metrics import LOCATION_INGEST_DURATION
from app.core.rate_limit import check_rate_limit
from app.db.redis import get_redis
from app.db.session import get_db
from app.models import UserRole
from app.schemas.operations import (
    OfferAcceptResponse,
    RiderLocationRequest,
    RiderLocationResponse,
    RiderOffersResponse,
)
from app.services.dispatch_service import accept_offer, list_valid_rider_offers
from app.services.location_service import ingest_rider_location

router = APIRouter(prefix="/api/riders", tags=["Riders"])


def _verify_rider_ownership(path_rider_id: uuid.UUID, actor: AuthenticatedActor) -> None:
    if actor.role == UserRole.ADMIN.value:
        return
    if actor.role != UserRole.RIDER.value or actor.actor_id != path_rider_id:
        raise AuthorizationError("You may only access your own rider resource.", code="RIDER_ACCESS_DENIED")


@router.post(
    "/{id}/location",
    response_model=RiderLocationResponse,
    summary="Ingest rider GPS ping into Redis GEO (every ~5s)",
)
async def update_rider_location(
    id: uuid.UUID,
    payload: RiderLocationRequest,
    actor: AuthenticatedActor = Depends(require_roles(UserRole.RIDER)),
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict:
    _verify_rider_ownership(id, actor)
    settings = get_settings()
    await check_rate_limit(
        redis=redis,
        category="rider_location",
        identity=str(id),
        limit=settings.rate_limit_location_per_min,
    )
    start = time.perf_counter()
    try:
        return await ingest_rider_location(
            redis=redis,
            session=session,
            rider_id=id,
            lat=payload.lat,
            lng=payload.lng,
            speed=payload.speed,
            heading=payload.heading,
            timestamp=payload.timestamp,
        )
    finally:
        LOCATION_INGEST_DURATION.observe(time.perf_counter() - start)


@router.get(
    "/{id}/offers",
    response_model=RiderOffersResponse,
    summary="List currently valid (non-expired) PENDING offers for the rider",
)
async def get_rider_offers(
    id: uuid.UUID,
    actor: AuthenticatedActor = Depends(require_roles(UserRole.RIDER)),
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict:
    _verify_rider_ownership(id, actor)
    settings = get_settings()
    await check_rate_limit(
        redis=redis,
        category="offer_poll",
        identity=str(id),
        limit=settings.rate_limit_offer_poll_per_min,
    )
    offers = await list_valid_rider_offers(session, id)
    return {"offers": offers}


@router.post(
    "/{id}/offers/{offerId}/accept",
    response_model=OfferAcceptResponse,
    summary="Atomically accept a pending dispatch offer (empty body supported)",
)
async def accept_rider_offer(
    id: uuid.UUID,
    offerId: uuid.UUID,
    actor: AuthenticatedActor = Depends(require_roles(UserRole.RIDER)),
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict:
    _verify_rider_ownership(id, actor)
    settings = get_settings()
    await check_rate_limit(
        redis=redis,
        category="offer_accept",
        identity=str(id),
        limit=settings.rate_limit_offer_accept_per_min,
    )
    return await accept_offer(
        session=session,
        redis=redis,
        rider_id=id,
        offer_id=offerId,
    )
