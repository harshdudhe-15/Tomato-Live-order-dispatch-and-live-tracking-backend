from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, Request, status
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import AuthenticatedActor, client_ip, get_current_actor
from app.core.config import get_settings
from app.core.errors import AuthenticationError, ConflictError
from app.core.rate_limit import check_rate_limit
from app.core.security import create_access_token, hash_password, verify_password
from app.db.redis import get_redis
from app.db.session import get_db
from app.models import Customer, Restaurant, Rider, User, UserRole
from app.schemas.auth import (
    AuthTokenResponse,
    LoginRequest,
    RegisterRequest,
    UserProfileResponse,
)

router = APIRouter(prefix="/api/auth", tags=["Authentication"])


@router.post(
    "/register",
    response_model=AuthTokenResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Register a new customer, restaurant, or rider account",
)
async def register(
    payload: RegisterRequest,
    session: AsyncSession = Depends(get_db),
) -> AuthTokenResponse:
    """Public registration never allows self-assigning the admin role."""
    settings = get_settings()
    email = payload.email.lower().strip()
    existing = (await session.execute(select(User).where(User.email == email))).scalar_one_or_none()
    if existing is not None:
        raise ConflictError("An account with this email already exists.", code="EMAIL_EXISTS")

    user = User(
        id=uuid.uuid4(),
        email=email,
        password_hash=hash_password(payload.password),
        role=payload.role,
        is_active=True,
    )
    session.add(user)
    await session.flush()

    actor_id = user.id
    if payload.role == UserRole.CUSTOMER.value:
        cust = Customer(id=uuid.uuid4(), user_id=user.id, name=payload.name.strip())
        session.add(cust)
        await session.flush()
        actor_id = cust.id
    elif payload.role == UserRole.RESTAURANT.value:
        rest = Restaurant(
            id=uuid.uuid4(),
            user_id=user.id,
            name=payload.name.strip(),
            latitude=float(payload.latitude),
            longitude=float(payload.longitude),
        )
        session.add(rest)
        await session.flush()
        actor_id = rest.id
    elif payload.role == UserRole.RIDER.value:
        rider = Rider(
            id=uuid.uuid4(),
            user_id=user.id,
            name=payload.name.strip(),
            capacity=payload.capacity,
            active_load=0,
            reserved_load=0,
            is_active=True,
            is_online=False,
        )
        session.add(rider)
        await session.flush()
        actor_id = rider.id

    await session.commit()
    await session.refresh(user)

    token = create_access_token(subject=str(user.id), role=user.role, actor_id=str(actor_id))
    return AuthTokenResponse(
        access_token=token,
        expires_in=settings.jwt_access_token_expire_minutes * 60,
        user=UserProfileResponse(
            user_id=user.id,
            actor_id=actor_id,
            email=user.email,
            role=user.role,
            name=payload.name.strip(),
            is_active=user.is_active,
            created_at=user.created_at,
        ),
    )


@router.post("/login", response_model=AuthTokenResponse, summary="Authenticate and obtain JWT")
async def login(
    payload: LoginRequest,
    request: Request,
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> AuthTokenResponse:
    settings = get_settings()
    await check_rate_limit(
        redis=redis,
        category="login",
        identity=client_ip(request),
        limit=settings.rate_limit_login_per_min,
    )

    email = payload.email.lower().strip()
    user = (await session.execute(select(User).where(User.email == email))).scalar_one_or_none()
    if user is None or not user.is_active or not verify_password(payload.password, user.password_hash):
        raise AuthenticationError("Invalid email or password.", code="INVALID_CREDENTIALS")

    actor_id = user.id
    name = user.email
    if user.role == UserRole.CUSTOMER.value:
        cust = (await session.execute(select(Customer).where(Customer.user_id == user.id))).scalar_one_or_none()
        if cust:
            actor_id, name = cust.id, cust.name
    elif user.role == UserRole.RESTAURANT.value:
        rest = (await session.execute(select(Restaurant).where(Restaurant.user_id == user.id))).scalar_one_or_none()
        if rest:
            actor_id, name = rest.id, rest.name
    elif user.role == UserRole.RIDER.value:
        rider = (await session.execute(select(Rider).where(Rider.user_id == user.id))).scalar_one_or_none()
        if rider:
            actor_id, name = rider.id, rider.name

    token = create_access_token(subject=str(user.id), role=user.role, actor_id=str(actor_id))
    return AuthTokenResponse(
        access_token=token,
        expires_in=settings.jwt_access_token_expire_minutes * 60,
        user=UserProfileResponse(
            user_id=user.id,
            actor_id=actor_id,
            email=user.email,
            role=user.role,
            name=name,
            is_active=user.is_active,
            created_at=user.created_at,
        ),
    )


@router.get("/me", response_model=UserProfileResponse, summary="Return authenticated actor profile")
async def me(
    actor: AuthenticatedActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
) -> UserProfileResponse:
    user = (await session.execute(select(User).where(User.id == actor.user_id))).scalar_one()
    name = user.email
    if actor.role == UserRole.CUSTOMER.value:
        cust = (await session.execute(select(Customer).where(Customer.id == actor.actor_id))).scalar_one_or_none()
        if cust:
            name = cust.name
    elif actor.role == UserRole.RESTAURANT.value:
        rest = (await session.execute(select(Restaurant).where(Restaurant.id == actor.actor_id))).scalar_one_or_none()
        if rest:
            name = rest.name
    elif actor.role == UserRole.RIDER.value:
        rider = (await session.execute(select(Rider).where(Rider.id == actor.actor_id))).scalar_one_or_none()
        if rider:
            name = rider.name
    return UserProfileResponse(
        user_id=user.id,
        actor_id=actor.actor_id,
        email=user.email,
        role=user.role,
        name=name,
        is_active=user.is_active,
        created_at=user.created_at,
    )
