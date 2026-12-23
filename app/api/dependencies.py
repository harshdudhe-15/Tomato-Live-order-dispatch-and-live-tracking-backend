from __future__ import annotations

import uuid
from dataclasses import dataclass

from fastapi import Depends, Header, Query, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AuthenticationError, AuthorizationError
from app.core.security import decode_token
from app.db.session import get_db
from app.models import Customer, Restaurant, Rider, User, UserRole

bearer_scheme = HTTPBearer(auto_error=False)


@dataclass(frozen=True)
class AuthenticatedActor:
    user_id: uuid.UUID
    actor_id: uuid.UUID
    role: str
    email: str
    token_type: str = "access"
    scoped_order_id: str | None = None


async def _resolve_actor(session: AsyncSession, payload: dict) -> AuthenticatedActor:
    try:
        user_id = uuid.UUID(str(payload["sub"]))
    except ValueError as exc:
        raise AuthenticationError("Malformed token subject.", code="INVALID_TOKEN") from exc

    role = str(payload.get("role", ""))
    if role not in {r.value for r in UserRole}:
        raise AuthenticationError("Invalid role claim.", code="INVALID_TOKEN")

    user = (await session.execute(select(User).where(User.id == user_id))).scalar_one_or_none()
    if user is None or not user.is_active:
        raise AuthenticationError("User account not found or inactive.", code="USER_INACTIVE")
    if user.role != role:
        raise AuthenticationError("Token role mismatch.", code="INVALID_TOKEN")

    actor_id = user.id
    if role == UserRole.CUSTOMER.value:
        cust = (await session.execute(select(Customer).where(Customer.user_id == user.id))).scalar_one_or_none()
        if cust is None:
            raise AuthenticationError("Customer profile missing.", code="PROFILE_MISSING")
        actor_id = cust.id
    elif role == UserRole.RESTAURANT.value:
        rest = (await session.execute(select(Restaurant).where(Restaurant.user_id == user.id))).scalar_one_or_none()
        if rest is None:
            raise AuthenticationError("Restaurant profile missing.", code="PROFILE_MISSING")
        actor_id = rest.id
    elif role == UserRole.RIDER.value:
        rider = (await session.execute(select(Rider).where(Rider.user_id == user.id))).scalar_one_or_none()
        if rider is None:
            raise AuthenticationError("Rider profile missing.", code="PROFILE_MISSING")
        actor_id = rider.id

    return AuthenticatedActor(
        user_id=user.id,
        actor_id=actor_id,
        role=role,
        email=user.email,
        token_type=str(payload.get("token_type", "access")),
        scoped_order_id=str(payload["order_id"]) if payload.get("order_id") else None,
    )


async def get_current_actor(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    authorization: str | None = Header(default=None),
    session: AsyncSession = Depends(get_db),
) -> AuthenticatedActor:
    token: str | None = None
    if credentials is not None and credentials.scheme.lower() == "bearer":
        token = credentials.credentials
    elif authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()

    if not token:
        raise AuthenticationError("Missing Bearer authentication token.", code="MISSING_TOKEN")

    payload = decode_token(token)
    if payload.get("token_type") == "tracking":
        raise AuthenticationError(
            "Tracking tokens may only be used on the SSE tracking endpoint.",
            code="INVALID_TOKEN_SCOPE",
        )
    return await _resolve_actor(session, payload)


async def get_tracking_actor(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    token: str | None = Query(default=None, description="Short-lived order-scoped tracking token for EventSource"),
    session: AsyncSession = Depends(get_db),
) -> AuthenticatedActor:
    raw_token = credentials.credentials if credentials and credentials.scheme.lower() == "bearer" else token
    if not raw_token:
        raise AuthenticationError("Missing authentication token for tracking.", code="MISSING_TOKEN")
    payload = decode_token(raw_token)
    return await _resolve_actor(session, payload)


def require_roles(*allowed_roles: UserRole):
    allowed = {r.value for r in allowed_roles}

    async def _checker(actor: AuthenticatedActor = Depends(get_current_actor)) -> AuthenticatedActor:
        if actor.role not in allowed:
            raise AuthorizationError(
                f"Role '{actor.role}' is not permitted to access this resource.",
                code="INSUFFICIENT_ROLE",
            )
        return actor

    return _checker


def client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"
