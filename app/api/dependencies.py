from __future__ import annotations

import time
import uuid
from dataclasses import dataclass

from fastapi import Depends, Header, Query, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AuthenticationError, AuthorizationError
from app.core.security import decode_token
from app.db.session import get_db
from app.models import Customer, Restaurant, Rider, User, UserRole

bearer_scheme = HTTPBearer(auto_error=False)

# Bounded short-lived in-process cache keyed by user_id -> (expires_mono, role, is_active, email, actor_id).
# Eliminates 2 redundant DB queries on high-frequency authenticated GPS pings while still
# validating JWT signature, expiry, role claim, active status, and ownership on every request.
_ACTOR_CACHE_MAX_SIZE = 2048
_actor_cache: dict[uuid.UUID, tuple[float, str, bool, str, uuid.UUID]] = {}


def invalidate_actor_cache(user_id: uuid.UUID | None = None) -> None:
    if user_id is None:
        _actor_cache.clear()
    else:
        _actor_cache.pop(user_id, None)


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

    ttl = max(0.0, float(get_settings().auth_actor_cache_ttl_seconds))
    now_mono = time.monotonic()
    token_type = str(payload.get("token_type", "access"))
    scoped_order_id = str(payload["order_id"]) if payload.get("order_id") else None

    if ttl > 0:
        cached = _actor_cache.get(user_id)
        if cached is not None and cached[0] > now_mono:
            _, cached_role, cached_active, cached_email, cached_actor_id = cached
            if not cached_active:
                raise AuthenticationError("User account not found or inactive.", code="USER_INACTIVE")
            if cached_role != role:
                raise AuthenticationError("Token role mismatch.", code="INVALID_TOKEN")
            return AuthenticatedActor(
                user_id=user_id,
                actor_id=cached_actor_id,
                role=role,
                email=cached_email,
                token_type=token_type,
                scoped_order_id=scoped_order_id,
            )

    # Single LEFT JOIN round trip instead of 2 sequential SELECTs.
    stmt = (
        select(
            User.id,
            User.role,
            User.is_active,
            User.email,
            Customer.id.label("customer_id"),
            Restaurant.id.label("restaurant_id"),
            Rider.id.label("rider_id"),
        )
        .outerjoin(Customer, Customer.user_id == User.id)
        .outerjoin(Restaurant, Restaurant.user_id == User.id)
        .outerjoin(Rider, Rider.user_id == User.id)
        .where(User.id == user_id)
    )
    row = (await session.execute(stmt)).one_or_none()
    if row is None or not row.is_active:
        raise AuthenticationError("User account not found or inactive.", code="USER_INACTIVE")
    if row.role != role:
        raise AuthenticationError("Token role mismatch.", code="INVALID_TOKEN")

    actor_id = row.id
    if role == UserRole.CUSTOMER.value:
        if row.customer_id is None:
            raise AuthenticationError("Customer profile missing.", code="PROFILE_MISSING")
        actor_id = row.customer_id
    elif role == UserRole.RESTAURANT.value:
        if row.restaurant_id is None:
            raise AuthenticationError("Restaurant profile missing.", code="PROFILE_MISSING")
        actor_id = row.restaurant_id
    elif role == UserRole.RIDER.value:
        if row.rider_id is None:
            raise AuthenticationError("Rider profile missing.", code="PROFILE_MISSING")
        actor_id = row.rider_id

    if ttl > 0:
        if len(_actor_cache) >= _ACTOR_CACHE_MAX_SIZE:
            # Evict expired entries first, then oldest inserted entries to keep memory bounded
            expired = [k for k, v in _actor_cache.items() if v[0] <= now_mono]
            for k in expired:
                _actor_cache.pop(k, None)
            if len(_actor_cache) >= _ACTOR_CACHE_MAX_SIZE:
                _actor_cache.pop(next(iter(_actor_cache)), None)
        _actor_cache[user_id] = (now_mono + ttl, row.role, row.is_active, row.email, actor_id)

    return AuthenticatedActor(
        user_id=row.id,
        actor_id=actor_id,
        role=role,
        email=row.email,
        token_type=token_type,
        scoped_order_id=scoped_order_id,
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
