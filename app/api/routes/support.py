from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.ai.agent import answer_support_question
from app.api.dependencies import AuthenticatedActor, get_current_actor
from app.core.config import get_settings
from app.core.errors import BusinessRuleError
from app.core.rate_limit import check_rate_limit
from app.db.redis import get_redis
from app.db.session import get_db
from app.schemas.operations import SupportAskRequest, SupportAskResponse
from app.services.order_service import get_order_with_items, verify_order_read_access

router = APIRouter(prefix="/api/support", tags=["AI Support"])


@router.post(
    "/ask",
    response_model=SupportAskResponse,
    summary="Ask grounded AI customer support about an authorized order",
)
async def ask_support(
    payload: SupportAskRequest,
    actor: AuthenticatedActor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict:
    settings = get_settings()
    await check_rate_limit(
        redis=redis,
        category="support",
        identity=str(actor.actor_id),
        limit=settings.rate_limit_support_per_min,
    )
    try:
        order_id = uuid.UUID(payload.order_id)
    except ValueError as exc:
        raise BusinessRuleError("order_id must be a valid UUID.", code="INVALID_ORDER_ID", status_code=422) from exc

    order = await get_order_with_items(session, order_id)
    verify_order_read_access(order, actor.role, actor.actor_id)

    return await answer_support_question(
        session=session,
        redis=redis,
        order=order,
        role=actor.role,
        actor_id=actor.actor_id,
        question=payload.resolved_question,
    )
