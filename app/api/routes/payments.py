from __future__ import annotations

from fastapi import APIRouter, Depends, Header, Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import client_ip
from app.core.config import get_settings
from app.core.rate_limit import check_rate_limit
from app.db.redis import get_redis
from app.db.session import get_db
from app.schemas.operations import PaymentWebhookResponse
from app.services.payment_service import process_payment_webhook

router = APIRouter(prefix="/api/payments", tags=["Payments"])


@router.post(
    "/webhook",
    response_model=PaymentWebhookResponse,
    summary="Receive HMAC-SHA256 signed payment webhook (no JWT required)",
)
async def payment_webhook(
    request: Request,
    x_signature: str = Header(default="", alias="X-Signature"),
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> dict:
    """Verify raw-body HMAC signature, enforce timestamp window & event_id replay protection."""
    settings = get_settings()
    # Separate high-capacity protection for webhooks (never uses ordinary customer limits).
    await check_rate_limit(
        redis=redis,
        category="payment_webhook",
        identity=client_ip(request),
        limit=settings.rate_limit_webhook_per_min,
    )
    raw_body = await request.body()
    return await process_payment_webhook(
        session=session,
        raw_body=raw_body,
        signature_header=x_signature,
    )
