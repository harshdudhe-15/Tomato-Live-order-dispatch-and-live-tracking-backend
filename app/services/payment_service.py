from __future__ import annotations

import json
import uuid
from decimal import Decimal, InvalidOperation
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import BusinessRuleError, ConflictError, NotFoundError
from app.core.logging import get_logger
from app.core.metrics import PAYMENT_VERIFICATION_FAILURES
from app.core.security import sha256_hex, verify_webhook_signature
from app.models import (
    Order,
    OrderStatus,
    Payment,
    PaymentRecordStatus,
    PaymentStatus,
    WebhookEvent,
    WebhookProcessingStatus,
)

logger = get_logger(__name__)

SUPPORTED_WEBHOOK_EVENTS = {"payment.succeeded", "payment.failed"}


async def process_payment_webhook(
    *,
    session: AsyncSession,
    raw_body: bytes,
    signature_header: str,
) -> dict[str, Any]:
    """Verify HMAC-SHA256 signature on raw body, enforce replay protection, and process idempotently."""
    settings = get_settings()

    # 1-8. Signature & timestamp verification strictly BEFORE parsing JSON.
    try:
        verify_webhook_signature(
            header_value=signature_header,
            raw_body=raw_body,
            secret=settings.payment_webhook_secret,
            tolerance_seconds=settings.webhook_tolerance_seconds,
            future_skew_seconds=settings.webhook_future_skew_seconds,
        )
    except Exception as exc:
        code = getattr(exc, "code", "INVALID_SIGNATURE")
        PAYMENT_VERIFICATION_FAILURES.labels(reason=code).inc()
        raise

    payload_hash = sha256_hex(raw_body)

    # 9. Parse JSON only after signature verification passes.
    try:
        event = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        PAYMENT_VERIFICATION_FAILURES.labels(reason="INVALID_JSON").inc()
        raise BusinessRuleError("Webhook body must be valid JSON.", code="INVALID_PAYLOAD") from exc

    if not isinstance(event, dict):
        raise BusinessRuleError("Webhook body must be a JSON object.", code="INVALID_PAYLOAD")

    event_id = str(event.get("id") or "").strip()
    event_type = str(event.get("type") or "").strip()
    data = event.get("data")

    if not event_id:
        raise BusinessRuleError("Webhook event 'id' is required.", code="INVALID_PAYLOAD")
    if event_type not in SUPPORTED_WEBHOOK_EVENTS:
        raise BusinessRuleError(
            f"Unsupported webhook event type '{event_type}'.",
            code="UNSUPPORTED_EVENT_TYPE",
        )
    if not isinstance(data, dict):
        raise BusinessRuleError("Webhook 'data' object is required.", code="INVALID_PAYLOAD")

    order_id_raw = str(data.get("order_id") or "").strip()
    try:
        order_id = uuid.UUID(order_id_raw)
    except ValueError as exc:
        raise BusinessRuleError("Invalid order_id in webhook data.", code="INVALID_ORDER_ID") from exc

    try:
        raw_amount = data.get("amount")
        if raw_amount is None or isinstance(raw_amount, bool):
            raise InvalidOperation("Missing amount")
        webhook_amount = Decimal(str(raw_amount)).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError) as exc:
        raise BusinessRuleError("Invalid payment amount in webhook data.", code="INVALID_AMOUNT") from exc

    if webhook_amount < Decimal("0.00"):
        raise BusinessRuleError("Payment amount cannot be negative.", code="INVALID_AMOUNT")

    currency = str(data.get("currency") or "INR").upper()

    # Check/reserve webhook event_id atomically for replay protection.
    existing_evt = (
        await session.execute(select(WebhookEvent).where(WebhookEvent.event_id == event_id))
    ).scalar_one_or_none()
    if existing_evt is not None:
        if existing_evt.payload_hash != payload_hash:
            raise ConflictError(
                "Webhook event ID was already processed with a different payload.",
                code="WEBHOOK_PAYLOAD_CONFLICT",
            )
        order_peek = (
            await session.execute(select(Order).where(Order.id == order_id))
        ).scalar_one_or_none()
        return {
            "status": "ok",
            "event_id": event_id,
            "duplicate": True,
            "order_id": str(order_id),
            "payment_status": order_peek.payment_status if order_peek else None,
            "message": "Duplicate webhook event acknowledged without reprocessing.",
        }

    # Lock order row to prevent races with cancellation or concurrent payment events.
    order = (
        await session.execute(select(Order).where(Order.id == order_id).with_for_update())
    ).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Referenced order not found.", code="ORDER_NOT_FOUND")

    # Verify amount matches authoritative order total.
    expected_amount = Decimal(str(order.total)).quantize(Decimal("0.01"))
    if webhook_amount != expected_amount:
        PAYMENT_VERIFICATION_FAILURES.labels(reason="AMOUNT_MISMATCH").inc()
        raise BusinessRuleError(
            f"Webhook amount ({webhook_amount}) does not match order total ({expected_amount}).",
            code="AMOUNT_MISMATCH",
        )

    webhook_record = WebhookEvent(
        id=uuid.uuid4(),
        event_id=event_id,
        event_type=event_type,
        payload_hash=payload_hash,
        processing_status=WebhookProcessingStatus.PROCESSED.value,
        processed_at=func.now(),
    )
    session.add(webhook_record)
    try:
        await session.flush()
    except IntegrityError as exc:
        await session.rollback()
        existing_evt = (
            await session.execute(select(WebhookEvent).where(WebhookEvent.event_id == event_id))
        ).scalar_one_or_none()
        if existing_evt is not None and existing_evt.payload_hash != payload_hash:
            raise ConflictError(
                "Webhook event ID was already processed with a different payload.",
                code="WEBHOOK_PAYLOAD_CONFLICT",
            ) from exc
        order_peek = (
            await session.execute(select(Order).where(Order.id == order_id))
        ).scalar_one_or_none()
        return {
            "status": "ok",
            "event_id": event_id,
            "duplicate": True,
            "order_id": str(order_id),
            "payment_status": order_peek.payment_status if order_peek else None,
            "message": "Duplicate webhook event acknowledged without reprocessing.",
        }

    message = "Payment webhook processed."
    if event_type == "payment.succeeded":
        if order.status == OrderStatus.CANCELLED.value:
            # Late payment on cancelled order: never resurrect the order.
            order.payment_status = PaymentStatus.REFUND_REQUIRED.value
            session.add(
                Payment(
                    id=uuid.uuid4(),
                    order_id=order.id,
                    amount=webhook_amount,
                    currency=currency,
                    status=PaymentRecordStatus.REFUND_REQUIRED.value,
                    provider_event_id=event_id,
                    paid_at=func.now(),
                )
            )
            webhook_record.processing_status = WebhookProcessingStatus.IGNORED.value
            message = "Late payment received for cancelled order; marked REFUND_REQUIRED."
        elif order.payment_status == PaymentStatus.PAID.value:
            # Different event ID for an already paid order: ignore duplicate payment side effect.
            webhook_record.processing_status = WebhookProcessingStatus.IGNORED.value
            message = "Order is already paid; duplicate success event ignored."
        else:
            # Payment succeeded: update payment_status to PAID, do NOT auto-accept order.
            order.payment_status = PaymentStatus.PAID.value
            order.version = (order.version or 1) + 1
            session.add(
                Payment(
                    id=uuid.uuid4(),
                    order_id=order.id,
                    amount=webhook_amount,
                    currency=currency,
                    status=PaymentRecordStatus.SUCCEEDED.value,
                    provider_event_id=event_id,
                    paid_at=func.now(),
                )
            )
            message = "Payment succeeded. Order awaits restaurant acceptance."
    elif event_type == "payment.failed":
        if order.payment_status not in (PaymentStatus.PAID.value, PaymentStatus.REFUND_REQUIRED.value):
            order.payment_status = PaymentStatus.FAILED.value
            order.version = (order.version or 1) + 1
            session.add(
                Payment(
                    id=uuid.uuid4(),
                    order_id=order.id,
                    amount=webhook_amount,
                    currency=currency,
                    status=PaymentRecordStatus.FAILED.value,
                    provider_event_id=event_id,
                )
            )
            message = "Payment failure recorded."
        else:
            webhook_record.processing_status = WebhookProcessingStatus.IGNORED.value
            message = "Payment failure ignored because order already has a terminal payment state."

    await session.commit()
    return {
        "status": "ok",
        "event_id": event_id,
        "duplicate": False,
        "order_id": str(order.id),
        "payment_status": order.payment_status,
        "message": message,
    }
