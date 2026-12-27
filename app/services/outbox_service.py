from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.logging import get_logger
from app.models import OutboxEvent

logger = get_logger(__name__)


async def enqueue_outbox_event(
    session: AsyncSession,
    event_type: str,
    aggregate_id: uuid.UUID,
    payload: dict[str, Any] | None = None,
    delay_seconds: float = 0.0,
) -> OutboxEvent:
    """Persist an outbox event inside the caller's active DB transaction."""
    next_attempt = func.now()
    if delay_seconds > 0:
        next_attempt = func.now() + timedelta(seconds=delay_seconds)
    event = OutboxEvent(
        id=uuid.uuid4(),
        event_type=event_type,
        aggregate_id=aggregate_id,
        payload=payload or {},
        next_attempt_at=next_attempt,
    )
    session.add(event)
    return event


async def claim_outbox_batch(
    session: AsyncSession,
    worker_id: str,
    batch_size: int | None = None,
    lease_seconds: int = 30,
) -> list[OutboxEvent]:
    """Claim unpublished outbox events using FOR UPDATE SKIP LOCKED.

    Multiple relay replicas can safely run concurrently without duplicate
    simultaneous claims; stale leases are automatically reclaimable.
    """
    settings = get_settings()
    limit = batch_size or settings.outbox_batch_size
    lease_cutoff = datetime.now(UTC) - timedelta(seconds=lease_seconds)

    stmt = (
        select(OutboxEvent)
        .where(
            OutboxEvent.published_at.is_(None),
            OutboxEvent.attempts < settings.outbox_max_attempts,
            OutboxEvent.next_attempt_at <= func.now(),
            (OutboxEvent.locked_at.is_(None) | (OutboxEvent.locked_at < lease_cutoff)),
        )
        .order_by(OutboxEvent.next_attempt_at.asc(), OutboxEvent.created_at.asc())
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    rows = list((await session.execute(stmt)).scalars().all())
    if not rows:
        return []

    ids = [r.id for r in rows]
    await session.execute(
        update(OutboxEvent)
        .where(OutboxEvent.id.in_(ids))
        .values(locked_by=worker_id, locked_at=func.now())
    )
    await session.commit()
    return rows


async def mark_outbox_published(session: AsyncSession, event_id: uuid.UUID) -> None:
    await session.execute(
        update(OutboxEvent)
        .where(OutboxEvent.id == event_id)
        .values(
            published_at=func.now(),
            locked_by=None,
            locked_at=None,
            last_error=None,
        )
    )
    await session.commit()


async def mark_outbox_published_bulk(session: AsyncSession, event_ids: list[uuid.UUID]) -> None:
    """Mark a batch of published outbox events in ONE SQL UPDATE & commit."""
    if not event_ids:
        return
    await session.execute(
        update(OutboxEvent)
        .where(OutboxEvent.id.in_(event_ids))
        .values(
            published_at=func.now(),
            locked_by=None,
            locked_at=None,
            last_error=None,
        )
    )
    await session.commit()


async def mark_outbox_failed(
    session: AsyncSession, event_id: uuid.UUID, attempts: int, error_message: str
) -> None:
    backoff_seconds = min(60, 2 ** min(attempts, 6))
    await session.execute(
        update(OutboxEvent)
        .where(OutboxEvent.id == event_id)
        .values(
            attempts=attempts + 1,
            next_attempt_at=text(f"now() + interval '{backoff_seconds} seconds'"),
            last_error=error_message[:1000],
            locked_by=None,
            locked_at=None,
        )
    )
    await session.commit()


async def count_unpublished_outbox(session: AsyncSession) -> int:
    stmt = select(func.count(OutboxEvent.id)).where(OutboxEvent.published_at.is_(None))
    return int((await session.execute(stmt)).scalar_one() or 0)
