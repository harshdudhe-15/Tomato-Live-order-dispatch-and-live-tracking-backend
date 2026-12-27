from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncGenerator

from fastapi import APIRouter, Depends, Header, Request
from fastapi.responses import StreamingResponse
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import AuthenticatedActor, get_tracking_actor
from app.core.config import get_settings
from app.core.errors import AuthorizationError
from app.core.logging import get_logger
from app.core.metrics import ACTIVE_TRACKING_CONNECTIONS
from app.db.redis import get_redis
from app.db.session import get_db
from app.models import OrderStatus
from app.services.order_service import get_order_with_items, verify_order_read_access
from app.services.tracking_service import (
    build_tracking_snapshot,
    format_sse_event,
    tracking_channel,
    tracking_stream,
)

logger = get_logger(__name__)
router = APIRouter(prefix="/api/orders", tags=["Tracking"])


@router.get(
    "/{id}/track",
    summary="Real-time Server-Sent Events stream for order tracking and ETA",
    response_class=StreamingResponse,
)
async def track_order(
    id: uuid.UUID,
    request: Request,
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    actor: AuthenticatedActor = Depends(get_tracking_actor),
    session: AsyncSession = Depends(get_db),
    redis: Redis = Depends(get_redis),
) -> StreamingResponse:
    """Streams immediate authoritative snapshot followed by live location/status/ETA updates.

    Supports both Authorization: Bearer <jwt> and short-lived order-scoped ?token=<tracking-jwt>.
    """
    if actor.token_type == "tracking" and actor.scoped_order_id != str(id):
        raise AuthorizationError("Tracking token is not valid for this order.", code="TOKEN_SCOPE_MISMATCH")

    order = await get_order_with_items(session, id)
    verify_order_read_access(order, actor.role, actor.actor_id)
    # Build snapshot & immediately release DB connection so long-lived SSE streams
    # never pin PostgreSQL pool connections!
    initial_snapshot = await build_tracking_snapshot(session, redis, order)
    order_id = order.id
    order_status = order.status
    await session.close()

    settings = get_settings()
    channel = tracking_channel(order_id)
    stream_key = tracking_stream(order_id)

    async def event_generator() -> AsyncGenerator[str, None]:
        ACTIVE_TRACKING_CONNECTIONS.inc()
        pubsub = redis.pubsub(ignore_subscribe_messages=True)
        try:
            # Subscribe BEFORE sending snapshot; replay any gap from bounded Redis Stream.
            await pubsub.subscribe(channel)

            yield format_sse_event("snapshot", initial_snapshot, event_id=f"snap-{initial_snapshot['version']}")

            if order_status in (OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value):
                terminal_evt = "delivered" if order_status == OrderStatus.DELIVERED.value else "cancelled"
                yield format_sse_event(terminal_evt, initial_snapshot)
                return

            # Replay missed events from bounded Redis Stream when client sends Last-Event-ID.
            if last_event_id and "-" in last_event_id:
                try:
                    entries = await redis.xrange(stream_key, min=f"({last_event_id}", max="+", count=50)
                    for entry_id, fields in entries:
                        raw = fields.get("payload")
                        if not raw:
                            continue
                        env = json.loads(raw)
                        yield format_sse_event(
                            env.get("event_type", "tracking"),
                            env.get("data", {}),
                            event_id=str(entry_id),
                        )
                except Exception as exc:
                    logger.debug("SSE stream replay skipped", extra={"order_id": str(order_id), "error": str(exc)})

            heartbeat_interval = max(1.0, float(settings.sse_heartbeat_seconds))
            last_heartbeat = asyncio.get_running_loop().time()

            while True:
                if await request.is_disconnected():
                    break

                message = await pubsub.get_message(timeout=1.0)
                if message and message.get("type") == "message":
                    raw = message.get("data")
                    try:
                        envelope = json.loads(raw) if isinstance(raw, str) else {}
                        evt_type = str(envelope.get("event_type", "tracking"))
                        evt_data = envelope.get("data", {})
                        evt_id = envelope.get("event_id")
                        yield format_sse_event(evt_type, evt_data, event_id=evt_id)
                        if evt_type in ("delivered", "cancelled") or evt_data.get("status") in (
                            OrderStatus.DELIVERED.value,
                            OrderStatus.CANCELLED.value,
                        ):
                            break
                    except Exception as exc:
                        logger.warning("Malformed SSE pubsub message", extra={"error": str(exc)})

                now_mono = asyncio.get_running_loop().time()
                if now_mono - last_heartbeat >= heartbeat_interval:
                    yield ": heartbeat\n\n"
                    last_heartbeat = now_mono
        except asyncio.CancelledError:
            pass
        finally:
            ACTIVE_TRACKING_CONNECTIONS.dec()
            try:
                await pubsub.unsubscribe(channel)
                await pubsub.aclose()
            except Exception:
                pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
