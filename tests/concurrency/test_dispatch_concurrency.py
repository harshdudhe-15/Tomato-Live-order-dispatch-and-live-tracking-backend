from __future__ import annotations

import asyncio
import json
import uuid
from datetime import timedelta

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import (
    Assignment,
    AssignmentStatus,
    OutboxEvent,
    Rider,
    RiderOffer,
)
from app.services.dispatch_service import dispatch_order, expire_due_offers
from app.services.location_service import evict_stale_riders
from tests.conftest import make_webhook_signature, random_idem_key


async def _seed_and_make_ready(
    client: AsyncClient, webhook_secret: str, *, riders: int = 2, capacity: int = 1
):
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": 1,
            "customers": 2,
            "near": {"lat": 19.9975, "lng": 73.7898},
            "rider_capacity": capacity,
        },
    )
    assert resp.status_code == 200
    actors = resp.json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    c_hdr = {"Authorization": f"Bearer {cust['token']}"}
    r_hdr = {"Authorization": f"Bearer {rest['token']}"}

    o = await client.post(
        "/api/orders",
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Burger", "quantity": 1, "unit_price": 200.0}],
            "delivery_location": {"lat": 20.002, "lng": 73.794},
            "total": 200.0,
        },
        headers={**c_hdr, "Idempotency-Key": random_idem_key()},
    )
    assert o.status_code == 201
    oid = o.json()["id"]

    # Pay webhook
    raw = json.dumps(
        {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": oid, "amount": 200.0},
        },
        separators=(",", ":"),
    ).encode()
    wh = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": make_webhook_signature(webhook_secret, raw)},
    )
    assert wh.status_code == 200
    assert (await client.post(f"/api/orders/{oid}/status", json={"status": "ACCEPTED"}, headers=r_hdr)).status_code == 200
    assert (await client.post(f"/api/orders/{oid}/status", json={"status": "READY"}, headers=r_hdr)).status_code == 200
    return actors, oid


@pytest.mark.asyncio
async def test_twenty_concurrent_identical_order_requests(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 19.9975, "lng": 73.7898}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    idem = random_idem_key()
    payload = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Dosa", "quantity": 1, "unit_price": 120.0}],
        "delivery_location": {"lat": 20.0, "lng": 73.8},
        "total": 120.0,
    }
    headers = {"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem}
    responses = await asyncio.gather(*[client.post("/api/orders", json=payload, headers=headers) for _ in range(20)])
    ids = {r.json()["id"] for r in responses if r.status_code in (200, 201)}
    assert len(ids) == 1


@pytest.mark.asyncio
async def test_concurrent_dispatch_and_parallel_acceptance(
    client: AsyncClient, pg_engine, db_session: AsyncSession, clean_redis: Redis, webhook_secret: str
):
    actors, oid_str = await _seed_and_make_ready(client, webhook_secret, riders=3, capacity=1)
    oid = uuid.UUID(oid_str)

    # Confirm HTTP READY created an outbox event instead of synchronous offer
    outbox_count = int(
        (
            await db_session.execute(
                select(func.count(OutboxEvent.id)).where(
                    OutboxEvent.event_type == "ORDER_READY",
                    OutboxEvent.aggregate_id == oid,
                )
            )
        ).scalar_one()
    )
    assert outbox_count == 1
    assert (
        await db_session.execute(select(func.count(RiderOffer.id)).where(RiderOffer.order_id == oid))
    ).scalar_one() == 0

    # Run 5 concurrent dispatch workers, each with its own DB session -> strictly 1 pending offer
    factory = async_sessionmaker(pg_engine, class_=AsyncSession, expire_on_commit=False, autoflush=False)

    async def _worker_dispatch() -> dict:
        async with factory() as worker_session:
            return await dispatch_order(worker_session, clean_redis, oid)

    results = await asyncio.gather(
        *[_worker_dispatch() for _ in range(5)],
        return_exceptions=True,
    )
    created = [r for r in results if isinstance(r, dict) and r.get("dispatched") is True]
    assert len(created) == 1
    offer_id = created[0]["offer_id"]
    rider_id = created[0]["rider_id"]
    rider_token = next(r["token"] for r in actors["riders"] if r["id"] == rider_id)

    # 20 concurrent acceptance requests for the same offer -> strictly 1 active assignment & active_load == 1
    accept_resps = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider_id}/offers/{offer_id}/accept",
                headers={"Authorization": f"Bearer {rider_token}"},
            )
            for _ in range(20)
        ]
    )
    assert all(r.status_code == 200 for r in accept_resps)
    active_assignments = int(
        (
            await db_session.execute(
                select(func.count(Assignment.id)).where(
                    Assignment.order_id == oid,
                    Assignment.status == AssignmentStatus.ACTIVE.value,
                )
            )
        ).scalar_one()
    )
    assert active_assignments == 1
    rider_row = (await db_session.execute(select(Rider).where(Rider.id == uuid.UUID(rider_id)))).scalar_one()
    assert rider_row.active_load == 1
    assert rider_row.reserved_load == 0


@pytest.mark.asyncio
async def test_expired_offer_rejected_even_before_cleanup_worker(
    client: AsyncClient, db_session: AsyncSession, clean_redis: Redis, webhook_secret: str
):
    actors, oid_str = await _seed_and_make_ready(client, webhook_secret, riders=2, capacity=1)
    oid = uuid.UUID(oid_str)

    res = await dispatch_order(db_session, clean_redis, oid)
    assert res["dispatched"] is True
    offer_id = uuid.UUID(res["offer_id"])
    rider_id = uuid.UUID(res["rider_id"])

    # Force expires_at into the past WITHOUT running expire_due_offers()
    offer = (await db_session.execute(select(RiderOffer).where(RiderOffer.id == offer_id))).scalar_one()
    offer.expires_at = offer.created_at - timedelta(seconds=10)
    await db_session.commit()

    # Rider list endpoint must NOT return expired offer
    token = next(r["token"] for r in actors["riders"] if r["id"] == str(rider_id))
    offers_resp = await client.get(
        f"/api/riders/{rider_id}/offers", headers={"Authorization": f"Bearer {token}"}
    )
    assert offers_resp.status_code == 200
    assert offers_resp.json()["offers"] == []

    # Acceptance must return HTTP 409 and release reservation once
    acc_resp = await client.post(
        f"/api/riders/{rider_id}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert acc_resp.status_code == 409

    # Running expiry sweep afterward must NOT double-release reserved_load
    await expire_due_offers(db_session)
    rider_row = (await db_session.execute(select(Rider).where(Rider.id == rider_id))).scalar_one()
    assert rider_row.reserved_load == 0
    assert rider_row.active_load == 0

    # Redispatch succeeds to the next eligible rider
    res2 = await dispatch_order(db_session, clean_redis, oid)
    assert res2["dispatched"] is True
    assert res2["rider_id"] != str(rider_id)


@pytest.mark.asyncio
async def test_webhook_replay_forgery_and_amount_mismatch(
    client: AsyncClient, webhook_secret: str
):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 19.9975, "lng": 73.7898}},
        )
    ).json()
    c_hdr = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}
    order = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": actors["restaurants"][0]["id"],
                "delivery_location": {"lat": 20.0, "lng": 73.8},
                "total": 300.0,
            },
            headers={**c_hdr, "Idempotency-Key": random_idem_key()},
        )
    ).json()
    oid = order["id"]

    # Forged signature -> 401
    raw = json.dumps(
        {"id": "evt_forged", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 300.0}},
        separators=(",", ":"),
    ).encode()
    bad = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": make_webhook_signature("bad", raw)},
    )
    assert bad.status_code == 401

    # Amount mismatch -> 400
    raw_amt = json.dumps(
        {"id": "evt_mismatch", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 99.0}},
        separators=(",", ":"),
    ).encode()
    mm = await client.post(
        "/api/payments/webhook",
        content=raw_amt,
        headers={"Content-Type": "application/json", "X-Signature": make_webhook_signature(webhook_secret, raw_amt)},
    )
    assert mm.status_code == 400

    # Valid payment
    evt_id = f"evt_ok_{uuid.uuid4().hex}"
    raw_ok = json.dumps(
        {"id": evt_id, "type": "payment.succeeded", "data": {"order_id": oid, "amount": 300.0}},
        separators=(",", ":"),
    ).encode()
    sig_ok = make_webhook_signature(webhook_secret, raw_ok)
    ok1 = await client.post(
        "/api/payments/webhook",
        content=raw_ok,
        headers={"Content-Type": "application/json", "X-Signature": sig_ok},
    )
    assert ok1.status_code == 200 and ok1.json()["duplicate"] is False

    # Replay same event -> 200 duplicate=True
    ok2 = await client.post(
        "/api/payments/webhook",
        content=raw_ok,
        headers={"Content-Type": "application/json", "X-Signature": sig_ok},
    )
    assert ok2.status_code == 200 and ok2.json()["duplicate"] is True

    # Same event ID with altered payload -> 409
    raw_alt = json.dumps(
        {"id": evt_id, "type": "payment.failed", "data": {"order_id": oid, "amount": 300.0}},
        separators=(",", ":"),
    ).encode()
    alt = await client.post(
        "/api/payments/webhook",
        content=raw_alt,
        headers={"Content-Type": "application/json", "X-Signature": make_webhook_signature(webhook_secret, raw_alt)},
    )
    assert alt.status_code == 409


@pytest.mark.asyncio
async def test_offline_rider_eviction_is_race_safe(clean_redis: Redis, client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 0, "customers": 0, "near": {"lat": 19.9975, "lng": 73.7898}},
        )
    ).json()
    rid = actors["riders"][0]["id"]
    # Rider just pinged -> must NOT be evicted
    assert await evict_stale_riders(clean_redis) == []
    # Force last_seen stale and delete presence -> evicted
    await clean_redis.zadd("riders:last_seen", {rid: 1.0})
    await clean_redis.delete(f"rider:presence:{rid}")
    evicted = await evict_stale_riders(clean_redis)
    assert rid in evicted
