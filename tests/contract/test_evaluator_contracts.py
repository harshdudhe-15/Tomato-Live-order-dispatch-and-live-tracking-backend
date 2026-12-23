from __future__ import annotations

import json
import uuid

import pytest
from httpx import AsyncClient

from tests.conftest import make_webhook_signature, random_idem_key


@pytest.mark.asyncio
async def test_evaluator_required_contracts(client: AsyncClient, webhook_secret: str):
    # 1. OpenAPI docs reachable
    docs = await client.get("/docs")
    assert docs.status_code == 200

    # 2. POST /api/eval/actors contract
    actors_resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 2,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 19.9975, "lng": 73.7898},
            "rider_capacity": 2,
        },
    )
    assert actors_resp.status_code == 200
    actors = actors_resp.json()
    assert len(actors["riders"]) == 2
    assert len(actors["restaurants"]) == 1
    assert len(actors["customers"]) == 1
    assert set(["id", "token", "capacity"]).issubset(actors["riders"][0].keys())
    assert actors["riders"][0]["capacity"] == 2
    assert set(["id", "token"]).issubset(actors["restaurants"][0].keys())
    assert set(["id", "token"]).issubset(actors["customers"][0].keys())

    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    c_hdr = {"Authorization": f"Bearer {cust['token']}"}
    r_hdr = {"Authorization": f"Bearer {rest['token']}"}
    rd_hdr = {"Authorization": f"Bearer {rider['token']}"}

    # 3. POST /api/orders contract
    order_resp = await client.post(
        "/api/orders",
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Pizza", "quantity": 2, "unit_price": 225.0}],
            "delivery_location": {"lat": 20.001, "lng": 73.792},
            "total": 450.0,
        },
        headers={**c_hdr, "Idempotency-Key": random_idem_key()},
    )
    assert order_resp.status_code == 201
    order = order_resp.json()
    assert order["id"]
    assert order["status"] == "PLACED"
    assert order["total"] == 450.0
    oid = order["id"]

    # 4. GET /api/orders/{id} contract
    get_resp = await client.get(f"/api/orders/{oid}", headers=c_hdr)
    assert get_resp.status_code == 200
    assert get_resp.json()["id"] == oid
    assert get_resp.json()["status"] == "PLACED"
    assert get_resp.json()["total"] == 450.0

    # 5. POST /api/payments/webhook contract
    evt_id = f"evt_contract_{uuid.uuid4().hex}"
    raw = json.dumps(
        {"id": evt_id, "type": "payment.succeeded", "data": {"order_id": oid, "amount": 450.0}},
        separators=(",", ":"),
    ).encode()
    sig = make_webhook_signature(webhook_secret, raw)
    wh = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sig},
    )
    assert wh.status_code == 200

    # 6. POST /api/orders/{id}/status contract
    acc = await client.post(f"/api/orders/{oid}/status", json={"status": "ACCEPTED"}, headers=r_hdr)
    assert acc.status_code == 200 and acc.json()["status"] == "ACCEPTED"

    ready = await client.post(f"/api/orders/{oid}/status", json={"status": "READY"}, headers=r_hdr)
    assert ready.status_code == 200 and ready.json()["status"] == "READY"

    # 7. POST /api/riders/{id}/location contract
    loc = await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 19.9975, "lng": 73.7898, "speed": 25, "heading": 90},
        headers=rd_hdr,
    )
    assert loc.status_code == 200

    # 8. GET /api/riders/{id}/offers contract
    offers = await client.get(f"/api/riders/{rider['id']}/offers", headers=rd_hdr)
    assert offers.status_code == 200
    assert "offers" in offers.json()
    assert isinstance(offers.json()["offers"], list)

    # 9. POST /api/support/ask contract
    sup = await client.post(
        "/api/support/ask",
        json={"order_id": oid, "question": "Where is my order?"},
        headers=c_hdr,
    )
    assert sup.status_code == 200
    sbody = sup.json()
    assert sbody["order_id"] == oid
    assert sbody["status"] == "READY"
    assert sbody["grounded"] is True
    assert "answer" in sbody and "delay_reason" in sbody and "sources" in sbody
