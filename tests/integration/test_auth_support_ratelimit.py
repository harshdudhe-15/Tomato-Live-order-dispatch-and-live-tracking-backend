from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest
from httpx import AsyncClient

from tests.conftest import random_idem_key


@pytest.mark.asyncio
async def test_auth_idor_and_support_fallback(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 2, "near": {"lat": 19.9975, "lng": 73.7898}},
        )
    ).json()
    c1, c2 = actors["customers"][0], actors["customers"][1]
    rest = actors["restaurants"][0]

    order = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": rest["id"],
                "delivery_location": {"lat": 20.0, "lng": 73.8},
                "total": 150.0,
            },
            headers={"Authorization": f"Bearer {c1['token']}", "Idempotency-Key": random_idem_key()},
        )
    ).json()
    oid = order["id"]

    # Cross-customer read/track/support rejected (IDOR prevention)
    assert (
        await client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {c2['token']}"})
    ).status_code == 403
    assert (
        await client.get(f"/api/orders/{oid}/track", headers={"Authorization": f"Bearer {c2['token']}"})
    ).status_code == 403
    assert (
        await client.post(
            "/api/support/ask",
            json={"order_id": oid, "question": "Where is it?"},
            headers={"Authorization": f"Bearer {c2['token']}"},
        )
    ).status_code == 403

    # Authorized customer receives grounded deterministic fallback when no API key is set
    sup = await client.post(
        "/api/support/ask",
        json={"order_id": oid, "message": "Where is my order?"},
        headers={"Authorization": f"Bearer {c1['token']}"},
    )
    assert sup.status_code == 200
    body = sup.json()
    assert body["grounded"] is True
    assert body["response_mode"] == "deterministic_fallback"
    assert body["status"] == "PLACED"
    assert "order_status" in body["sources"]


@pytest.mark.asyncio
async def test_support_llm_tool_calling_mocked(client: AsyncClient):
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 1, "customers": 1, "near": {"lat": 19.9975, "lng": 73.7898}},
        )
    ).json()
    c1 = actors["customers"][0]
    rest = actors["restaurants"][0]
    order = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": rest["id"],
                "delivery_location": {"lat": 20.0, "lng": 73.8},
                "total": 200.0,
            },
            headers={"Authorization": f"Bearer {c1['token']}", "Idempotency-Key": random_idem_key()},
        )
    ).json()

    with patch("app.ai.agent.get_settings") as mock_settings, patch(
        "app.ai.agent._run_gemini_tool_calling", new_callable=AsyncMock
    ) as mock_llm:
        s = mock_settings.return_value
        s.ai_provider = "gemini"
        s.gemini_api_key = "fake-key-for-test"
        s.ai_timeout_seconds = 5.0
        mock_llm.return_value = "Your order is placed and waiting for payment confirmation."

        resp = await client.post(
            "/api/support/ask",
            json={"order_id": order["id"], "question": "Where is my order?"},
            headers={"Authorization": f"Bearer {c1['token']}"},
        )
        assert resp.status_code == 200
        assert resp.json()["response_mode"] == "llm_tool_calling"
        assert resp.json()["grounded"] is True


@pytest.mark.asyncio
async def test_rate_limiting_enforced(client: AsyncClient, clean_redis):
    from app.core.errors import RateLimitError
    from app.core.rate_limit import check_rate_limit

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 0, "customers": 1, "near": {"lat": 19.9975, "lng": 73.7898}},
        )
    ).json()
    cust_id = actors["customers"][0]["id"]
    c_hdr = {"Authorization": f"Bearer {actors['customers'][0]['token']}"}

    # Verify sliding-window rate limiter enforces exact limit and sets Retry-After
    for _ in range(3):
        await check_rate_limit(clean_redis, "test_cat", cust_id, limit=3, window_seconds=60)
    with pytest.raises(RateLimitError) as exc_info:
        await check_rate_limit(clean_redis, "test_cat", cust_id, limit=3, window_seconds=60)
    assert exc_info.value.status_code == 429
    assert int(exc_info.value.headers["Retry-After"]) >= 1

    bad_sup = await client.post(
        "/api/support/ask",
        json={"order_id": "not-a-uuid", "question": "hi"},
        headers=c_hdr,
    )
    assert bad_sup.status_code == 422
    assert "error" in bad_sup.json()
    assert bad_sup.json()["error"]["code"] == "INVALID_ORDER_ID"
