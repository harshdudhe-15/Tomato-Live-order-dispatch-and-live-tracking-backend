#!/usr/bin/env python3
"""End-to-end 20-step evaluator smoke test against a running Tomato Live server."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import time
import uuid

import httpx


def sign(secret: str, ts: int, raw: bytes) -> str:
    return f"t={ts},v1=" + hmac.new(secret.encode(), f"{ts}.".encode() + raw, hashlib.sha256).hexdigest()


def run_smoke_test(base_url: str, webhook_secret: str) -> None:
    base = base_url.rstrip("/")
    with httpx.Client(base_url=base, timeout=20.0) as client:
        # Health
        h = client.get("/health/ready")
        assert h.status_code == 200, f"Readiness failed: {h.text}"
        print("[OK] Health ready")

        # 1. Create evaluator actors
        actors = client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 19.9975, "lng": 73.7898}, "rider_capacity": 2},
        )
        assert actors.status_code == 200, actors.text
        data = actors.json()
        rider = data["riders"][0]
        rest = data["restaurants"][0]
        cust = data["customers"][0]
        print("[OK] 1. Created eval actors")

        c_hdr = {"Authorization": f"Bearer {cust['token']}"}
        r_hdr = {"Authorization": f"Bearer {rest['token']}"}
        rd_hdr = {"Authorization": f"Bearer {rider['token']}"}

        # 2. Create order with Idempotency-Key
        idem = f"smoke-{uuid.uuid4()}"
        order_payload = {
            "restaurant_id": rest["id"],
            "items": [{"name": "Paneer Pizza", "quantity": 2, "unit_price": 225.0}],
            "delivery_location": {"lat": 20.001, "lng": 73.793},
            "total": 450.0,
        }
        o1 = client.post("/api/orders", json=order_payload, headers={**c_hdr, "Idempotency-Key": idem})
        assert o1.status_code == 201, o1.text
        order = o1.json()
        oid = order["id"]
        assert order["status"] == "PLACED" and order["total"] == 450.0
        print("[OK] 2. Order created")

        # 3. Repeat idempotent creation
        o2 = client.post("/api/orders", json=order_payload, headers={**c_hdr, "Idempotency-Key": idem})
        assert o2.status_code in (200, 201) and o2.json()["id"] == oid
        print("[OK] 3. Idempotent replay returned same order ID")

        # 4. Attempt unpaid acceptance -> rejected
        unpaid = client.post(f"/api/orders/{oid}/status", json={"status": "ACCEPTED"}, headers=r_hdr)
        assert unpaid.status_code == 409, unpaid.text
        print("[OK] 4. Unpaid acceptance rejected (409)")

        # 5. Forged payment webhook -> rejected
        evt_id = f"evt_smoke_{uuid.uuid4().hex}"
        raw = json.dumps({"id": evt_id, "type": "payment.succeeded", "data": {"order_id": oid, "amount": 450.0}}, separators=(",", ":")).encode()
        forged = client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sign("wrong", int(time.time()), raw)})
        assert forged.status_code == 401, forged.text
        print("[OK] 5. Forged payment webhook rejected (401)")

        # 6. Valid signed webhook
        good_sig = sign(webhook_secret, int(time.time()), raw)
        paid = client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": good_sig})
        assert paid.status_code == 200 and paid.json()["payment_status"] == "PAID", paid.text
        print("[OK] 6. Valid payment webhook succeeded")

        # 7. Replay valid webhook
        replay = client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": good_sig})
        assert replay.status_code == 200 and replay.json()["duplicate"] is True, replay.text
        print("[OK] 7. Replayed payment webhook deduplicated")

        # 8. Restaurant accepts order
        acc = client.post(f"/api/orders/{oid}/status", json={"status": "ACCEPTED"}, headers=r_hdr)
        assert acc.status_code == 200 and acc.json()["status"] == "ACCEPTED", acc.text
        print("[OK] 8. Order ACCEPTED")

        # 9. Restaurant marks READY
        ready = client.post(f"/api/orders/{oid}/status", json={"status": "READY"}, headers=r_hdr)
        assert ready.status_code == 200 and ready.json()["status"] == "READY", ready.text
        print("[OK] 9. Order READY (queued for async dispatch)")

        # 10-11. Poll rider offers for async creation
        offer = None
        assigned_rider = None
        for _ in range(30):
            for cand in data["riders"]:
                resp = client.get(f"/api/riders/{cand['id']}/offers", headers={"Authorization": f"Bearer {cand['token']}"})
                if resp.status_code == 200:
                    for off in resp.json().get("offers", []):
                        if off["order_id"] == oid:
                            offer = off
                            assigned_rider = cand
                            break
                if offer:
                    break
            if offer:
                break
            time.sleep(0.5)
        assert offer is not None and assigned_rider is not None, "Timed out waiting for async dispatch offer"
        print(f"[OK] 10-11. Async offer received by rider {assigned_rider['id']}")

        rd_hdr = {"Authorization": f"Bearer {assigned_rider['token']}"}

        # 12. Accept offer
        oa = client.post(f"/api/riders/{assigned_rider['id']}/offers/{offer['offer_id']}/accept", headers=rd_hdr)
        assert oa.status_code == 200 and oa.json()["order_status"] == "READY", oa.text
        print("[OK] 12. Offer accepted")

        # 13-15. Update rider location and verify SSE snapshot
        loc = client.post(f"/api/riders/{assigned_rider['id']}/location", json={"lat": 19.9985, "lng": 73.7905, "speed": 25}, headers=rd_hdr)
        assert loc.status_code == 200, loc.text
        with client.stream("GET", f"/api/orders/{oid}/track", headers=c_hdr) as s:
            assert s.status_code == 200
            first_lines = []
            for line in s.iter_lines():
                first_lines.append(line)
                if line.startswith("data:"):
                    break
            assert any("snapshot" in ln for ln in first_lines)
        print("[OK] 13-15. Location updated and SSE snapshot received")

        # 16. Mark PICKED_UP
        pu = client.post(f"/api/orders/{oid}/status", json={"status": "PICKED_UP"}, headers=rd_hdr)
        assert pu.status_code == 200 and pu.json()["status"] == "PICKED_UP", pu.text
        print("[OK] 16. Order PICKED_UP")

        # 17. Ask AI support
        sup = client.post("/api/support/ask", json={"order_id": oid, "question": "Where is my order?"}, headers=c_hdr)
        assert sup.status_code == 200 and sup.json()["grounded"] is True and sup.json()["status"] == "PICKED_UP", sup.text
        print(f"[OK] 17. AI support answered (mode={sup.json()['response_mode']})")

        # 18. Mark DELIVERED
        dl = client.post(f"/api/orders/{oid}/status", json={"status": "DELIVERED"}, headers=rd_hdr)
        assert dl.status_code == 200 and dl.json()["status"] == "DELIVERED", dl.text
        print("[OK] 18. Order DELIVERED")

        # 19-20. Final order JSON check
        final = client.get(f"/api/orders/{oid}", headers=c_hdr)
        assert final.status_code == 200
        fj = final.json()
        assert fj["id"] == oid and fj["status"] == "DELIVERED" and fj["total"] == 450.0
        print("[OK] 19-20. Final order contract verified")
        print("SMOKE TEST PASSED!")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    args = parser.parse_args()
    run_smoke_test(args.base_url, args.webhook_secret)


if __name__ == "__main__":
    main()
