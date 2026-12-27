#!/usr/bin/env python3
"""Full HTTP-only load and concurrency simulator for Tomato Live (G2).

Creates actors strictly through POST /api/eval/actors and interacts exclusively
via the public HTTP API. Never modifies the database directly.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import math
import random
import statistics
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx


def sign_webhook(secret: str, ts: int, raw_body: bytes) -> str:
    digest = hmac.new(secret.encode("utf-8"), f"{ts}.".encode() + raw_body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(math.ceil((pct / 100.0) * len(s))) - 1))
    return round(s[idx], 4)


@dataclass
class SimMetrics:
    orders_created: int = 0
    orders_paid: int = 0
    orders_accepted: int = 0
    orders_ready: int = 0
    orders_assigned: int = 0
    orders_picked_up: int = 0
    orders_delivered: int = 0
    orders_cancelled: int = 0
    expired_offers_observed: int = 0
    double_assignment_violations: int = 0
    capacity_violations: int = 0
    unexpected_http_errors: int = 0
    http_502_count: int = 0
    http_5xx_count: int = 0
    http_429_count: int = 0
    timeout_count: int = 0
    duplicate_order_replays_ok: int = 0
    duplicate_webhook_replays_ok: int = 0
    forged_webhooks_rejected: int = 0
    sse_events_received: int = 0
    dispatch_latencies_s: list[float] = field(default_factory=list)
    dispatch_ready_to_offer_s: list[float] = field(default_factory=list)
    dispatch_offer_to_accept_s: list[float] = field(default_factory=list)
    api_latencies_ms: list[float] = field(default_factory=list)
    location_latencies_ms: list[float] = field(default_factory=list)
    errors_sample: list[str] = field(default_factory=list)

    def record_error(self, msg: str, status_code: int | None = None, is_timeout: bool = False) -> None:
        self.unexpected_http_errors += 1
        if status_code == 502:
            self.http_502_count += 1
        if status_code is not None and 500 <= status_code < 600:
            self.http_5xx_count += 1
        if status_code == 429:
            self.http_429_count += 1
        if is_timeout:
            self.timeout_count += 1
        if len(self.errors_sample) < 20:
            self.errors_sample.append(msg)

    def to_summary(self) -> dict[str, Any]:
        outstanding = max(0, self.orders_created - self.orders_delivered - self.orders_cancelled)
        return {
            "total_orders_created": self.orders_created,
            "paid_orders": self.orders_paid,
            "accepted_orders": self.orders_accepted,
            "ready_orders": self.orders_ready,
            "assigned_orders": self.orders_assigned,
            "picked_up_orders": self.orders_picked_up,
            "delivered_orders": self.orders_delivered,
            "cancelled_orders": self.orders_cancelled,
            "outstanding_orders": outstanding,
            "expired_offers_observed": self.expired_offers_observed,
            "double_assignment_violations": self.double_assignment_violations,
            "capacity_violations": self.capacity_violations,
            "unexpected_http_errors": self.unexpected_http_errors,
            "http_502_count": self.http_502_count,
            "http_5xx_count": self.http_5xx_count,
            "http_429_count": self.http_429_count,
            "timeout_count": self.timeout_count,
            "duplicate_order_replays_ok": self.duplicate_order_replays_ok,
            "duplicate_webhook_replays_ok": self.duplicate_webhook_replays_ok,
            "forged_webhooks_rejected": self.forged_webhooks_rejected,
            "sse_events_received": self.sse_events_received,
            "dispatch_latency_s": {
                "avg": round(statistics.mean(self.dispatch_latencies_s), 4) if self.dispatch_latencies_s else None,
                "p50": percentile(self.dispatch_latencies_s, 50),
                "p95": percentile(self.dispatch_latencies_s, 95),
                "p99": percentile(self.dispatch_latencies_s, 99),
            },
            "dispatch_ready_to_offer_s": {
                "avg": round(statistics.mean(self.dispatch_ready_to_offer_s), 4) if self.dispatch_ready_to_offer_s else None,
                "p50": percentile(self.dispatch_ready_to_offer_s, 50),
                "p95": percentile(self.dispatch_ready_to_offer_s, 95),
                "p99": percentile(self.dispatch_ready_to_offer_s, 99),
            },
            "dispatch_offer_to_accept_s": {
                "avg": round(statistics.mean(self.dispatch_offer_to_accept_s), 4) if self.dispatch_offer_to_accept_s else None,
                "p50": percentile(self.dispatch_offer_to_accept_s, 50),
                "p95": percentile(self.dispatch_offer_to_accept_s, 95),
                "p99": percentile(self.dispatch_offer_to_accept_s, 99),
            },
            "api_latency_ms": {
                "avg": round(statistics.mean(self.api_latencies_ms), 2) if self.api_latencies_ms else None,
                "p50": percentile(self.api_latencies_ms, 50),
                "p95": percentile(self.api_latencies_ms, 95),
                "p99": percentile(self.api_latencies_ms, 99),
            },
            "location_ingest_latency_ms": {
                "avg": round(statistics.mean(self.location_latencies_ms), 2) if self.location_latencies_ms else None,
                "p50": percentile(self.location_latencies_ms, 50),
                "p95": percentile(self.location_latencies_ms, 95),
                "p99": percentile(self.location_latencies_ms, 99),
            },
            "errors_sample": self.errors_sample,
        }


async def run_simulation(args: argparse.Namespace) -> dict[str, Any]:
    metrics = SimMetrics()
    base = args.base_url.rstrip("/")
    near_lat, near_lng = 19.9975, 73.7898

    order_ready_ts: dict[str, float] = {}
    order_offer_seen_ts: dict[str, float] = {}
    order_assigned_rider: dict[str, str] = {}
    rider_active_count: dict[str, int] = {}
    rider_positions: dict[str, tuple[float, float]] = {}
    order_meta: dict[str, dict[str, Any]] = {}
    lock = asyncio.Lock()
    stop_event = asyncio.Event()

    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=base, timeout=20.0, limits=limits) as client:
        # 1. Seed actors via evaluator endpoint
        actor_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": args.riders,
                "restaurants": args.restaurants,
                "customers": args.customers,
                "near": {"lat": near_lat, "lng": near_lng},
                "rider_capacity": args.rider_capacity,
            },
        )
        actor_resp.raise_for_status()
        actors = actor_resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        for r in riders:
            rider_active_count[r["id"]] = 0
            rider_positions[r["id"]] = (
                near_lat + random.uniform(-0.008, 0.008),
                near_lng + random.uniform(-0.008, 0.008),
            )

        rest_tokens = {r["id"]: r["token"] for r in restaurants}
        cust_tokens = {c["id"]: c["token"] for c in customers}

        async def _send_payment(order_id: str, amount: float, forged: bool = False, evt_id: str | None = None) -> httpx.Response:
            eid = evt_id or f"evt_sim_{uuid.uuid4().hex}"
            body = json.dumps({"id": eid, "type": "payment.succeeded", "data": {"order_id": order_id, "amount": amount}}, separators=(",", ":")).encode()
            ts = int(time.time())
            sig = sign_webhook("forged" if forged else args.webhook_secret, ts, body)
            t0 = time.perf_counter()
            resp = await client.post("/api/payments/webhook", content=body, headers={"Content-Type": "application/json", "X-Signature": sig})
            metrics.api_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            return resp

        async def rider_loop(rider: dict[str, Any], idx: int) -> None:
            rid = rider["id"]
            token = rider["token"]
            cap = rider["capacity"]
            headers = {"Authorization": f"Bearer {token}"}
            ignore_some = args.ignore_offers and (idx % 5 == 0)
            go_offline = args.offline_riders and (idx % 10 == 0)
            offline_after = time.time() + 15.0
            assigned_orders: list[str] = []

            while not stop_event.is_set():
                if go_offline and time.time() > offline_after:
                    await asyncio.sleep(2.0)
                    continue

                # Move toward active order destination or wander slightly
                lat, lng = rider_positions[rid]
                if assigned_orders:
                    target = order_meta.get(assigned_orders[0], {})
                    t_lat, t_lng = target.get("target_lat", lat), target.get("target_lng", lng)
                    lat += (t_lat - lat) * 0.5
                    lng += (t_lng - lng) * 0.5
                else:
                    lat += random.uniform(-0.0004, 0.0004)
                    lng += random.uniform(-0.0004, 0.0004)
                rider_positions[rid] = (lat, lng)

                try:
                    t0 = time.perf_counter()
                    loc_resp = await client.post(
                        f"/api/riders/{rid}/location",
                        json={"lat": round(lat, 6), "lng": round(lng, 6), "speed": 28.0, "heading": 90.0},
                        headers=headers,
                    )
                    metrics.location_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                    if loc_resp.status_code != 200:
                        metrics.record_error(
                            f"location {loc_resp.status_code}: {loc_resp.text[:120]}",
                            status_code=loc_resp.status_code,
                        )
                except Exception as exc:
                    metrics.record_error(
                        f"location exc: {type(exc).__name__}",
                        is_timeout=isinstance(exc, httpx.TimeoutException),
                    )

                # Poll offers
                try:
                    offers_resp = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                    if offers_resp.status_code == 200:
                        offer_seen_ts = time.time()
                        offers = offers_resp.json().get("offers", [])
                        for off in offers:
                            if ignore_some:
                                metrics.expired_offers_observed += 1
                                continue
                            oid = off["order_id"]
                            offer_id = off["offer_id"]
                            if oid not in order_offer_seen_ts and oid in order_ready_ts:
                                order_offer_seen_ts[oid] = offer_seen_ts
                                metrics.dispatch_ready_to_offer_s.append(max(0.0, offer_seen_ts - order_ready_ts[oid]))
                            t_accept_start = time.time()
                            # Simultaneous acceptance race test if requested
                            if args.race_accept:
                                tasks = [
                                    client.post(f"/api/riders/{rid}/offers/{offer_id}/accept", headers=headers)
                                    for _ in range(3)
                                ]
                                resps = await asyncio.gather(*tasks)
                                acc = next((r for r in resps if r.status_code == 200), resps[0])
                            else:
                                acc = await client.post(f"/api/riders/{rid}/offers/{offer_id}/accept", headers=headers)

                            if acc.status_code == 200:
                                accepted_ts = time.time()
                                body = acc.json()
                                async with lock:
                                    if oid in order_assigned_rider and order_assigned_rider[oid] != rid:
                                        metrics.double_assignment_violations += 1
                                    order_assigned_rider[oid] = rid
                                    if body.get("active_load", 0) > cap or (body.get("active_load", 0) + body.get("reserved_load", 0)) > cap:
                                        metrics.capacity_violations += 1
                                    metrics.dispatch_offer_to_accept_s.append(max(0.0, accepted_ts - t_accept_start))
                                    if oid in order_ready_ts:
                                        metrics.dispatch_latencies_s.append(max(0.0, accepted_ts - order_ready_ts.pop(oid)))
                                    metrics.orders_assigned += 1
                                assigned_orders.append(oid)
                            elif acc.status_code == 409:
                                metrics.expired_offers_observed += 1
                            else:
                                metrics.record_error(
                                    f"accept_offer {acc.status_code}: {acc.text[:120]}",
                                    status_code=acc.status_code,
                                )
                    elif offers_resp.status_code != 200:
                        metrics.record_error(
                            f"offers {offers_resp.status_code}: {offers_resp.text[:120]}",
                            status_code=offers_resp.status_code,
                        )
                except Exception as exc:
                    metrics.record_error(
                        f"offer loop exc: {type(exc).__name__}",
                        is_timeout=isinstance(exc, httpx.TimeoutException),
                    )

                # Progress assigned orders -> PICKED_UP -> DELIVERED
                for oid in list(assigned_orders):
                    meta = order_meta.get(oid)
                    if not meta:
                        assigned_orders.remove(oid)
                        continue
                    try:
                        if not meta.get("picked_up"):
                            pu = await client.post(f"/api/orders/{oid}/status", json={"status": "PICKED_UP"}, headers=headers)
                            if pu.status_code == 200:
                                meta["picked_up"] = True
                                meta["target_lat"] = meta["delivery_lat"]
                                meta["target_lng"] = meta["delivery_lng"]
                                metrics.orders_picked_up += 1
                        else:
                            dl = await client.post(f"/api/orders/{oid}/status", json={"status": "DELIVERED"}, headers=headers)
                            if dl.status_code == 200:
                                meta["delivered"] = True
                                metrics.orders_delivered += 1
                                assigned_orders.remove(oid)
                    except Exception as exc:
                        metrics.record_error(f"rider progress exc: {exc}")

                await asyncio.sleep(args.ping_interval)

        async def subscribe_sse_sample(order_id: str, cust_token: str) -> None:
            try:
                async with client.stream(
                    "GET",
                    f"/api/orders/{order_id}/track",
                    headers={"Authorization": f"Bearer {cust_token}"},
                    timeout=30.0,
                ) as resp:
                    if resp.status_code == 200:
                        async for line in resp.aiter_lines():
                            if line.startswith("event:"):
                                metrics.sse_events_received += 1
                            if metrics.sse_events_received > 0 and stop_event.is_set():
                                break
                            if "DELIVERED" in line or "CANCELLED" in line:
                                break
            except Exception:
                pass

        async def create_and_drive_order(i: int, delay_s: float) -> None:
            await asyncio.sleep(delay_s)
            cust = customers[i % len(customers)]
            rest = restaurants[i % len(restaurants)]
            d_lat = near_lat + random.uniform(-0.012, 0.012)
            d_lng = near_lng + random.uniform(-0.012, 0.012)
            idem_key = f"sim-{uuid.uuid4()}"
            payload = {
                "restaurant_id": rest["id"],
                "items": [{"name": "Biryani", "quantity": 1, "unit_price": 250.0}],
                "delivery_location": {"lat": round(d_lat, 6), "lng": round(d_lng, 6)},
                "delivery_address": f"Sim Street {i}",
                "total": 250.0,
            }
            c_headers = {"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem_key}
            try:
                t0 = time.perf_counter()
                r = await client.post("/api/orders", json=payload, headers=c_headers)
                metrics.api_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            except Exception as exc:
                metrics.record_error(
                    f"create order exc: {type(exc).__name__}",
                    is_timeout=isinstance(exc, httpx.TimeoutException),
                )
                return
            if r.status_code not in (200, 201):
                metrics.record_error(
                    f"create order {r.status_code}: {r.text[:120]}",
                    status_code=r.status_code,
                )
                return
            order = r.json()
            oid = order["id"]
            metrics.orders_created += 1

            try:
                # Optional duplicate order creation test
                if args.duplicate_orders and i % 20 == 0:
                    dup = await client.post("/api/orders", json=payload, headers=c_headers)
                    if dup.status_code in (200, 201) and dup.json().get("id") == oid:
                        metrics.duplicate_order_replays_ok += 1

                # Optional forged webhook test
                if args.forged_webhooks and i % 25 == 0:
                    forged = await _send_payment(oid, 250.0, forged=True)
                    if forged.status_code == 401:
                        metrics.forged_webhooks_rejected += 1

                # Pay order
                evt_id = f"evt_sim_{uuid.uuid4().hex}"
                pay = await _send_payment(oid, 250.0, evt_id=evt_id)
                if pay.status_code == 200:
                    metrics.orders_paid += 1
                else:
                    metrics.record_error(
                        f"payment {pay.status_code}: {pay.text[:120]}",
                        status_code=pay.status_code,
                    )
                    return

                if args.duplicate_webhooks and i % 20 == 0:
                    dup_pay = await _send_payment(oid, 250.0, evt_id=evt_id)
                    if dup_pay.status_code == 200 and dup_pay.json().get("duplicate") is True:
                        metrics.duplicate_webhook_replays_ok += 1

                order_meta[oid] = {
                    "delivery_lat": d_lat,
                    "delivery_lng": d_lng,
                    "target_lat": near_lat,
                    "target_lng": near_lng,
                    "picked_up": False,
                    "delivered": False,
                }

                r_headers = {"Authorization": f"Bearer {rest_tokens[rest['id']]}"}
                acc = await client.post(f"/api/orders/{oid}/status", json={"status": "ACCEPTED"}, headers=r_headers)
                if acc.status_code == 200:
                    metrics.orders_accepted += 1
                else:
                    metrics.record_error(
                        f"accept {acc.status_code}: {acc.text[:120]}",
                        status_code=acc.status_code,
                    )
                    return

                ready = await client.post(f"/api/orders/{oid}/status", json={"status": "READY"}, headers=r_headers)
                if ready.status_code == 200:
                    metrics.orders_ready += 1
                    order_ready_ts[oid] = time.time()
                else:
                    metrics.record_error(
                        f"ready {ready.status_code}: {ready.text[:120]}",
                        status_code=ready.status_code,
                    )
                    return
            except Exception as exc:
                metrics.record_error(
                    f"order lifecycle exc: {type(exc).__name__}",
                    is_timeout=isinstance(exc, httpx.TimeoutException),
                )
                return

            # Sample SSE tracking subscriptions
            if i < args.sse_subscribers:
                asyncio.create_task(subscribe_sse_sample(oid, cust_tokens[cust["id"]]))

        # Launch riders
        rider_tasks = [asyncio.create_task(rider_loop(r, i)) for i, r in enumerate(riders)]

        # Schedule order creation evenly across --duration window
        order_tasks = [
            asyncio.create_task(create_and_drive_order(i, (i / max(1, args.orders)) * args.duration))
            for i in range(args.orders)
        ]
        await asyncio.gather(*order_tasks)

        # Drain window allowing riders to finish deliveries
        drain_deadline = time.time() + args.drain_seconds
        while time.time() < drain_deadline:
            if metrics.orders_delivered + metrics.orders_cancelled >= metrics.orders_ready and metrics.orders_ready > 0:
                break
            await asyncio.sleep(1.0)

        stop_event.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

    summary = metrics.to_summary()
    summary["config"] = {
        "base_url": base,
        "riders": args.riders,
        "orders": args.orders,
        "duration_s": args.duration,
        "drain_seconds": args.drain_seconds,
    }
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live load & concurrency simulator")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--restaurants", type=int, default=5)
    parser.add_argument("--customers", type=int, default=50)
    parser.add_argument("--rider-capacity", type=int, default=2)
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--drain-seconds", type=float, default=60.0)
    parser.add_argument("--ping-interval", type=float, default=5.0)
    parser.add_argument("--sse-subscribers", type=int, default=20)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--ignore-offers", action="store_true")
    parser.add_argument("--offline-riders", action="store_true")
    parser.add_argument("--race-accept", action="store_true")
    parser.add_argument("--duplicate-orders", action="store_true")
    parser.add_argument("--duplicate-webhooks", action="store_true")
    parser.add_argument("--forged-webhooks", action="store_true")
    parser.add_argument("--output", default="simulator_results.json")
    args = parser.parse_args()

    summary = asyncio.run(run_simulation(args))
    Path(args.output).write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))

    if summary["double_assignment_violations"] > 0 or summary["capacity_violations"] > 0:
        raise SystemExit("CRITICAL INVARIANT VIOLATION DETECTED!")


if __name__ == "__main__":
    main()
