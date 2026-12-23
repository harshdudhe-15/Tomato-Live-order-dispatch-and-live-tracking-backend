#!/usr/bin/env python3
"""Send a properly HMAC-SHA256 signed payment webhook to Tomato Live."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import time
import uuid

import httpx


def sign_payload(secret: str, timestamp: int, raw_body: bytes) -> str:
    signed = f"{timestamp}.".encode() + raw_body
    digest = hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={digest}"


def send_mock_payment(
    base_url: str,
    order_id: str,
    amount: float,
    secret: str = "whsec_aiopen_r2_test",
    event_id: str | None = None,
    event_type: str = "payment.succeeded",
    tamper_signature: bool = False,
    timestamp_offset: int = 0,
) -> httpx.Response:
    evt_id = event_id or f"evt_{uuid.uuid4().hex}"
    body_obj = {
        "id": evt_id,
        "type": event_type,
        "data": {
            "order_id": order_id,
            "amount": amount,
        },
    }
    raw_body = json.dumps(body_obj, separators=(",", ":")).encode("utf-8")
    ts = int(time.time()) + timestamp_offset
    sig = sign_payload("wrong_secret" if tamper_signature else secret, ts, raw_body)
    return httpx.post(
        f"{base_url.rstrip('/')}/api/payments/webhook",
        content=raw_body,
        headers={
            "Content-Type": "application/json",
            "X-Signature": sig,
        },
        timeout=15.0,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Send a signed Tomato Live payment webhook.")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--amount", type=float, required=True)
    parser.add_argument("--secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--event-id", default=None)
    parser.add_argument("--event-type", default="payment.succeeded")
    parser.add_argument("--tamper", action="store_true", help="Send forged signature")
    parser.add_argument("--timestamp-offset", type=int, default=0)
    args = parser.parse_args()

    resp = send_mock_payment(
        base_url=args.base_url,
        order_id=args.order_id,
        amount=args.amount,
        secret=args.secret,
        event_id=args.event_id,
        event_type=args.event_type,
        tamper_signature=args.tamper,
        timestamp_offset=args.timestamp_offset,
    )
    print(f"HTTP {resp.status_code}: {resp.text}")


if __name__ == "__main__":
    main()
