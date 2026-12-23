from __future__ import annotations

import time
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from app.ai.prompts import build_deterministic_answer
from app.core.errors import AuthenticationError, AuthorizationError, ConflictError
from app.core.security import (
    compute_webhook_signature,
    create_access_token,
    create_tracking_token,
    decode_token,
    hash_password,
    parse_signature_header,
    verify_password,
    verify_webhook_signature,
)
from app.models import OrderStatus
from app.schemas.auth import RegisterRequest
from app.schemas.orders import OrderCreateRequest, OrderStatusUpdateRequest
from app.services.batching_service import evaluate_two_order_batch, mark_batch_stop_completed
from app.services.eta_service import calculate_order_eta, smooth_speed
from app.services.order_service import (
    ALLOWED_TRANSITIONS,
    _authorize_status_transition,
    compute_canonical_order_hash,
)
from app.services.surge_service import (
    classify_surge_level,
    dispatch_priority_score,
    effective_dispatch_radius_km,
)
from app.services.tracking_service import format_sse_event, tracking_phase_for_order
from app.utils.geo import haversine_km, validate_coordinates, zone_bounds, zone_id_for_coords


class TestSecurityAndJWT:
    def test_argon2_hash_and_verify(self):
        h = hash_password("SuperSecret123!")
        assert h.startswith("$argon2")
        assert verify_password("SuperSecret123!", h) is True
        assert verify_password("wrong", h) is False

    def test_bcrypt_legacy_verification(self):
        import bcrypt

        hashed = bcrypt.hashpw(b"LegacyPass1!", bcrypt.gensalt()).decode()
        assert verify_password("LegacyPass1!", hashed) is True
        assert verify_password("nope", hashed) is False

    def test_jwt_claims_and_decode(self):
        uid = str(uuid.uuid4())
        aid = str(uuid.uuid4())
        token = create_access_token(uid, "customer", actor_id=aid)
        claims = decode_token(token)
        assert claims["sub"] == uid
        assert claims["role"] == "customer"
        assert claims["actor_id"] == aid
        assert "iat" in claims and "exp" in claims and "jti" in claims

    def test_tracking_token_scope(self):
        uid, aid, oid = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
        t = create_tracking_token(uid, "customer", aid, oid)
        claims = decode_token(t)
        assert claims["token_type"] == "tracking"
        assert claims["order_id"] == oid

    def test_expired_jwt_rejected(self):
        token = create_access_token(str(uuid.uuid4()), "rider", expires_minutes=-1)
        with pytest.raises(AuthenticationError) as exc_info:
            decode_token(token)
        assert exc_info.value.code == "TOKEN_EXPIRED"

    def test_webhook_hmac_roundtrip_and_tamper(self):
        secret = "whsec_aiopen_r2_test"
        raw = b'{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"x","amount":100}}'
        ts = int(time.time())
        sig = compute_webhook_signature(secret, ts, raw)
        header = f"t={ts},v1={sig}"
        assert verify_webhook_signature(header, raw, secret, tolerance_seconds=300, now_ts=ts) == ts

        # Tampered body fails
        with pytest.raises(AuthenticationError):
            verify_webhook_signature(header, raw + b" ", secret, tolerance_seconds=300, now_ts=ts)

        # Expired timestamp fails
        with pytest.raises(AuthenticationError) as exc_info:
            verify_webhook_signature(header, raw, secret, tolerance_seconds=300, now_ts=ts + 301)
        assert exc_info.value.code == "WEBHOOK_TIMESTAMP_EXPIRED"

        # Future timestamp fails
        with pytest.raises(AuthenticationError) as exc_info:
            verify_webhook_signature(header, raw, secret, tolerance_seconds=300, now_ts=ts - 120)
        assert exc_info.value.code == "WEBHOOK_TIMESTAMP_FUTURE"

    def test_parse_malformed_signature_header(self):
        for bad in ["", "garbage", "t=abc,v1=123", "t=123", "v1=abc"]:
            with pytest.raises(AuthenticationError):
                parse_signature_header(bad)


class TestOrderSchemasAndStateMachine:
    def test_public_register_blocks_admin_role(self):
        with pytest.raises(ValidationError):
            RegisterRequest(
                email="hacker@example.com",
                password="Password123!",
                name="Hacker",
                role="admin",
            )

    def test_order_aliases_supported(self):
        rest_id = str(uuid.uuid4())
        req = OrderCreateRequest(
            restaurantId=rest_id,
            dropoff_lat=19.998,
            dropoff_lng=73.791,
            items=[{"name": "Pizza", "quantity": 2, "price": 200}],
            amount=400,
        )
        assert str(req.resolved_restaurant_id) == rest_id
        assert float(req.resolved_total) == 400.0
        assert req.resolved_delivery_lat == 19.998

    def test_conflicting_aliases_rejected(self):
        with pytest.raises(ValidationError):
            OrderCreateRequest(
                restaurant_id=str(uuid.uuid4()),
                restaurantId=str(uuid.uuid4()),
                delivery_lat=19.9,
                delivery_lng=73.8,
                total=100,
            )
        with pytest.raises(ValidationError):
            OrderCreateRequest(
                restaurant_id=str(uuid.uuid4()),
                delivery_lat=19.9,
                delivery_lng=73.8,
                dropoff_lat=20.0,
                dropoff_lng=73.8,
                total=100,
            )
        with pytest.raises(ValidationError):
            OrderCreateRequest(
                restaurant_id=str(uuid.uuid4()),
                delivery_lat=19.9,
                delivery_lng=73.8,
                items=[{"name": "Tea", "quantity": 2, "unit_price": 50}],
                total=999,
            )

    def test_status_alias_and_conflict(self):
        ok = OrderStatusUpdateRequest(new_status="ready")
        assert ok.resolved_status == "READY"
        with pytest.raises(ValidationError):
            OrderStatusUpdateRequest(status="READY", new_status="ACCEPTED")

    def test_canonical_hash_deterministic(self):
        rid = str(uuid.uuid4())
        r1 = OrderCreateRequest(
            restaurant_id=rid,
            delivery_location={"lat": 19.998, "lng": 73.791},
            items=[{"name": "Pizza", "quantity": 1, "unit_price": 250}],
        )
        r2 = OrderCreateRequest(
            restaurantId=rid,
            dropoff_lat=19.998,
            dropoff_lng=73.791,
            items=[{"name": "Pizza", "quantity": 1, "price": 250.00}],
            total=250.0,
        )
        assert compute_canonical_order_hash(r1) == compute_canonical_order_hash(r2)

    def test_state_machine_transitions(self):
        assert ALLOWED_TRANSITIONS["PLACED"] == {"ACCEPTED", "CANCELLED"}
        assert ALLOWED_TRANSITIONS["ACCEPTED"] == {"READY", "CANCELLED"}
        assert ALLOWED_TRANSITIONS["READY"] == {"PICKED_UP", "CANCELLED"}
        assert ALLOWED_TRANSITIONS["PICKED_UP"] == {"DELIVERED"}
        assert ALLOWED_TRANSITIONS["DELIVERED"] == set()
        assert ALLOWED_TRANSITIONS["CANCELLED"] == set()

    def test_authorization_helper_rules(self):
        cust_id, rest_id, rider_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        order = SimpleNamespace(customer_id=cust_id, restaurant_id=rest_id, rider_id=rider_id)
        # Owning restaurant can accept
        _authorize_status_transition(order, "ACCEPTED", "PLACED", "restaurant", rest_id)
        # Other restaurant cannot
        with pytest.raises(AuthorizationError):
            _authorize_status_transition(order, "ACCEPTED", "PLACED", "restaurant", uuid.uuid4())
        # Assigned rider can pick up
        _authorize_status_transition(order, "PICKED_UP", "READY", "rider", rider_id)
        # Customer cannot cancel READY
        with pytest.raises(ConflictError):
            _authorize_status_transition(order, "CANCELLED", "READY", "customer", cust_id)
        # Nobody can cancel PICKED_UP
        with pytest.raises(ConflictError):
            _authorize_status_transition(order, "CANCELLED", "PICKED_UP", "admin", uuid.uuid4())


class TestGeoETAAndTracking:
    def test_haversine_and_bounds(self):
        d = haversine_km(19.9975, 73.7898, 20.0065, 73.7898)
        assert 0.9 < d < 1.1
        with pytest.raises(ValueError):
            validate_coordinates(88.0, 73.0, for_redis_geo=True)
        zid = zone_id_for_coords(19.9975, 73.7898, 0.02)
        b = zone_bounds(zid, 0.02)
        assert b["min_lat"] <= 19.9975 <= b["max_lat"]

    def test_eta_terminal_and_live_states(self):
        delivered = calculate_order_eta(
            order_status="DELIVERED",
            pickup_lat=19.99,
            pickup_lng=73.78,
            delivery_lat=20.00,
            delivery_lng=73.79,
        )
        assert delivered.eta_seconds == 0

        cancelled = calculate_order_eta(
            order_status="CANCELLED",
            pickup_lat=19.99,
            pickup_lng=73.78,
            delivery_lat=20.00,
            delivery_lng=73.79,
        )
        assert cancelled.eta_seconds is None

        no_rider = calculate_order_eta(
            order_status="READY",
            pickup_lat=19.99,
            pickup_lng=73.78,
            delivery_lat=20.00,
            delivery_lng=73.79,
        )
        assert no_rider.eta_seconds is None

        en_route = calculate_order_eta(
            order_status="PICKED_UP",
            pickup_lat=19.99,
            pickup_lng=73.78,
            delivery_lat=20.01,
            delivery_lng=73.80,
            rider_lat=20.00,
            rider_lng=73.79,
            rider_speed_kmh=25.0,
        )
        assert en_route.eta_seconds is not None and en_route.eta_seconds > 0

        before_pickup = calculate_order_eta(
            order_status="READY",
            pickup_lat=19.99,
            pickup_lng=73.78,
            delivery_lat=20.01,
            delivery_lng=73.80,
            rider_lat=19.98,
            rider_lng=73.77,
            rider_speed_kmh=25.0,
        )
        assert before_pickup.eta_seconds > en_route.eta_seconds

    def test_speed_smoothing_clamps_outliers(self):
        assert smooth_speed(25.0, 200.0) <= 60.0
        assert smooth_speed(25.0, 1.0) >= 8.0
        assert smooth_speed(25.0, None) == 25.0

    def test_sse_formatting_and_phase(self):
        raw = format_sse_event("tracking", {"order_id": "abc"}, event_id="42-0")
        assert "id: 42-0\n" in raw
        assert "event: tracking\n" in raw
        assert 'data: {"order_id": "abc"}\n\n' in raw
        assert tracking_phase_for_order(OrderStatus.READY.value, None, False) == "AWAITING_RIDER"
        assert tracking_phase_for_order(OrderStatus.PICKED_UP.value, uuid.uuid4(), True) == "OUT_FOR_DELIVERY"
        assert tracking_phase_for_order(OrderStatus.PICKED_UP.value, uuid.uuid4(), False) == "RIDER_CONNECTIVITY_LOST"


class TestBatchingSurgeAndSupport:
    def test_compatible_two_order_batch_accepted(self):
        o1 = SimpleNamespace(
            id=uuid.uuid4(),
            status="READY",
            pickup_latitude=19.9975,
            pickup_longitude=73.7898,
            delivery_latitude=20.0150,
            delivery_longitude=73.7950,
        )
        o2 = SimpleNamespace(
            id=uuid.uuid4(),
            status="READY",
            pickup_latitude=19.9980,
            pickup_longitude=73.7902,
            delivery_latitude=20.0160,
            delivery_longitude=73.7960,
        )
        plan = evaluate_two_order_batch(
            rider_lat=19.9970,
            rider_lng=73.7895,
            existing_order=o1,
            candidate_order=o2,
        )
        assert plan.compatible is True
        assert len(plan.route_stops) == 4
        # Pickup-before-delivery invariant holds for both orders
        seen_pickups = set()
        for stop in plan.route_stops:
            if stop["type"] == "pickup":
                seen_pickups.add(stop["order_id"])
            else:
                assert stop["order_id"] in seen_pickups

        updated, done = mark_batch_stop_completed(plan.route_stops, o1.id, "pickup")
        assert done is False
        assert any(s["completed"] for s in updated)

    def test_incompatible_batch_rejected(self):
        o1 = SimpleNamespace(
            id=uuid.uuid4(),
            status="READY",
            pickup_latitude=19.9975,
            pickup_longitude=73.7898,
            delivery_latitude=20.0100,
            delivery_longitude=73.7900,
        )
        o_far = SimpleNamespace(
            id=uuid.uuid4(),
            status="READY",
            pickup_latitude=20.0500,
            pickup_longitude=73.8500,
            delivery_latitude=20.0600,
            delivery_longitude=73.8600,
        )
        plan = evaluate_two_order_batch(
            rider_lat=19.9970,
            rider_lng=73.7895,
            existing_order=o1,
            candidate_order=o_far,
        )
        assert plan.compatible is False
        assert "pickup_too_far" in plan.reason

    def test_surge_classification_and_anti_starvation(self):
        assert classify_surge_level(0.5) == "NORMAL"
        assert classify_surge_level(1.2) == "BUSY"
        assert classify_surge_level(2.5) == "HIGH_DEMAND"
        assert effective_dispatch_radius_km("HIGH_DEMAND") >= effective_dispatch_radius_km("NORMAL")

        now = datetime.now(UTC)
        old_normal = dispatch_priority_score(now - timedelta(seconds=200), "NORMAL", now=now)
        fresh_surge = dispatch_priority_score(now - timedelta(seconds=5), "HIGH_DEMAND", now=now)
        assert old_normal > fresh_surge  # Anti-starvation verified

    def test_deterministic_support_answers(self):
        ans = build_deterministic_answer(
            status="READY",
            payment_status="PAID",
            rider_assigned=False,
            rider_online=False,
            eta_seconds=None,
            delay_reason="NO_AVAILABLE_RIDER",
            dispatch_wait_reason="NO_AVAILABLE_RIDER",
            question="Why is my order late?",
        )
        assert "waiting for an available rider" in ans.lower()
