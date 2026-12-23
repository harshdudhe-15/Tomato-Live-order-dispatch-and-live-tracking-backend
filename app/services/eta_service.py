from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from app.core.config import get_settings
from app.models import OrderStatus
from app.utils.geo import haversine_km


@dataclass(frozen=True)
class EtaResult:
    eta_seconds: int | None
    distance_remaining_km: float | None
    estimated_delivery_at: str | None
    speed_kmh: float
    method: str


def smooth_speed(previous_speed: float | None, new_speed: float | None) -> float:
    settings = get_settings()
    default_speed = settings.eta_default_speed_kmh
    if new_speed is None or new_speed <= 0:
        if previous_speed is not None and previous_speed > 0:
            return max(settings.eta_min_speed_kmh, min(settings.eta_max_speed_kmh, previous_speed))
        return default_speed

    clamped = max(settings.eta_min_speed_kmh, min(settings.eta_max_speed_kmh, float(new_speed)))
    if previous_speed is None or previous_speed <= 0:
        return round(clamped, 2)
    alpha = settings.eta_speed_smoothing_alpha
    smoothed = alpha * clamped + (1.0 - alpha) * previous_speed
    return round(max(settings.eta_min_speed_kmh, min(settings.eta_max_speed_kmh, smoothed)), 2)


def _surge_multiplier(surge_level: str | None) -> float:
    settings = get_settings()
    if surge_level == "HIGH_DEMAND":
        return settings.surge_eta_high_multiplier
    if surge_level == "BUSY":
        return settings.surge_eta_busy_multiplier
    return 1.0


def travel_seconds(distance_km: float, speed_kmh: float, surge_level: str | None = None) -> int:
    settings = get_settings()
    road_km = distance_km * settings.eta_road_distance_multiplier
    effective_speed = max(settings.eta_min_speed_kmh, min(settings.eta_max_speed_kmh, speed_kmh))
    base_seconds = (road_km / effective_speed) * 3600.0
    return int(round(base_seconds * _surge_multiplier(surge_level)))


def calculate_order_eta(
    *,
    order_status: str,
    pickup_lat: float,
    pickup_lng: float,
    delivery_lat: float,
    delivery_lng: float,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
    rider_speed_kmh: float | None = None,
    surge_level: str | None = None,
    batch_stops: list[dict[str, Any]] | None = None,
    order_id: str | None = None,
) -> EtaResult:
    """Deterministic ETA calculator using Haversine distance + road multiplier.

    Note: this fallback estimator does not incorporate live traffic feeds.
    """
    settings = get_settings()
    speed = smooth_speed(None, rider_speed_kmh)
    now = datetime.now(UTC)

    if order_status == OrderStatus.DELIVERED.value:
        return EtaResult(
            eta_seconds=0,
            distance_remaining_km=0.0,
            estimated_delivery_at=now.isoformat(),
            speed_kmh=speed,
            method="delivered",
        )

    if order_status == OrderStatus.CANCELLED.value:
        return EtaResult(
            eta_seconds=None,
            distance_remaining_km=None,
            estimated_delivery_at=None,
            speed_kmh=speed,
            method="cancelled",
        )

    # Without an assigned/known rider position, ETA cannot be computed reliably.
    if rider_lat is None or rider_lng is None:
        return EtaResult(
            eta_seconds=None,
            distance_remaining_km=None,
            estimated_delivery_at=None,
            speed_kmh=speed,
            method="awaiting_rider_location",
        )

    # Route-aware batch ETA if ordered route stops include this order's dropoff.
    if batch_stops and order_id:
        remaining_km = 0.0
        extra_handling = 0
        cur_lat, cur_lng = rider_lat, rider_lng
        found = False
        for stop in batch_stops:
            if stop.get("completed"):
                continue
            stop_lat = float(stop["lat"])
            stop_lng = float(stop["lng"])
            leg_km = haversine_km(cur_lat, cur_lng, stop_lat, stop_lng)
            remaining_km += leg_km
            if stop.get("type") == "pickup":
                extra_handling += settings.eta_pickup_handling_seconds
            cur_lat, cur_lng = stop_lat, stop_lng
            if stop.get("order_id") == order_id and stop.get("type") == "dropoff":
                found = True
                break
        if found:
            eta_s = travel_seconds(remaining_km, speed, surge_level) + extra_handling
            road_km = round(remaining_km * settings.eta_road_distance_multiplier, 3)
            return EtaResult(
                eta_seconds=eta_s,
                distance_remaining_km=road_km,
                estimated_delivery_at=(now + timedelta(seconds=eta_s)).isoformat(),
                speed_kmh=speed,
                method="batch_haversine_estimate",
            )

    if order_status == OrderStatus.PICKED_UP.value:
        dist_km = haversine_km(rider_lat, rider_lng, delivery_lat, delivery_lng)
        eta_s = travel_seconds(dist_km, speed, surge_level)
        road_km = round(dist_km * settings.eta_road_distance_multiplier, 3)
        return EtaResult(
            eta_seconds=eta_s,
            distance_remaining_km=road_km,
            estimated_delivery_at=(now + timedelta(seconds=eta_s)).isoformat(),
            speed_kmh=speed,
            method="haversine_estimate",
        )

    # Before pickup (READY / ACCEPTED / PLACED with assigned rider)
    to_pickup_km = haversine_km(rider_lat, rider_lng, pickup_lat, pickup_lng)
    to_customer_km = haversine_km(pickup_lat, pickup_lng, delivery_lat, delivery_lng)
    total_km = to_pickup_km + to_customer_km
    eta_s = (
        travel_seconds(to_pickup_km, speed, surge_level)
        + settings.eta_pickup_handling_seconds
        + travel_seconds(to_customer_km, speed, surge_level)
    )
    road_km = round(total_km * settings.eta_road_distance_multiplier, 3)
    return EtaResult(
        eta_seconds=eta_s,
        distance_remaining_km=road_km,
        estimated_delivery_at=(now + timedelta(seconds=eta_s)).isoformat(),
        speed_kmh=speed,
        method="haversine_estimate",
    )
