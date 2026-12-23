from __future__ import annotations

import itertools
import uuid
from dataclasses import dataclass
from typing import Any

from app.core.config import get_settings
from app.models import Order, OrderStatus
from app.utils.geo import haversine_km


@dataclass(frozen=True)
class Stop:
    order_id: str
    stop_type: str  # "pickup" | "dropoff"
    lat: float
    lng: float
    completed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "type": self.stop_type,
            "lat": self.lat,
            "lng": self.lng,
            "completed": self.completed,
        }


@dataclass(frozen=True)
class BatchPlan:
    compatible: bool
    route_stops: list[dict[str, Any]]
    total_distance_km: float
    estimated_duration_seconds: int
    detour_ratio: float
    added_minutes: float
    reason: str


def _route_distance_km(start_lat: float, start_lng: float, stops: list[Stop]) -> float:
    total = 0.0
    cur_lat, cur_lng = start_lat, start_lng
    for stop in stops:
        total += haversine_km(cur_lat, cur_lng, stop.lat, stop.lng)
        cur_lat, cur_lng = stop.lat, stop.lng
    return total


def _is_valid_order_sequence(stops: list[Stop]) -> bool:
    picked_up: set[str] = set()
    for stop in stops:
        if stop.stop_type == "pickup":
            picked_up.add(stop.order_id)
        elif stop.stop_type == "dropoff" and stop.order_id not in picked_up:
            return False
    return True


def evaluate_two_order_batch(
    *,
    rider_lat: float,
    rider_lng: float,
    existing_order: Order,
    candidate_order: Order,
) -> BatchPlan:
    """Evaluate all valid stop permutations for batching two compatible orders.

    Respects pickup-before-delivery constraints, pickup/dropoff proximity radii,
    maximum detour ratio, and maximum added travel minutes.
    """
    settings = get_settings()
    if not settings.enable_batching:
        return BatchPlan(False, [], 0.0, 0, 0.0, 0.0, "batching_disabled")

    if existing_order.id == candidate_order.id:
        return BatchPlan(False, [], 0.0, 0, 0.0, 0.0, "same_order")

    if existing_order.status not in (OrderStatus.READY.value, OrderStatus.PICKED_UP.value):
        return BatchPlan(False, [], 0.0, 0, 0.0, 0.0, "existing_order_incompatible_state")

    if candidate_order.status != OrderStatus.READY.value:
        return BatchPlan(False, [], 0.0, 0, 0.0, 0.0, "candidate_order_not_ready")

    pickup_dist = haversine_km(
        existing_order.pickup_latitude,
        existing_order.pickup_longitude,
        candidate_order.pickup_latitude,
        candidate_order.pickup_longitude,
    )
    if pickup_dist > settings.batch_pickup_radius_km:
        return BatchPlan(
            False,
            [],
            0.0,
            0,
            0.0,
            0.0,
            f"pickup_too_far:{pickup_dist:.2f}km",
        )

    dropoff_dist = haversine_km(
        existing_order.delivery_latitude,
        existing_order.delivery_longitude,
        candidate_order.delivery_latitude,
        candidate_order.delivery_longitude,
    )
    if dropoff_dist > settings.batch_dropoff_radius_km:
        return BatchPlan(
            False,
            [],
            0.0,
            0,
            0.0,
            0.0,
            f"dropoff_too_far:{dropoff_dist:.2f}km",
        )

    stops: list[Stop] = []
    existing_already_picked = existing_order.status == OrderStatus.PICKED_UP.value
    existing_id = str(existing_order.id)
    candidate_id = str(candidate_order.id)

    if not existing_already_picked:
        stops.append(
            Stop(existing_id, "pickup", existing_order.pickup_latitude, existing_order.pickup_longitude)
        )
    stops.append(
        Stop(existing_id, "dropoff", existing_order.delivery_latitude, existing_order.delivery_longitude)
    )
    stops.append(
        Stop(candidate_id, "pickup", candidate_order.pickup_latitude, candidate_order.pickup_longitude)
    )
    stops.append(
        Stop(candidate_id, "dropoff", candidate_order.delivery_latitude, candidate_order.delivery_longitude)
    )

    # Baseline solo distances
    solo_existing_km = (
        haversine_km(rider_lat, rider_lng, existing_order.delivery_latitude, existing_order.delivery_longitude)
        if existing_already_picked
        else haversine_km(rider_lat, rider_lng, existing_order.pickup_latitude, existing_order.pickup_longitude)
        + haversine_km(
            existing_order.pickup_latitude,
            existing_order.pickup_longitude,
            existing_order.delivery_latitude,
            existing_order.delivery_longitude,
        )
    )
    solo_candidate_km = haversine_km(
        rider_lat, rider_lng, candidate_order.pickup_latitude, candidate_order.pickup_longitude
    ) + haversine_km(
        candidate_order.pickup_latitude,
        candidate_order.pickup_longitude,
        candidate_order.delivery_latitude,
        candidate_order.delivery_longitude,
    )
    standalone_sum_km = max(0.01, solo_existing_km + solo_candidate_km)

    # Evaluate valid permutations respecting pickup-before-delivery
    best_perm: list[Stop] | None = None
    best_dist = float("inf")
    for perm in itertools.permutations(stops):
        perm_list = list(perm)
        if existing_already_picked:
            # Verify candidate pickup precedes candidate dropoff
            if not _is_valid_order_sequence(
                [s for s in perm_list if s.order_id == candidate_id]
            ):
                continue
        else:
            if not _is_valid_order_sequence(perm_list):
                continue
        dist = _route_distance_km(rider_lat, rider_lng, perm_list)
        if dist < best_dist:
            best_dist = dist
            best_perm = perm_list

    if best_perm is None:
        return BatchPlan(False, [], 0.0, 0, 0.0, 0.0, "no_valid_permutation")

    # Compute incremental detour on the existing order's completion distance
    existing_in_batch_km = 0.0
    cur_lat, cur_lng = rider_lat, rider_lng
    for s in best_perm:
        existing_in_batch_km += haversine_km(cur_lat, cur_lng, s.lat, s.lng)
        cur_lat, cur_lng = s.lat, s.lng
        if s.order_id == existing_id and s.stop_type == "dropoff":
            break

    added_km_for_existing = max(0.0, existing_in_batch_km - solo_existing_km)
    detour_ratio = added_km_for_existing / max(0.1, solo_existing_km)

    speed_kmh = max(settings.eta_min_speed_kmh, settings.eta_default_speed_kmh)
    road_added_km = added_km_for_existing * settings.eta_road_distance_multiplier
    added_minutes = (road_added_km / speed_kmh) * 60.0

    # Also ensure overall batched route is strictly shorter than standalone trips or within detour cap
    if best_dist > standalone_sum_km * (1.0 + settings.max_batch_detour_ratio):
        return BatchPlan(
            False,
            [],
            round(best_dist, 4),
            0,
            round(detour_ratio, 4),
            round(added_minutes, 2),
            "route_exceeds_standalone_limit",
        )

    if detour_ratio > settings.max_batch_detour_ratio:
        return BatchPlan(
            False,
            [],
            round(best_dist, 4),
            0,
            round(detour_ratio, 4),
            round(added_minutes, 2),
            f"detour_ratio_exceeded:{detour_ratio:.2f}",
        )

    if added_minutes > settings.max_batch_added_minutes:
        return BatchPlan(
            False,
            [],
            round(best_dist, 4),
            0,
            round(detour_ratio, 4),
            round(added_minutes, 2),
            f"added_minutes_exceeded:{added_minutes:.2f}",
        )

    total_road_km = best_dist * settings.eta_road_distance_multiplier
    duration_seconds = int(round((total_road_km / speed_kmh) * 3600.0))
    if not existing_already_picked:
        duration_seconds += settings.eta_pickup_handling_seconds * 2
    else:
        duration_seconds += settings.eta_pickup_handling_seconds

    stop_dicts = [s.to_dict() for s in best_perm]
    if existing_already_picked:
        stop_dicts.insert(
            0,
            {
                "order_id": existing_id,
                "type": "pickup",
                "lat": existing_order.pickup_latitude,
                "lng": existing_order.pickup_longitude,
                "completed": True,
            },
        )

    return BatchPlan(
        compatible=True,
        route_stops=stop_dicts,
        total_distance_km=round(total_road_km, 3),
        estimated_duration_seconds=duration_seconds,
        detour_ratio=round(detour_ratio, 4),
        added_minutes=round(added_minutes, 2),
        reason="compatible_route",
    )


def mark_batch_stop_completed(
    route_stops: list[dict[str, Any]],
    order_id: uuid.UUID | str,
    stop_type: str,
) -> tuple[list[dict[str, Any]], bool]:
    oid = str(order_id)
    updated: list[dict[str, Any]] = []
    all_completed = True
    for stop in route_stops:
        copy = dict(stop)
        if copy.get("order_id") == oid and copy.get("type") == stop_type:
            copy["completed"] = True
        if not copy.get("completed"):
            all_completed = False
        updated.append(copy)
    return updated, all_completed
