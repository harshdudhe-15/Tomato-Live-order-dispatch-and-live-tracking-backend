from __future__ import annotations

import math
import uuid
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def _check_finite(value: float | None, name: str) -> float | None:
    if value is not None and not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number.")
    return value


class LatLng(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)

    @model_validator(mode="after")
    def validate_finite(self) -> LatLng:
        _check_finite(self.lat, "lat")
        _check_finite(self.lng, "lng")
        return self


class OrderItemInput(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    quantity: int = Field(gt=0, le=100)
    unit_price: Decimal | None = Field(default=None, ge=Decimal("0"))
    price: Decimal | None = Field(default=None, ge=Decimal("0"))

    @model_validator(mode="after")
    def resolve_price(self) -> OrderItemInput:
        if self.unit_price is not None and self.price is not None and self.unit_price != self.price:
            raise ValueError("Conflicting values provided for unit_price and price.")
        resolved = self.unit_price if self.unit_price is not None else self.price
        if resolved is None:
            raise ValueError("unit_price (or price) is required for each order item.")
        self.unit_price = resolved.quantize(Decimal("0.01"))
        return self


class OrderCreateRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")

    restaurant_id: uuid.UUID | None = None
    restaurantId: uuid.UUID | None = None
    items: list[OrderItemInput] = Field(default_factory=list)
    total: Decimal | None = Field(default=None, ge=Decimal("0"))
    amount: Decimal | None = Field(default=None, ge=Decimal("0"))
    currency: str = Field(default="INR", min_length=3, max_length=8)

    delivery_location: LatLng | None = None
    delivery: LatLng | None = None
    delivery_lat: float | None = Field(default=None, ge=-90, le=90)
    delivery_lng: float | None = Field(default=None, ge=-180, le=180)
    dropoff_lat: float | None = Field(default=None, ge=-90, le=90)
    dropoff_lng: float | None = Field(default=None, ge=-180, le=180)
    pickup_location: LatLng | None = None
    delivery_address: str = Field(default="", max_length=500)

    resolved_restaurant_id: uuid.UUID | None = Field(default=None, exclude=True)
    resolved_total: Decimal | None = Field(default=None, exclude=True)
    resolved_delivery_lat: float | None = Field(default=None, exclude=True)
    resolved_delivery_lng: float | None = Field(default=None, exclude=True)

    @model_validator(mode="after")
    def normalize_and_validate(self) -> OrderCreateRequest:
        # Restaurant ID aliases
        if self.restaurant_id and self.restaurantId and self.restaurant_id != self.restaurantId:
            raise ValueError("Conflicting values provided for restaurant_id and restaurantId.")
        rest_id = self.restaurant_id or self.restaurantId
        if rest_id is None:
            raise ValueError("restaurant_id is required.")
        self.resolved_restaurant_id = rest_id

        # Delivery coordinate aliases
        candidates: list[tuple[str, float, float]] = []
        if self.delivery_location is not None:
            candidates.append(("delivery_location", self.delivery_location.lat, self.delivery_location.lng))
        if self.delivery is not None:
            candidates.append(("delivery", self.delivery.lat, self.delivery.lng))
        if (self.delivery_lat is None) != (self.delivery_lng is None):
            raise ValueError("Both delivery_lat and delivery_lng must be provided together.")
        if self.delivery_lat is not None and self.delivery_lng is not None:
            _check_finite(self.delivery_lat, "delivery_lat")
            _check_finite(self.delivery_lng, "delivery_lng")
            candidates.append(("delivery_lat/lng", self.delivery_lat, self.delivery_lng))
        if (self.dropoff_lat is None) != (self.dropoff_lng is None):
            raise ValueError("Both dropoff_lat and dropoff_lng must be provided together.")
        if self.dropoff_lat is not None and self.dropoff_lng is not None:
            _check_finite(self.dropoff_lat, "dropoff_lat")
            _check_finite(self.dropoff_lng, "dropoff_lng")
            candidates.append(("dropoff_lat/lng", self.dropoff_lat, self.dropoff_lng))

        if not candidates:
            raise ValueError(
                "Delivery coordinates are required (delivery_location, delivery, "
                "delivery_lat/delivery_lng, or dropoff_lat/dropoff_lng)."
            )
        base_lat, base_lng = candidates[0][1], candidates[0][2]
        for _, lat, lng in candidates[1:]:
            if abs(lat - base_lat) > 1e-6 or abs(lng - base_lng) > 1e-6:
                raise ValueError("Conflicting delivery coordinates supplied across field aliases.")
        self.resolved_delivery_lat = base_lat
        self.resolved_delivery_lng = base_lng

        # Total / amount aliases and agreement with items
        if self.total is not None and self.amount is not None and self.total != self.amount:
            raise ValueError("Conflicting values provided for total and amount.")
        explicit_total = self.total if self.total is not None else self.amount
        if explicit_total is not None:
            if not explicit_total.is_finite():
                raise ValueError("total must be a finite number.")
            explicit_total = explicit_total.quantize(Decimal("0.01"))

        if self.items:
            items_total = sum(
                (item.unit_price * item.quantity for item in self.items if item.unit_price is not None),
                Decimal("0.00"),
            ).quantize(Decimal("0.01"))
            if explicit_total is not None and abs(explicit_total - items_total) > Decimal("0.01"):
                raise ValueError(
                    f"Provided total ({explicit_total}) does not match computed items total ({items_total})."
                )
            self.resolved_total = items_total
        else:
            if explicit_total is None:
                raise ValueError("Either items or explicit total/amount is required.")
            self.resolved_total = explicit_total

        if self.resolved_total <= Decimal("0.00"):
            raise ValueError("Order total must be greater than zero.")
        return self


class OrderStatusUpdateRequest(BaseModel):
    status: str | None = None
    new_status: str | None = None
    reason: str | None = Field(default=None, max_length=500)

    resolved_status: str = Field(default="", exclude=True)

    @field_validator("status", "new_status")
    @classmethod
    def normalize_upper(cls, value: str | None) -> str | None:
        return value.strip().upper() if value is not None else None

    @model_validator(mode="after")
    def check_status_alias(self) -> OrderStatusUpdateRequest:
        if self.status and self.new_status and self.status != self.new_status:
            raise ValueError("Conflicting values provided for status and new_status.")
        target = self.status or self.new_status
        if not target:
            raise ValueError("status (or new_status) is required.")
        self.resolved_status = target
        return self


class OrderItemResponse(BaseModel):
    id: str
    name: str
    quantity: int
    unit_price: float
    subtotal: float


class OrderResponse(BaseModel):
    id: str
    status: str
    total: float
    currency: str
    payment_status: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    batch_id: str | None = None
    pickup_location: dict[str, float]
    delivery_location: dict[str, float]
    delivery_address: str
    items: list[OrderItemResponse] = Field(default_factory=list)
    placed_at: str
    accepted_at: str | None = None
    ready_at: str | None = None
    assigned_at: str | None = None
    picked_up_at: str | None = None
    delivered_at: str | None = None
    cancelled_at: str | None = None
    estimated_delivery_at: str | None = None
    cancellation_reason: str | None = None
    dispatch_cycle: int = 1
    dispatch_wait_reason: str | None = None
    requires_ops_review: bool = False
    version: int = 1
    created_at: str
    updated_at: str


class TrackingTokenResponse(BaseModel):
    order_id: str
    tracking_token: str
    expires_in: int


def serialize_order(order: Any, items: list[Any] | None = None) -> dict[str, Any]:
    order_items = items if items is not None else (getattr(order, "items", None) or [])
    return {
        "id": str(order.id),
        "status": order.status,
        "total": float(order.total),
        "currency": order.currency,
        "payment_status": order.payment_status,
        "customer_id": str(order.customer_id),
        "restaurant_id": str(order.restaurant_id),
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "batch_id": str(order.batch_id) if order.batch_id else None,
        "pickup_location": {
            "lat": order.pickup_latitude,
            "lng": order.pickup_longitude,
        },
        "delivery_location": {
            "lat": order.delivery_latitude,
            "lng": order.delivery_longitude,
        },
        "delivery_address": order.delivery_address or "",
        "items": [
            {
                "id": str(item.id),
                "name": item.name,
                "quantity": item.quantity,
                "unit_price": float(item.unit_price),
                "subtotal": float(item.subtotal),
            }
            for item in order_items
        ],
        "placed_at": order.placed_at.isoformat() if order.placed_at else None,
        "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
        "ready_at": order.ready_at.isoformat() if order.ready_at else None,
        "assigned_at": order.assigned_at.isoformat() if order.assigned_at else None,
        "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
        "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
        "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
        "estimated_delivery_at": (
            order.estimated_delivery_at.isoformat() if order.estimated_delivery_at else None
        ),
        "cancellation_reason": order.cancellation_reason,
        "dispatch_cycle": order.dispatch_cycle,
        "dispatch_wait_reason": order.dispatch_wait_reason,
        "requires_ops_review": order.requires_ops_review,
        "version": order.version,
        "created_at": order.created_at.isoformat() if order.created_at else None,
        "updated_at": order.updated_at.isoformat() if order.updated_at else None,
    }
