from __future__ import annotations

import math
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, model_validator


class RiderLocationRequest(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)
    speed: float | None = Field(default=None, ge=0, le=200)
    heading: float | None = Field(default=None, ge=0, le=360)
    timestamp: datetime | float | int | None = None

    @model_validator(mode="after")
    def validate_finite_values(self) -> RiderLocationRequest:
        for field_name in ("lat", "lng", "speed", "heading"):
            val = getattr(self, field_name)
            if val is not None and not math.isfinite(val):
                raise ValueError(f"{field_name} must be a finite number.")
        return self


class RiderLocationResponse(BaseModel):
    rider_id: str
    accepted: bool
    stale_ignored: bool = False
    lat: float
    lng: float
    online: bool
    server_timestamp: str
    notified_orders: int = 0


class RiderOfferItem(BaseModel):
    offer_id: str
    order_id: str
    status: str
    expires_at: str
    seconds_remaining: int
    distance_km: float | None = None
    attempt_number: int = 1
    batch_id: str | None = None
    pickup_location: dict[str, float] | None = None
    delivery_location: dict[str, float] | None = None


class RiderOffersResponse(BaseModel):
    offers: list[RiderOfferItem]


class OfferAcceptResponse(BaseModel):
    assignment_id: str
    order_id: str
    rider_id: str
    offer_id: str
    status: str
    order_status: str
    batch_id: str | None = None
    active_load: int
    reserved_load: int
    capacity: int
    idempotent_replay: bool = False
    assigned_at: str
    route_stops: list[dict[str, Any]] | None = None


class PaymentWebhookResponse(BaseModel):
    status: str
    event_id: str
    duplicate: bool = False
    order_id: str | None = None
    payment_status: str | None = None
    message: str


class SupportAskRequest(BaseModel):
    order_id: str
    question: str | None = Field(default=None, max_length=1000)
    message: str | None = Field(default=None, max_length=1000)

    resolved_question: str = Field(default="", exclude=True)

    @model_validator(mode="after")
    def resolve_question_alias(self) -> SupportAskRequest:
        q = self.question.strip() if self.question else None
        m = self.message.strip() if self.message else None
        if q and m and q != m:
            raise ValueError("Conflicting values provided for question and message.")
        resolved = q or m
        if not resolved:
            raise ValueError("question (or message) is required.")
        self.resolved_question = resolved
        return self


class SupportAskResponse(BaseModel):
    order_id: str
    answer: str
    status: str
    eta_seconds: int | None
    delay_reason: str
    grounded: bool = True
    response_mode: str
    sources: list[str]
    timestamp: str
    evidence: dict[str, Any] = Field(default_factory=dict)
