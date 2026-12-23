from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

HTTP_REQUESTS_TOTAL = Counter(
    "tomato_http_requests_total",
    "Total HTTP requests",
    ["method", "path", "status"],
)
HTTP_REQUEST_DURATION = Histogram(
    "tomato_http_request_duration_seconds",
    "HTTP request latency",
    ["method", "path"],
    buckets=(0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1.0, 2.5, 5.0),
)
DISPATCH_LATENCY_SECONDS = Histogram(
    "tomato_dispatch_latency_seconds",
    "Time from order READY to initial offer creation",
    buckets=(0.1, 0.25, 0.5, 1.0, 1.5, 2.0, 3.0, 5.0, 10.0, 30.0),
)
LOCATION_INGEST_DURATION = Histogram(
    "tomato_location_ingest_seconds",
    "Rider location ingestion latency",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5),
)
PAYMENT_VERIFICATION_FAILURES = Counter(
    "tomato_payment_verification_failures_total",
    "Failed payment webhook signature/validation attempts",
    ["reason"],
)
OFFERS_CREATED_TOTAL = Counter(
    "tomato_offers_created_total",
    "Total rider offers created",
)
OFFERS_EXPIRED_TOTAL = Counter(
    "tomato_offers_expired_total",
    "Total rider offers expired",
)
ACTIVE_TRACKING_CONNECTIONS = Gauge(
    "tomato_active_tracking_connections",
    "Currently active SSE tracking connections",
)
READY_UNASSIGNED_ORDERS = Gauge(
    "tomato_ready_unassigned_orders",
    "Current count of READY orders awaiting rider assignment",
)
PENDING_OFFERS_GAUGE = Gauge(
    "tomato_pending_offers",
    "Current count of non-expired pending offers",
)
ONLINE_RIDERS_GAUGE = Gauge(
    "tomato_online_riders",
    "Current count of online riders",
)
OUTBOX_BACKLOG_GAUGE = Gauge(
    "tomato_outbox_backlog",
    "Current count of unpublished outbox events",
)
