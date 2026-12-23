"""Initial Tomato Live schema with strict concurrency constraints and partial unique indexes.

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-23 00:00:00.000000
"""
from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial_schema"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "users",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("email", sa.String(length=255), nullable=False),
        sa.Column("password_hash", sa.String(length=512), nullable=False),
        sa.Column("role", sa.String(length=32), nullable=False),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("role IN ('customer', 'restaurant', 'rider', 'admin')", name="ck_users_valid_role"),
        sa.UniqueConstraint("email", name="uq_users_email"),
    )
    op.create_index("ix_users_email", "users", ["email"], unique=True)

    op.create_table(
        "customers",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"], name="fk_customers_user_id_users", ondelete="CASCADE"),
        sa.UniqueConstraint("user_id", name="uq_customers_user_id"),
    )

    op.create_table(
        "restaurants",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("latitude", sa.Float(), nullable=False),
        sa.Column("longitude", sa.Float(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"], name="fk_restaurants_user_id_users", ondelete="CASCADE"),
        sa.UniqueConstraint("user_id", name="uq_restaurants_user_id"),
        sa.CheckConstraint("latitude >= -90 AND latitude <= 90", name="ck_restaurants_valid_lat"),
        sa.CheckConstraint("longitude >= -180 AND longitude <= 180", name="ck_restaurants_valid_lng"),
    )

    op.create_table(
        "riders",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("user_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("capacity", sa.Integer(), server_default=sa.text("2"), nullable=False),
        sa.Column("active_load", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("reserved_load", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("is_online", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"], name="fk_riders_user_id_users", ondelete="CASCADE"),
        sa.UniqueConstraint("user_id", name="uq_riders_user_id"),
        sa.CheckConstraint("capacity > 0", name="ck_riders_positive_capacity"),
        sa.CheckConstraint("active_load >= 0", name="ck_riders_non_negative_active_load"),
        sa.CheckConstraint("reserved_load >= 0", name="ck_riders_non_negative_reserved_load"),
        sa.CheckConstraint("active_load + reserved_load <= capacity", name="ck_riders_load_within_capacity"),
    )

    op.create_table(
        "delivery_batches",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("rider_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("status", sa.String(length=32), server_default=sa.text("'PLANNED'"), nullable=False),
        sa.Column("route_stops", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("total_distance_km", sa.Float(), nullable=False, server_default=sa.text("0")),
        sa.Column("estimated_duration_seconds", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("detour_ratio", sa.Float(), nullable=False, server_default=sa.text("0")),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["rider_id"], ["riders.id"], name="fk_delivery_batches_rider_id_riders", ondelete="SET NULL"),
        sa.CheckConstraint("status IN ('PLANNED', 'ACTIVE', 'COMPLETED', 'CANCELLED')", name="ck_delivery_batches_valid_batch_status"),
    )
    op.create_index("ix_delivery_batches_rider_id", "delivery_batches", ["rider_id"])

    op.create_table(
        "orders",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("customer_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("restaurant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("rider_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("status", sa.String(length=32), server_default=sa.text("'PLACED'"), nullable=False),
        sa.Column("payment_status", sa.String(length=32), server_default=sa.text("'PENDING'"), nullable=False),
        sa.Column("total", sa.Numeric(12, 2), nullable=False),
        sa.Column("currency", sa.String(length=8), server_default=sa.text("'INR'"), nullable=False),
        sa.Column("pickup_latitude", sa.Float(), nullable=False),
        sa.Column("pickup_longitude", sa.Float(), nullable=False),
        sa.Column("delivery_latitude", sa.Float(), nullable=False),
        sa.Column("delivery_longitude", sa.Float(), nullable=False),
        sa.Column("delivery_address", sa.String(length=500), server_default=sa.text("''"), nullable=False),
        sa.Column("placed_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("accepted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("ready_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("assigned_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("picked_up_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cancelled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("estimated_delivery_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cancellation_reason", sa.Text(), nullable=True),
        sa.Column("dispatch_cycle", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("dispatch_wait_reason", sa.String(length=120), nullable=True),
        sa.Column("next_dispatch_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("requires_ops_review", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("version", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.ForeignKeyConstraint(["customer_id"], ["customers.id"], name="fk_orders_customer_id_customers", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["restaurant_id"], ["restaurants.id"], name="fk_orders_restaurant_id_restaurants", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["rider_id"], ["riders.id"], name="fk_orders_rider_id_riders", ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["batch_id"], ["delivery_batches.id"], name="fk_orders_batch_id_delivery_batches", ondelete="SET NULL"),
        sa.CheckConstraint("status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')", name="ck_orders_valid_order_status"),
        sa.CheckConstraint("payment_status IN ('PENDING', 'PAID', 'FAILED', 'REFUND_REQUIRED')", name="ck_orders_valid_payment_status"),
        sa.CheckConstraint("total >= 0", name="ck_orders_non_negative_total"),
        sa.CheckConstraint("pickup_latitude >= -90 AND pickup_latitude <= 90", name="ck_orders_valid_pickup_lat"),
        sa.CheckConstraint("pickup_longitude >= -180 AND pickup_longitude <= 180", name="ck_orders_valid_pickup_lng"),
        sa.CheckConstraint("delivery_latitude >= -90 AND delivery_latitude <= 90", name="ck_orders_valid_delivery_lat"),
        sa.CheckConstraint("delivery_longitude >= -180 AND delivery_longitude <= 180", name="ck_orders_valid_delivery_lng"),
    )
    op.create_index("ix_orders_customer_status", "orders", ["customer_id", "status"])
    op.create_index("ix_orders_restaurant_status", "orders", ["restaurant_id", "status"])
    op.create_index("ix_orders_rider_status", "orders", ["rider_id", "status"])
    op.create_index("ix_orders_status_ready_at", "orders", ["status", "ready_at"])
    op.create_index("ix_orders_batch_id", "orders", ["batch_id"])

    op.create_table(
        "order_items",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("quantity", sa.Integer(), nullable=False),
        sa.Column("unit_price", sa.Numeric(12, 2), nullable=False),
        sa.Column("subtotal", sa.Numeric(12, 2), nullable=False),
        sa.ForeignKeyConstraint(["order_id"], ["orders.id"], name="fk_order_items_order_id_orders", ondelete="CASCADE"),
        sa.CheckConstraint("quantity > 0", name="ck_order_items_positive_quantity"),
        sa.CheckConstraint("unit_price >= 0", name="ck_order_items_non_negative_unit_price"),
        sa.CheckConstraint("subtotal >= 0", name="ck_order_items_non_negative_subtotal"),
    )
    op.create_index("ix_order_items_order_id", "order_items", ["order_id"])

    op.create_table(
        "rider_offers",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("rider_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("status", sa.String(length=32), server_default=sa.text("'PENDING'"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("accepted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("rejected_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("attempt_number", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("dispatch_cycle", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("distance_km", sa.Float(), nullable=True),
        sa.ForeignKeyConstraint(["order_id"], ["orders.id"], name="fk_rider_offers_order_id_orders", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["rider_id"], ["riders.id"], name="fk_rider_offers_rider_id_riders", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["batch_id"], ["delivery_batches.id"], name="fk_rider_offers_batch_id_delivery_batches", ondelete="SET NULL"),
        sa.CheckConstraint("status IN ('PENDING', 'ACCEPTED', 'EXPIRED', 'REJECTED', 'CANCELLED')", name="ck_rider_offers_valid_offer_status"),
    )
    op.create_index(
        "uq_rider_offers_one_pending_per_order",
        "rider_offers",
        ["order_id"],
        unique=True,
        postgresql_where=sa.text("status = 'PENDING'"),
    )
    op.create_index(
        "ix_rider_offers_rider_pending_expires",
        "rider_offers",
        ["rider_id", "expires_at"],
        postgresql_where=sa.text("status = 'PENDING'"),
    )
    op.create_index(
        "ix_rider_offers_pending_expires",
        "rider_offers",
        ["expires_at"],
        postgresql_where=sa.text("status = 'PENDING'"),
    )
    op.create_index("ix_rider_offers_order_status", "rider_offers", ["order_id", "status"])

    op.create_table(
        "assignments",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("rider_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("batch_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("status", sa.String(length=32), server_default=sa.text("'ACTIVE'"), nullable=False),
        sa.Column("assigned_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("released_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("release_reason", sa.String(length=120), nullable=True),
        sa.ForeignKeyConstraint(["order_id"], ["orders.id"], name="fk_assignments_order_id_orders", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["rider_id"], ["riders.id"], name="fk_assignments_rider_id_riders", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["batch_id"], ["delivery_batches.id"], name="fk_assignments_batch_id_delivery_batches", ondelete="SET NULL"),
        sa.CheckConstraint("status IN ('ACTIVE', 'COMPLETED', 'CANCELLED', 'RELEASED')", name="ck_assignments_valid_assignment_status"),
    )
    op.create_index(
        "uq_assignments_one_active_per_order",
        "assignments",
        ["order_id"],
        unique=True,
        postgresql_where=sa.text("status = 'ACTIVE'"),
    )
    op.create_index(
        "ix_assignments_active_rider",
        "assignments",
        ["rider_id"],
        postgresql_where=sa.text("status = 'ACTIVE'"),
    )

    op.create_table(
        "payments",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("amount", sa.Numeric(12, 2), nullable=False),
        sa.Column("currency", sa.String(length=8), server_default=sa.text("'INR'"), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("provider_event_id", sa.String(length=255), nullable=True),
        sa.Column("paid_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["order_id"], ["orders.id"], name="fk_payments_order_id_orders", ondelete="CASCADE"),
        sa.UniqueConstraint("provider_event_id", name="uq_payments_provider_event_id"),
        sa.CheckConstraint("amount >= 0", name="ck_payments_non_negative_amount"),
        sa.CheckConstraint("status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'REFUND_REQUIRED')", name="ck_payments_valid_payment_record_status"),
    )
    op.create_index("ix_payments_order_id", "payments", ["order_id"])

    op.create_table(
        "webhook_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("event_id", sa.String(length=255), nullable=False),
        sa.Column("event_type", sa.String(length=100), nullable=False),
        sa.Column("payload_hash", sa.String(length=64), nullable=False),
        sa.Column("processing_status", sa.String(length=32), nullable=False),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("event_id", name="uq_webhook_events_event_id"),
        sa.CheckConstraint("processing_status IN ('PROCESSING', 'PROCESSED', 'IGNORED', 'FAILED')", name="ck_webhook_events_valid_webhook_status"),
    )
    op.create_index("ix_webhook_events_event_id", "webhook_events", ["event_id"], unique=True)

    op.create_table(
        "idempotency_records",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("customer_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("idempotency_key", sa.String(length=255), nullable=False),
        sa.Column("request_hash", sa.String(length=64), nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("response_status", sa.Integer(), nullable=True),
        sa.Column("response_body", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["customer_id"], ["customers.id"], name="fk_idempotency_records_customer_id_customers", ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["order_id"], ["orders.id"], name="fk_idempotency_records_order_id_orders", ondelete="SET NULL"),
        sa.UniqueConstraint("customer_id", "idempotency_key", name="uq_idempotency_customer_key"),
    )
    op.create_index("ix_idempotency_customer_key", "idempotency_records", ["customer_id", "idempotency_key"])

    op.create_table(
        "order_status_history",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("previous_status", sa.String(length=32), nullable=True),
        sa.Column("new_status", sa.String(length=32), nullable=False),
        sa.Column("changed_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("reason", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["order_id"], ["orders.id"], name="fk_order_status_history_order_id_orders", ondelete="CASCADE"),
    )
    op.create_index("ix_order_status_history_order_id", "order_status_history", ["order_id"])

    op.create_table(
        "outbox_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("event_type", sa.String(length=100), nullable=False),
        sa.Column("aggregate_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("locked_by", sa.String(length=120), nullable=True),
        sa.Column("locked_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_outbox_events_event_type", "outbox_events", ["event_type"])
    op.create_index("ix_outbox_events_aggregate_id", "outbox_events", ["aggregate_id"])
    op.create_index(
        "ix_outbox_unpublished_next_attempt",
        "outbox_events",
        ["next_attempt_at", "created_at"],
        postgresql_where=sa.text("published_at IS NULL"),
    )

    op.create_table(
        "delay_classifications",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, nullable=False),
        sa.Column("order_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("reason", sa.String(length=64), nullable=False),
        sa.Column("severity", sa.String(length=16), nullable=False),
        sa.Column("evidence", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("classified_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["order_id"], ["orders.id"], name="fk_delay_classifications_order_id_orders", ondelete="CASCADE"),
        sa.CheckConstraint("severity IN ('LOW', 'MEDIUM', 'HIGH')", name="ck_delay_classifications_valid_delay_severity"),
    )
    op.create_index("ix_delay_classifications_order_id", "delay_classifications", ["order_id"])
    op.create_index("ix_delay_classifications_order_classified", "delay_classifications", ["order_id", "classified_at"])


def downgrade() -> None:
    op.drop_table("delay_classifications")
    op.drop_table("outbox_events")
    op.drop_table("order_status_history")
    op.drop_table("idempotency_records")
    op.drop_table("webhook_events")
    op.drop_table("payments")
    op.drop_table("assignments")
    op.drop_table("rider_offers")
    op.drop_table("order_items")
    op.drop_table("orders")
    op.drop_table("delivery_batches")
    op.drop_table("riders")
    op.drop_table("restaurants")
    op.drop_table("customers")
    op.drop_table("users")
