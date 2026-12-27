"""Add hot-path partial indexes for dispatch reconciliation and surge queries.

Revision ID: 0002_perf_indexes
Revises: 0001_initial_schema
Create Date: 2026-12-27 15:00:00.000000
"""
from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "0002_perf_indexes"
down_revision: Union[str, None] = "0001_initial_schema"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_index(
        "ix_orders_ready_unassigned_next_dispatch",
        "orders",
        ["next_dispatch_at", "ready_at"],
        postgresql_where=sa.text("status = 'READY' AND rider_id IS NULL"),
    )
    op.create_index(
        "ix_riders_active_online",
        "riders",
        ["id"],
        postgresql_where=sa.text("is_active IS TRUE AND is_online IS TRUE"),
    )


def downgrade() -> None:
    op.drop_index("ix_riders_active_online", table_name="riders")
    op.drop_index("ix_orders_ready_unassigned_next_dispatch", table_name="orders")
