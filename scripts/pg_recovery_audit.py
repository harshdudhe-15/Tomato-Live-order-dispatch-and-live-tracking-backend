#!/usr/bin/env python3
"""Read-only PostgreSQL durable recovery audit script for Tomato Live (Phase 4C).

Verifies durable PostgreSQL order, offer, assignment, rider capacity, payment, and
outbox state before any controlled Redis broker recovery. NEVER mutates data and
NEVER prints database credentials.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from urllib.parse import urlparse

import asyncpg


def redact_dsn(dsn: str) -> str:
    parsed = urlparse(dsn)
    host = parsed.hostname or "unknown"
    port = f":{parsed.port}" if parsed.port else ""
    db = parsed.path or ""
    return f"{parsed.scheme}://***@{host}{port}{db}" if parsed.password else f"{parsed.scheme}://{host}{port}{db}"


def normalize_asyncpg_dsn(dsn: str) -> str:
    if dsn.startswith("postgresql+asyncpg://"):
        return "postgresql://" + dsn[len("postgresql+asyncpg://"):]
    if dsn.startswith("postgres://"):
        return "postgresql://" + dsn[len("postgres://"):]
    return dsn


async def run_audit(dsn: str) -> dict:
    conn = await asyncpg.connect(normalize_asyncpg_dsn(dsn), timeout=10)
    try:
        orders_by_status = await conn.fetch(
            "SELECT status, payment_status, COUNT(*)::int AS cnt FROM orders GROUP BY 1, 2 ORDER BY 1, 2"
        )
        ready_awaiting_dispatch = await conn.fetchval(
            """
            SELECT COUNT(*)::int
            FROM orders o
            WHERE o.status = 'READY'
              AND o.rider_id IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM rider_offers ro
                  WHERE ro.order_id = o.id AND ro.status = 'PENDING' AND ro.expires_at > now()
              )
            """
        )
        offers_by_status = await conn.fetch(
            """
            SELECT status,
                   COUNT(*)::int AS cnt,
                   COUNT(*) FILTER (WHERE status = 'PENDING' AND expires_at <= now())::int AS overdue_pending
            FROM rider_offers
            GROUP BY 1 ORDER BY 1
            """
        )
        active_assignments = await conn.fetchval(
            "SELECT COUNT(*)::int FROM assignments WHERE status = 'ACTIVE'"
        )
        rider_capacity = await conn.fetchrow(
            """
            SELECT COUNT(*)::int AS total_riders,
                   COALESCE(SUM(capacity), 0)::int AS total_capacity,
                   COALESCE(SUM(active_load), 0)::int AS total_active_load,
                   COALESCE(SUM(reserved_load), 0)::int AS total_reserved_load
            FROM riders
            """
        )
        outbox_summary = await conn.fetch(
            """
            SELECT event_type,
                   (published_at IS NULL) AS is_unpublished,
                   (attempts >= 20) AS is_dead_lettered,
                   COUNT(*)::int AS cnt
            FROM outbox_events
            GROUP BY 1, 2, 3
            ORDER BY 1, 2 DESC, 3 DESC
            """
        )
        # Invariant checks
        double_assignments = await conn.fetchval(
            """
            SELECT COUNT(*)::int FROM (
                SELECT order_id FROM assignments WHERE status = 'ACTIVE'
                GROUP BY order_id HAVING COUNT(*) > 1
            ) t
            """
        )
        double_pending_offers = await conn.fetchval(
            """
            SELECT COUNT(*)::int FROM (
                SELECT order_id FROM rider_offers WHERE status = 'PENDING'
                GROUP BY order_id HAVING COUNT(*) > 1
            ) t
            """
        )
        capacity_violations = await conn.fetchval(
            """
            SELECT COUNT(*)::int FROM riders
            WHERE active_load < 0 OR reserved_load < 0 OR (active_load + reserved_load) > capacity
            """
        )
        return {
            "target": redact_dsn(dsn),
            "invariants": {
                "double_assignments": int(double_assignments),
                "double_pending_offers": int(double_pending_offers),
                "capacity_violations": int(capacity_violations),
            },
            "orders_by_status_and_payment": [dict(r) for r in orders_by_status],
            "ready_unassigned_awaiting_dispatch": int(ready_awaiting_dispatch),
            "offers_by_status": [dict(r) for r in offers_by_status],
            "active_assignments": int(active_assignments),
            "rider_capacity_totals": dict(rider_capacity),
            "outbox_summary": [dict(r) for r in outbox_summary],
            "recovery_note": (
                "All eligible READY unassigned orders are durably preserved in PostgreSQL. "
                "Do NOT reset all published outbox events or replay terminal/assigned orders."
            ),
        }
    finally:
        await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only PostgreSQL recovery audit")
    parser.add_argument("--database-url", default=os.getenv("DATABASE_URL", ""))
    args = parser.parse_args()
    if not args.database_url:
        print("ERROR: Provide --database-url or set DATABASE_URL.", file=sys.stderr)
        raise SystemExit(1)
    report = asyncio.run(run_audit(args.database_url))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
