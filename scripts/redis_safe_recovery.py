#!/usr/bin/env python3
"""Safe, dry-run-by-default Redis memory reclamation script for Tomato Live.

Only inspects/reclaims disposable, expired, obsolete, or safely reconstructable
application keys:
  - health:probe:*               (ephemeral readiness probe keys)
  - cache:*                      (short-lived reconstructable caches, e.g. surge)
  - tracking:stream:*            (historical SSE replay streams — reconstructable snapshot in PG)
  - rider:location:*             (ONLY if corresponding rider:presence:{id} is missing/offline)
  - rl:*                         (ONLY if TTL is missing or key is empty)

Explicitly PROTECTS (never deleted):
  - celery:*                     (broker queues, unacked messages, bindings)
  - _kombu.*                     (Kombu transport metadata)
  - rider:presence:*             (online rider presence TTLs)
  - rider:active_orders:*        (active tracking routing maps)
  - geo:riders / riders:last_seen
  - heartbeat:*
  - Any distributed lock keys

NEVER executes FLUSHALL, FLUSHDB, PostgreSQL deletes, or automatic Celery queue purges.
Destructive execution requires BOTH --execute AND --confirm RECLAIM_SAFE_KEYS.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import defaultdict
from typing import Any
from urllib.parse import urlparse

import redis

CONFIRM_TOKEN = "RECLAIM_SAFE_KEYS"
PROTECTED_PREFIXES = (
    "celery:",
    "_kombu.",
    "rider:presence:",
    "rider:active_orders:",
    "heartbeat:",
    "lock:",
)
PROTECTED_EXACT = {"geo:riders", "riders:last_seen"}


def redact_url(url: str) -> str:
    parsed = urlparse(url)
    host = parsed.hostname or "unknown"
    port = f":{parsed.port}" if parsed.port else ""
    db = parsed.path or "/0"
    return f"{parsed.scheme}://***@{host}{port}{db}" if parsed.password else f"{parsed.scheme}://{host}{port}{db}"


def classify_reclaimable(client: redis.Redis, key: str) -> str | None:
    if key in PROTECTED_EXACT or key.startswith(PROTECTED_PREFIXES):
        return None
    if key.startswith("health:probe:"):
        return "ephemeral_health_probe"
    if key.startswith("cache:"):
        return "reconstructable_cache"
    if key.startswith("tracking:stream:"):
        return "disposable_sse_stream"
    if key.startswith("rider:location:"):
        rider_id = key.removeprefix("rider:location:")
        if not client.exists(f"rider:presence:{rider_id}"):
            return "orphaned_offline_rider_location"
        return None
    if key.startswith("rl:"):
        try:
            ttl = int(client.ttl(key))
            if ttl == -1 or int(client.zcard(key)) == 0:
                return "stale_rate_limit_key"
        except Exception:
            return None
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Safe Redis reclamation (dry-run by default)")
    parser.add_argument("--redis-url", default=os.getenv("REDIS_URL", ""))
    parser.add_argument("--max-scan-keys", type=int, default=5000)
    parser.add_argument("--include-streams", action="store_true", help="Include tracking:stream:* replay keys")
    parser.add_argument("--execute", action="store_true", help="Actually unlink identified safe keys")
    parser.add_argument("--confirm", default="", help=f"Must equal '{CONFIRM_TOKEN}' when using --execute")
    args = parser.parse_args()

    if not args.redis_url:
        print("ERROR: Provide --redis-url or set REDIS_URL environment variable.", file=sys.stderr)
        raise SystemExit(1)

    if args.execute and args.confirm != CONFIRM_TOKEN:
        print(
            f"REFUSED: --execute requires --confirm {CONFIRM_TOKEN}. Re-running in dry-run is recommended first.",
            file=sys.stderr,
        )
        raise SystemExit(2)

    client = redis.from_url(args.redis_url, decode_responses=True, socket_timeout=10.0, socket_connect_timeout=5.0)
    try:
        mem_before = client.info("memory")
        categories: dict[str, list[str]] = defaultdict(list)
        bytes_by_cat: dict[str, int] = defaultdict(int)
        protected_count = 0
        scanned = 0

        cursor = 0
        while True:
            cursor, keys = client.scan(cursor=cursor, count=200)
            for key in keys:
                scanned += 1
                cat = classify_reclaimable(client, key)
                if cat is None or (cat == "disposable_sse_stream" and not args.include_streams):
                    protected_count += 1
                    continue
                categories[cat].append(key)
                try:
                    sz = client.memory_usage(key)
                    if sz is not None:
                        bytes_by_cat[cat] += int(sz)
                except Exception:
                    pass
                if scanned >= args.max_scan_keys:
                    break
            if scanned >= args.max_scan_keys or cursor == 0:
                break

        deleted_total = 0
        if args.execute:
            for keys in categories.values():
                for i in range(0, len(keys), 100):
                    chunk = keys[i : i + 100]
                    # UNLINK reclaims asynchronously without blocking Redis
                    deleted_total += int(client.unlink(*chunk))

        mem_after = client.info("memory") if args.execute else mem_before
        report: dict[str, Any] = {
            "target": redact_url(args.redis_url),
            "mode": "EXECUTE" if args.execute else "DRY_RUN",
            "include_streams": args.include_streams,
            "scanned_keys": scanned,
            "protected_or_skipped_keys": protected_count,
            "reclaimable_by_category": {
                cat: {"count": len(keys), "estimated_bytes": bytes_by_cat[cat]}
                for cat, keys in sorted(categories.items())
            },
            "total_reclaimable_keys": sum(len(v) for v in categories.values()),
            "total_estimated_reclaimable_bytes": sum(bytes_by_cat.values()),
            "deleted_keys": deleted_total,
            "used_memory_before": mem_before.get("used_memory_human"),
            "used_memory_after": mem_after.get("used_memory_human"),
            "maxmemory": mem_after.get("maxmemory_human"),
            "note": (
                "DRY RUN only — no keys were deleted."
                if not args.execute
                else "Reclaimed ONLY safe non-broker keys; celery queues, unacked tasks, and PostgreSQL were untouched."
            ),
        }
        print(json.dumps(report, indent=2))
    finally:
        client.close()


if __name__ == "__main__":
    main()
