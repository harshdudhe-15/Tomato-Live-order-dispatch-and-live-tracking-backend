#!/usr/bin/env python3
"""Controlled, dry-run-by-default Redis broker queue recovery script (Phase 4C).

Safety invariants:
  - DRY RUN by default (no Redis writes or deletes).
  - Never executes FLUSHALL, FLUSHDB, or PostgreSQL deletes.
  - Protects ALL non-broker keys (tracking:*, rider:*, geo:*, rl:*, cache:*, heartbeat:*, _kombu.*).
  - Protects celery:unacked and celery:unacked_index — ABORTS if any unacked task exists.
  - Samples candidate queues via redis_broker_inspect logic and ABORTS if ANY unknown or
    unparseable task appears.
  - During --execute, requires:
      --producers-stopped
      --confirm UNLINK_RECONSTRUCTABLE_QUEUES
      --queues dispatch,maintenance  (explicit allowlist)
  - Aborts if connected_clients > 1 (indicating active producer/consumer still connected)
    unless --allow-extra-clients is explicitly passed.
  - Aborts if queue lengths changed between inspection and UNLINK (TOCTOU guard).
  - Writes a non-sensitive JSON recovery manifest before unlinking.
  - Re-audits Redis memory immediately after reclamation.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import redis

try:
    from scripts.redis_broker_inspect import inspect_queue, redact_url
except ImportError:
    from redis_broker_inspect import inspect_queue, redact_url  # type: ignore[no-redef]

CONFIRM_TOKEN = "UNLINK_RECONSTRUCTABLE_QUEUES"
ALLOWED_QUEUES = {"dispatch": "celery:dispatch", "maintenance": "celery:maintenance"}


def _memory_snapshot(client: redis.Redis) -> dict[str, Any]:
    mem = client.info("memory")
    used = int(mem.get("used_memory") or 0)
    maxmem = int(mem.get("maxmemory") or 0)
    return {
        "used_memory_bytes": used,
        "used_memory_human": mem.get("used_memory_human"),
        "maxmemory_bytes": maxmem,
        "maxmemory_human": mem.get("maxmemory_human"),
        "maxmemory_policy": mem.get("maxmemory_policy"),
        "utilization_pct": round((used / maxmem) * 100.0, 2) if maxmem > 0 else None,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Controlled Redis broker queue recovery (dry-run default)")
    parser.add_argument("--redis-url", default=os.getenv("REDIS_URL", ""))
    parser.add_argument("--queues", default="dispatch,maintenance", help="Comma-separated: dispatch,maintenance")
    parser.add_argument("--sample-size", type=int, default=100)
    parser.add_argument("--manifest-path", default="broker_recovery_manifest.json")
    parser.add_argument("--producers-stopped", action="store_true", help="Confirm API/worker/Beat/relay are suspended")
    parser.add_argument("--allow-extra-clients", action="store_true", help="Override connected_clients > 1 abort")
    parser.add_argument("--execute", action="store_true", help="Actually UNLINK selected reconstructable queues")
    parser.add_argument("--confirm", default="", help=f"Must equal '{CONFIRM_TOKEN}' with --execute")
    args = parser.parse_args()

    if not args.redis_url:
        print("ERROR: Provide --redis-url or set REDIS_URL.", file=sys.stderr)
        raise SystemExit(1)

    selected = [q.strip().lower() for q in args.queues.split(",") if q.strip()]
    invalid = [q for q in selected if q not in ALLOWED_QUEUES]
    if not selected or invalid:
        print(f"ERROR: Invalid queue names: {invalid}. Allowed: {sorted(ALLOWED_QUEUES)}", file=sys.stderr)
        raise SystemExit(1)

    if args.execute:
        if not args.producers_stopped:
            print("REFUSED: --execute requires --producers-stopped confirmation.", file=sys.stderr)
            raise SystemExit(2)
        if args.confirm != CONFIRM_TOKEN:
            print(f"REFUSED: --execute requires --confirm {CONFIRM_TOKEN}.", file=sys.stderr)
            raise SystemExit(2)

    client = redis.from_url(args.redis_url, decode_responses=True, socket_timeout=10.0, socket_connect_timeout=5.0)
    try:
        mem_before = _memory_snapshot(client)
        clients_info = client.info("clients")
        connected_clients = int(clients_info.get("connected_clients") or 0)
        unacked_hash = int(client.hlen("celery:unacked"))
        unacked_index = int(client.zcard("celery:unacked_index"))

        inspections: dict[str, dict[str, Any]] = {}
        pre_lengths: dict[str, int] = {}
        all_safe = True
        for q in selected:
            q_key = ALLOWED_QUEUES[q]
            info = inspect_queue(client, q_key, args.sample_size)
            inspections[q] = info
            pre_lengths[q_key] = int(info["exact_queue_length"])
            if not info["all_sampled_reconstructable"]:
                all_safe = False

        manifest: dict[str, Any] = {
            "timestamp_utc": datetime.now(UTC).isoformat(),
            "target": redact_url(args.redis_url),
            "mode": "EXECUTE" if args.execute else "DRY_RUN",
            "connected_clients_at_check": connected_clients,
            "unacked_hash_count": unacked_hash,
            "unacked_index_count": unacked_index,
            "selected_queues": [ALLOWED_QUEUES[q] for q in selected],
            "all_sampled_tasks_reconstructable": all_safe,
            "memory_before": mem_before,
            "inspections": inspections,
            "estimated_reclaimable_bytes": sum(
                int(inspections[q]["exact_memory_bytes"] or 0) for q in selected
            ),
            "protected_untouched": [
                "celery:unacked",
                "celery:unacked_index",
                "celery:_kombu.*",
                "tracking:*",
                "rider:*",
                "geo:riders",
                "riders:last_seen",
                "rl:*",
                "cache:*",
                "heartbeat:*",
                "PostgreSQL records",
            ],
        }

        if args.execute:
            if unacked_hash > 0 or unacked_index > 0:
                print(
                    f"ABORTED: Unacknowledged tasks present (hash={unacked_hash}, index={unacked_index}).",
                    file=sys.stderr,
                )
                raise SystemExit(3)
            if not all_safe:
                print(
                    "ABORTED: Unknown or unparseable task detected in queue sample. Manual review required.",
                    file=sys.stderr,
                )
                raise SystemExit(4)
            if connected_clients > 1 and not args.allow_extra_clients:
                print(
                    f"ABORTED: connected_clients={connected_clients} (>1). Stop all producers/consumers first.",
                    file=sys.stderr,
                )
                raise SystemExit(5)

            # TOCTOU check: verify queue lengths did not change since inspection
            for q_key, expected_len in pre_lengths.items():
                actual_len = int(client.llen(q_key))
                if actual_len != expected_len:
                    print(
                        f"ABORTED: Queue {q_key} changed length ({expected_len} -> {actual_len}). Producers may still be active.",
                        file=sys.stderr,
                    )
                    raise SystemExit(6)

            # Persist manifest BEFORE destructive UNLINK
            Path(args.manifest_path).write_text(json.dumps(manifest, indent=2), encoding="utf-8")

            unlinked = {}
            for q_key in pre_lengths:
                unlinked[q_key] = int(client.unlink(q_key))

            manifest["unlinked_keys"] = unlinked
            manifest["memory_after"] = _memory_snapshot(client)
            Path(args.manifest_path).write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        else:
            manifest["note"] = "DRY RUN ONLY — no Redis keys were modified or deleted."

        print(json.dumps(manifest, indent=2))
    finally:
        client.close()


if __name__ == "__main__":
    main()
