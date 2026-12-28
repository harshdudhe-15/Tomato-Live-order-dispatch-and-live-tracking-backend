#!/usr/bin/env python3
"""Read-only Redis memory & keyspace diagnostic script for Tomato Live.

Uses incremental SCAN and bounded MEMORY USAGE sampling — NEVER calls KEYS *.
Never prints Redis credentials or connection URLs containing passwords.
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


def redact_url(url: str) -> str:
    parsed = urlparse(url)
    host = parsed.hostname or "unknown"
    port = f":{parsed.port}" if parsed.port else ""
    db = parsed.path or "/0"
    return f"{parsed.scheme}://***@{host}{port}{db}" if parsed.password else f"{parsed.scheme}://{host}{port}{db}"


def namespace_for_key(key: str) -> str:
    if key.startswith("celery:"):
        parts = key.split(":", 2)
        return ":".join(parts[:2])
    if ":" in key:
        parts = key.split(":")
        return ":".join(parts[:2]) if len(parts) >= 2 else parts[0]
    return key


def run_audit(redis_url: str, max_scan_keys: int = 5000, sample_memory_per_ns: int = 25) -> dict[str, Any]:
    client = redis.from_url(redis_url, decode_responses=True, socket_timeout=10.0, socket_connect_timeout=5.0)
    try:
        mem = client.info("memory")
        stats = client.info("stats")
        keyspace = client.info("keyspace")
        clients = client.info("clients")

        used_memory = int(mem.get("used_memory") or 0)
        used_memory_peak = int(mem.get("used_memory_peak") or 0)
        maxmemory = int(mem.get("maxmemory") or 0)
        maxmemory_policy = str(mem.get("maxmemory_policy") or "unknown")
        util_pct = round((used_memory / maxmemory) * 100.0, 2) if maxmemory > 0 else None

        # Incremental SCAN with bounded cap
        ns_counts: dict[str, int] = defaultdict(int)
        ns_no_ttl: dict[str, int] = defaultdict(int)
        ns_samples: dict[str, list[int]] = defaultdict(list)
        total_scanned = 0
        no_ttl_total = 0
        truncated = False
        priority_queues: dict[str, int] = {}

        cursor = 0
        while True:
            cursor, keys = client.scan(cursor=cursor, count=200)
            for key in keys:
                total_scanned += 1
                ns = namespace_for_key(key)
                ns_counts[ns] += 1

                if key.startswith(("celery:dispatch", "celery:maintenance")) and "binding" not in key:
                    try:
                        if client.type(key) == "list":
                            priority_queues[key] = int(client.llen(key))
                    except Exception:
                        pass

                try:
                    ttl = int(client.ttl(key))
                except Exception:
                    ttl = -1
                if ttl == -1:
                    no_ttl_total += 1
                    ns_no_ttl[ns] += 1

                if len(ns_samples[ns]) < sample_memory_per_ns:
                    try:
                        sz = client.memory_usage(key)
                        if sz is not None:
                            ns_samples[ns].append(int(sz))
                    except Exception:
                        pass

                if total_scanned >= max_scan_keys:
                    truncated = True
                    break
            if truncated or cursor == 0:
                break

        namespaces: list[dict[str, Any]] = []
        for ns, cnt in sorted(ns_counts.items(), key=lambda x: -x[1]):
            samples = ns_samples[ns]
            avg_bytes = round(sum(samples) / len(samples), 1) if samples else None
            est_bytes = int(avg_bytes * cnt) if avg_bytes is not None else None
            namespaces.append(
                {
                    "namespace": ns,
                    "keys": cnt,
                    "keys_without_ttl": ns_no_ttl[ns],
                    "sampled_avg_bytes": avg_bytes,
                    "estimated_total_bytes": est_bytes,
                }
            )
        namespaces.sort(key=lambda x: -(x["estimated_total_bytes"] or 0))

        # Explicit queue, unacked, GEO, and ZSET cardinalities
        def safe_int(fn) -> int | None:
            try:
                return int(fn())
            except Exception:
                return None

        return {
            "target": redact_url(redis_url),
            "memory": {
                "used_memory_bytes": used_memory,
                "used_memory_human": mem.get("used_memory_human"),
                "used_memory_peak_bytes": used_memory_peak,
                "used_memory_peak_human": mem.get("used_memory_peak_human"),
                "maxmemory_bytes": maxmemory,
                "maxmemory_human": mem.get("maxmemory_human"),
                "maxmemory_policy": maxmemory_policy,
                "utilization_pct": util_pct,
                "mem_fragmentation_ratio": mem.get("mem_fragmentation_ratio"),
            },
            "clients": {
                "connected_clients": clients.get("connected_clients"),
                "maxclients": clients.get("maxclients"),
                "blocked_clients": clients.get("blocked_clients"),
            },
            "stats": {
                "expired_keys": stats.get("expired_keys"),
                "evicted_keys": stats.get("evicted_keys"),
                "rejected_connections": stats.get("rejected_connections"),
                "total_commands_processed": stats.get("total_commands_processed"),
            },
            "keyspace": keyspace,
            "queues": {
                "celery_dispatch": safe_int(lambda: client.llen("celery:dispatch")),
                "celery_maintenance": safe_int(lambda: client.llen("celery:maintenance")),
                "celery_unacked_hash": safe_int(lambda: client.hlen("celery:unacked")),
                "celery_unacked_index_zset": safe_int(lambda: client.zcard("celery:unacked_index")),
                "all_detected_dispatch_maintenance_lists": priority_queues,
            },
            "structures": {
                "geo_riders_card": safe_int(lambda: client.zcard("geo:riders")),
                "riders_last_seen_card": safe_int(lambda: client.zcard("riders:last_seen")),
                "heartbeat_celery_ttl": safe_int(lambda: client.ttl("heartbeat:celery")),
                "heartbeat_outbox_ttl": safe_int(lambda: client.ttl("heartbeat:outbox")),
            },
            "scan_summary": {
                "scanned_keys": total_scanned,
                "truncated": truncated,
                "keys_without_ttl": no_ttl_total,
            },
            "namespaces": namespaces,
        }
    finally:
        client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only Redis memory audit for Tomato Live")
    parser.add_argument("--redis-url", default=os.getenv("REDIS_URL", ""), help="Redis URL (or set REDIS_URL env var)")
    parser.add_argument("--max-scan-keys", type=int, default=5000)
    parser.add_argument("--sample-per-ns", type=int, default=25)
    args = parser.parse_args()
    if not args.redis_url:
        print("ERROR: Provide --redis-url or set REDIS_URL environment variable.", file=sys.stderr)
        raise SystemExit(1)

    report = run_audit(args.redis_url, max_scan_keys=args.max_scan_keys, sample_memory_per_ns=args.sample_per_ns)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
