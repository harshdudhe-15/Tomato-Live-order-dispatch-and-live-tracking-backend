#!/usr/bin/env python3
"""Bounded, read-only Celery broker queue inspector for Tomato Live (Phase 4C).

Samples messages from head, middle, and tail of celery:dispatch and celery:maintenance
using LINDEX (NEVER LRANGE 0 -1). Extracts ONLY non-sensitive metadata:
  - task name
  - task ID pattern (prefix/UUID check)
  - hashed order/rider reference for duplicate detection (never raw args/body/PII)
  - retry count, expiry, origin presence
  - reconstructability classification against the known allowlist

Never prints raw message bodies, tokens, emails, customer PII, or Redis credentials.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import sys
from collections import Counter
from contextlib import suppress
from typing import Any
from urllib.parse import urlparse

import redis

RECONSTRUCTABLE_TASKS: dict[str, str] = {
    "app.workers.dispatch_tasks.dispatch_order_task": "Reconstructable from PostgreSQL orders (status='READY', rider_id IS NULL) + outbox_events",
    "app.workers.dispatch_tasks.trigger_waiting_dispatch_task": "Reconstructable from PostgreSQL waiting READY orders",
    "app.workers.maintenance_tasks.expire_offers_sweep": "Periodic stateless sweep; DB clock enforces expiry",
    "app.workers.maintenance_tasks.offline_rider_sweep": "Periodic stateless sweep; Redis presence TTL handles expiry",
    "app.workers.maintenance_tasks.reconcile_capacities": "Periodic stateless sweep against PostgreSQL assignments/offers",
    "app.workers.maintenance_tasks.reconcile_ready_orders": "Periodic stateless sweep against PostgreSQL READY orders",
    "app.workers.outbox_tasks.relay_outbox_once": "Backup relay sweep; dedicated outbox-relay polls PostgreSQL continuously",
}


def redact_url(url: str) -> str:
    parsed = urlparse(url)
    host = parsed.hostname or "unknown"
    port = f":{parsed.port}" if parsed.port else ""
    db = parsed.path or "/0"
    return f"{parsed.scheme}://***@{host}{port}{db}" if parsed.password else f"{parsed.scheme}://{host}{port}{db}"


def sample_indices(queue_len: int, sample_size: int) -> list[int]:
    """Choose bounded deterministic indices across head, evenly spaced middle, and tail."""
    if queue_len <= 0 or sample_size <= 0:
        return []
    if queue_len <= sample_size:
        return list(range(queue_len))
    edge = max(5, min(20, sample_size // 4))
    chosen: set[int] = set(range(edge)) | set(range(max(0, queue_len - edge), queue_len))
    remaining = max(0, sample_size - len(chosen))
    if remaining > 0:
        step = max(1, queue_len // (remaining + 1))
        for i in range(1, remaining + 1):
            chosen.add(min(queue_len - 1, i * step))
    return sorted(chosen)[:sample_size]


def _short_hash(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]


def parse_message_metadata(raw: str) -> dict[str, Any]:
    """Decode only non-sensitive metadata from a Celery JSON broker envelope."""
    env = json.loads(raw)
    headers = env.get("headers") or {}
    task_name = str(headers.get("task") or "UNKNOWN")
    task_id = str(headers.get("id") or "")
    retries = int(headers.get("retries") or 0)
    expires = headers.get("expires")
    id_is_uuid_like = len(task_id) == 36 and task_id.count("-") == 4

    # Hash the first positional arg strictly for duplicate frequency measurement (never store raw arg).
    arg_hash: str | None = None
    body_b64 = env.get("body")
    if isinstance(body_b64, str) and body_b64:
        try:
            decoded = json.loads(base64.b64decode(body_b64).decode("utf-8"))
            if isinstance(decoded, list) and decoded and isinstance(decoded[0], list) and decoded[0]:
                arg_hash = _short_hash(f"{task_name}:{decoded[0][0]}")
        except Exception:
            arg_hash = None

    return {
        "task_name": task_name,
        "reconstructable": task_name in RECONSTRUCTABLE_TASKS,
        "id_is_uuid_like": id_is_uuid_like,
        "retries": retries,
        "has_expires": expires is not None,
        "arg_hash": arg_hash,
    }


def inspect_queue(client: redis.Redis, queue_key: str, sample_size: int) -> dict[str, Any]:
    q_len = int(client.llen(queue_key))
    indices = sample_indices(q_len, sample_size)
    task_counts: Counter[str] = Counter()
    arg_hash_counts: Counter[str] = Counter()
    retries_count = 0
    has_expires_count = 0
    uuid_id_count = 0
    parse_errors = 0
    unknown_tasks: set[str] = set()

    for idx in indices:
        raw = client.lindex(queue_key, idx)
        if not raw:
            continue
        try:
            meta = parse_message_metadata(raw)
        except Exception:
            parse_errors += 1
            unknown_tasks.add("UNPARSEABLE_MESSAGE")
            continue
        tname = meta["task_name"]
        task_counts[tname] += 1
        if not meta["reconstructable"]:
            unknown_tasks.add(tname)
        if meta["id_is_uuid_like"]:
            uuid_id_count += 1
        if meta["retries"] > 0:
            retries_count += 1
        if meta["has_expires"]:
            has_expires_count += 1
        if meta["arg_hash"]:
            arg_hash_counts[meta["arg_hash"]] += 1

    sampled_total = sum(task_counts.values())
    duplicate_args = sum(cnt - 1 for cnt in arg_hash_counts.values() if cnt > 1)
    unique_args = len(arg_hash_counts)
    est_bytes = None
    with suppress(Exception):
        est_bytes = client.memory_usage(queue_key)

    return {
        "queue_key": queue_key,
        "exact_queue_length": q_len,
        "exact_memory_bytes": est_bytes,
        "sample_size_requested": sample_size,
        "sample_count_inspected": sampled_total,
        "parse_errors": parse_errors,
        "all_sampled_reconstructable": len(unknown_tasks) == 0 and parse_errors == 0,
        "unknown_tasks_in_sample": sorted(unknown_tasks),
        "task_name_counts_in_sample": dict(task_counts.most_common()),
        "duplicate_arg_observations_in_sample": duplicate_args,
        "unique_arg_hashes_in_sample": unique_args,
        "duplicate_arg_ratio_in_sample": (
            round(duplicate_args / max(1, sum(arg_hash_counts.values())), 3)
            if arg_hash_counts
            else None
        ),
        "retried_messages_in_sample": retries_count,
        "messages_with_expires_in_sample": has_expires_count,
        "uuid_task_ids_in_sample": uuid_id_count,
        "task_reconstructability_notes": {
            t: RECONSTRUCTABLE_TASKS.get(t, "UNKNOWN — DO NOT AUTO-DELETE")
            for t in sorted(task_counts)
        },
        "limitation": "Task counts and duplicate ratios are based on bounded head/middle/tail sampling, NOT a full queue scan.",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Bounded read-only Celery broker queue inspector")
    parser.add_argument("--redis-url", default=os.getenv("REDIS_URL", ""))
    parser.add_argument("--sample-size", type=int, default=100, help="Messages to sample per queue")
    args = parser.parse_args()
    if not args.redis_url:
        print("ERROR: Provide --redis-url or set REDIS_URL.", file=sys.stderr)
        raise SystemExit(1)

    client = redis.from_url(args.redis_url, decode_responses=True, socket_timeout=10.0, socket_connect_timeout=5.0)
    try:
        mem = client.info("memory")
        report = {
            "target": redact_url(args.redis_url),
            "exact_memory": {
                "used_memory_bytes": int(mem.get("used_memory") or 0),
                "used_memory_human": mem.get("used_memory_human"),
                "maxmemory_bytes": int(mem.get("maxmemory") or 0),
                "maxmemory_human": mem.get("maxmemory_human"),
                "maxmemory_policy": mem.get("maxmemory_policy"),
            },
            "exact_unacked": {
                "celery_unacked_hash": int(client.hlen("celery:unacked")),
                "celery_unacked_index_zset": int(client.zcard("celery:unacked_index")),
            },
            "queues": {
                "dispatch": inspect_queue(client, "celery:dispatch", args.sample_size),
                "maintenance": inspect_queue(client, "celery:maintenance", args.sample_size),
            },
        }
        print(json.dumps(report, indent=2))
    finally:
        client.close()


if __name__ == "__main__":
    main()
