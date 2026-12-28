from __future__ import annotations

from typing import Any

# Kombu Redis transport appends "\x06\x16{prio}" for non-zero priority queues.
PRIORITY_STEPS = (0, 3, 6, 9)


def priority_queue_keys(queue_name: str, key_prefix: str = "celery:") -> list[str]:
    base = f"{key_prefix}{queue_name}"
    keys = [base]
    for prio in PRIORITY_STEPS:
        if prio != 0:
            keys.append(f"{base}\x06\x16{prio}")
    return keys


async def get_async_queue_depth(redis: Any, queue_name: str, key_prefix: str = "celery:") -> int:
    """Return total queued messages across base queue and Kombu priority lists."""
    total = 0
    for key in priority_queue_keys(queue_name, key_prefix=key_prefix):
        total += int(await redis.llen(key))
    return total


def get_sync_queue_depth(redis: Any, queue_name: str, key_prefix: str = "celery:") -> int:
    """Synchronous variant for Celery Beat scheduler."""
    total = 0
    for key in priority_queue_keys(queue_name, key_prefix=key_prefix):
        total += int(redis.llen(key))
    return total
