from __future__ import annotations

import time
import uuid
from collections.abc import Awaitable
from typing import Any, cast

from redis.asyncio import Redis

from app.core.config import get_settings
from app.core.errors import DependencyUnavailableError, RateLimitError
from app.core.logging import get_logger

logger = get_logger(__name__)

# Atomic Redis sliding-window rate limiter using a sorted set.
# KEYS[1]: rate limit key
# ARGV[1]: current timestamp in milliseconds
# ARGV[2]: window size in milliseconds
# ARGV[3]: max allowed requests in window
# ARGV[4]: unique request member id
# Returns: {allowed (0|1), remaining, retry_after_seconds}
SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

local window_start = now_ms - window_ms
redis.call('ZREMRANGEBYSCORE', key, '-inf', window_start)

local count = redis.call('ZCARD', key)
if count >= limit then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local retry_after = 1
    if oldest[2] then
        local wait_ms = (tonumber(oldest[2]) + window_ms) - now_ms
        retry_after = math.max(1, math.ceil(wait_ms / 1000))
    end
    return {0, 0, retry_after}
end

redis.call('ZADD', key, now_ms, member)
redis.call('PEXPIRE', key, window_ms + 1000)
return {1, limit - count - 1, 0}
"""


async def check_rate_limit(
    redis: Redis,
    category: str,
    identity: str,
    limit: int,
    window_seconds: int = 60,
) -> dict[str, int]:
    """Enforce a distributed sliding-window rate limit across API replicas."""
    settings = get_settings()
    if not settings.enable_rate_limiting or limit <= 0:
        return {"allowed": 1, "remaining": limit, "retry_after": 0}

    key = f"rl:{category}:{identity}"
    now_ms = int(time.time() * 1000)
    window_ms = window_seconds * 1000
    member = f"{now_ms}:{uuid.uuid4().hex[:12]}"

    try:
        result = await cast(
            Awaitable[Any],
            redis.eval(
                SLIDING_WINDOW_LUA,
                1,
                key,
                str(now_ms),
                str(window_ms),
                str(limit),
                member,
            ),
        )
        allowed, remaining, retry_after = int(result[0]), int(result[1]), int(result[2])
    except Exception as exc:
        logger.warning(
            "Redis rate limiter unavailable",
            extra={
                "event_type": "rate_limit_redis_error",
                "category": category,
                "fail_open": settings.rate_limit_fail_open,
                "error": str(exc),
            },
        )
        if settings.rate_limit_fail_open:
            return {"allowed": 1, "remaining": -1, "retry_after": 0}
        raise DependencyUnavailableError("Rate limiting service unavailable.") from exc

    if not allowed:
        raise RateLimitError(retry_after_seconds=retry_after)

    return {"allowed": allowed, "remaining": remaining, "retry_after": retry_after}
