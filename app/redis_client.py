"""Shared async Redis client.

One client per process, created at startup. redis-py's asyncio client is safe to
share across tasks and multiplexes commands over a connection pool internally.
`decode_responses=True` => we get str back from Redis instead of bytes, so stream
fields and feature values are plain strings everywhere (no b"..." noise).
"""

import redis.asyncio as aioredis

from app.config import settings

_redis: aioredis.Redis | None = None


async def init_redis() -> None:
    global _redis
    _redis = aioredis.from_url(settings.redis_url, decode_responses=True)
    await _redis.ping()  # fail fast on boot if Redis is unreachable


def get_redis() -> aioredis.Redis:
    if _redis is None:
        raise RuntimeError("Redis not initialised — init_redis() must run at startup")
    return _redis


async def close_redis() -> None:
    global _redis
    if _redis is not None:
        await _redis.aclose()
        _redis = None
