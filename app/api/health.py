"""Health/readiness endpoint."""

from fastapi import APIRouter

from app.db import get_pool
from app.redis_client import get_redis

router = APIRouter(tags=["ops"])


@router.get("/health")
async def health() -> dict:
    """Liveness + readiness of both backends.

    We actually round-trip to Postgres (SELECT 1) and Redis (PING) instead of just
    returning 200, so a broken dependency surfaces as 'degraded'. The
    ingestion path needs Redis (the stream) to accept traffic, so Redis health is now
    part of readiness too.
    """
    try:
        async with get_pool().acquire() as conn:
            await conn.execute("SELECT 1")
        db_ok = True
    except Exception:
        db_ok = False
    try:
        await get_redis().ping()
        redis_ok = True
    except Exception:
        redis_ok = False
    return {
        "status": "ok" if (db_ok and redis_ok) else "degraded",
        "db": "ok" if db_ok else "down",
        "redis": "ok" if redis_ok else "down",
    }
