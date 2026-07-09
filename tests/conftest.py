"""Shared pytest fixtures.

INTEGRATION tests: they run the real app + real pipeline against the real Dockerized
Postgres and Redis (bring them up with `docker compose up -d postgres redis`). We call
the API in-process via httpx ASGITransport (no uvicorn needed) but hit genuine
backends, because the guarantees we care about (idempotency, dead-lettering, reclaim)
only mean something against real Redis + Postgres.
"""

import httpx
import pytest_asyncio

from app.db import close_db, get_pool, init_db
from app.features.factory import reset_feature_store
from app.main import app
from app.redis_client import close_redis, get_redis, init_redis


async def _cleanup() -> None:
    # Remove rows + Redis keys created by tests so reruns are deterministic. All test
    # data uses a 'test-' prefix so we never touch real data in the dev databases.
    async with get_pool().acquire() as conn:
        await conn.execute("DELETE FROM transactions WHERE user_id LIKE 'test-%'")
    r = get_redis()
    for pattern in ("idem:test-*", "feat:*:test-*"):
        async for key in r.scan_iter(match=pattern):
            await r.delete(key)
    # The feature-store singleton caches a redis client; drop it so the next test
    # rebinds to its own freshly-initialised client.
    reset_feature_store()


@pytest_asyncio.fixture
async def client():
    """An HTTP client bound to the in-process app, with both backends initialised."""
    await init_db()
    await init_redis()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c
    await _cleanup()
    await close_redis()
    await close_db()


@pytest_asyncio.fixture
async def backends():
    """Raw (pg_pool, redis) for pipeline tests that don't need the HTTP layer."""
    await init_db()
    await init_redis()
    yield get_pool(), get_redis()
    await _cleanup()
    await close_redis()
    await close_db()


async def get_token(client: httpx.AsyncClient) -> str:
    res = await client.post(
        "/token", json={"client_id": "demo-client", "client_secret": "demo-secret"}
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]
