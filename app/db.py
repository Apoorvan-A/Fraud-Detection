"""Postgres access via an asyncpg connection pool.

Design choice: raw asyncpg + SQL, no ORM. Reasons: the SQL is the
hot path, it's fully visible/auditable, and asyncpg is one of the fastest Python
Postgres drivers. An ORM would add a translation layer and hidden N+1 risks for
zero benefit at this schema size.
"""

from pathlib import Path

import asyncpg

from app.config import settings

# Module-level pool. Created once in init_db() at app startup, shared by all
# request handlers. asyncpg pools are safe to use concurrently across asyncio tasks.
_pool: asyncpg.Pool | None = None

# schema.sql lives at the project root (this file is app/db.py -> parent.parent).
SCHEMA_PATH = Path(__file__).resolve().parent.parent / "schema.sql"


async def init_db() -> None:
    """Open the pool and apply the schema. Called from the FastAPI lifespan."""
    global _pool
    _pool = await asyncpg.create_pool(
        dsn=settings.database_url,
        min_size=settings.db_pool_min,
        max_size=settings.db_pool_max,
        command_timeout=10,  # a hung query can't pin a connection forever
    )
    # Apply DDL on boot. Idempotent (IF NOT EXISTS), so safe every time.
    ddl = SCHEMA_PATH.read_text(encoding="utf-8")
    async with _pool.acquire() as conn:
        await conn.execute(ddl)


def get_pool() -> asyncpg.Pool:
    """Return the live pool, or fail loudly if the app forgot to init it."""
    if _pool is None:
        raise RuntimeError("DB pool not initialised — init_db() must run in the app lifespan")
    return _pool


async def close_db() -> None:
    """Close the pool cleanly on shutdown so connections aren't leaked."""
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None
