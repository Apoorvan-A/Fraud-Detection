"""A/B benchmark: Redis feature store vs naive Postgres-read-per-transaction.

This is the headline measurement. Run from the host against
the Docker-published Postgres (5432) and Redis (6379):

    .venv/Scripts/python.exe -m bench.feature_store_bench

It seeds Postgres with a realistic history so the naive aggregate queries do real work,
then measures — under concurrency — how fast each backend computes the per-transaction
feature snapshot. The point: Redis's cost is ~constant in the data size, while the
Postgres approach must scan/aggregate the user's history on every call. Results print
and are saved to loadtest/results/feature_bench.txt.
"""

import asyncio
import os
import random
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

import asyncpg
import redis.asyncio as aioredis

from app.config import settings
from app.features.postgres_store import PostgresFeatureStore
from app.features.redis_store import RedisFeatureStore

TARGET_ROWS = 150_000      # seeded history so Postgres aggregates are non-trivial
N_USERS = 3_000
WARMUP_OPS = 5_000         # also reports the Redis write-path (the real per-txn op)
BENCH_OPS = 5_000
CONCURRENCY = 32
CATS = ["grocery", "electronics", "travel", "dining", "fuel", "online", "pharmacy", "entertainment"]
USERS = [f"bench-user-{i}" for i in range(N_USERS)]


async def seed(pg) -> None:
    async with pg.acquire() as conn:
        existing = await conn.fetchval("SELECT count(*) FROM transactions WHERE user_id LIKE 'bench-%'")
    if existing >= TARGET_ROWS:
        print(f"[seed] {existing} bench rows already present; skipping")
        return
    to_add = TARGET_ROWS - existing
    print(f"[seed] inserting {to_add} bench transactions across {N_USERS} users...")
    now = datetime.now(timezone.utc)
    records = []
    for i in range(to_add):
        u = random.choice(USERS)
        # ~5% within the last 10 min so the velocity windows are non-empty.
        offset = random.randint(0, 600) if random.random() < 0.05 else random.randint(600, 30 * 86400)
        records.append((
            f"bench-{uuid4().hex}", f"txn-{i}", u, Decimal(f"{random.uniform(1, 5000):.2f}"),
            "USD", f"m-{random.randint(0, 500)}", random.choice(CATS),
            random.uniform(-90, 90), random.uniform(-180, 180), now - timedelta(seconds=offset),
        ))
    async with pg.acquire() as conn:
        await conn.copy_records_to_table(
            "transactions",
            columns=["idempotency_key", "txn_id", "user_id", "amount", "currency",
                     "merchant", "merchant_category", "lat", "lon", "event_ts"],
            records=records,
        )
    print(f"[seed] done; ~{existing + to_add} bench rows total")


async def run_bench(label, make_coro, n, concurrency):
    """Fire n feature ops with bounded concurrency; return throughput + p50/p99."""
    sem = asyncio.Semaphore(concurrency)
    lat: list[float] = []

    async def one():
        async with sem:
            t0 = time.perf_counter()
            await make_coro()
            lat.append(time.perf_counter() - t0)

    t0 = time.perf_counter()
    await asyncio.gather(*(one() for _ in range(n)))
    elapsed = time.perf_counter() - t0
    lat.sort()
    pct = lambda q: lat[min(len(lat) - 1, int(len(lat) * q))] * 1000
    return {"label": label, "ops": n / elapsed, "p50": pct(0.50), "p99": pct(0.99)}


def rand_args() -> dict:
    return dict(
        user_id=random.choice(USERS), amount=random.uniform(1, 5000),
        lat=random.uniform(-90, 90), lon=random.uniform(-180, 180),
        ts_ms=int(time.time() * 1000), category=random.choice(CATS),
    )


async def main() -> None:
    pg = await asyncpg.create_pool(dsn=settings.database_url, min_size=4, max_size=40)
    redis = aioredis.from_url(settings.redis_url, decode_responses=True)
    await seed(pg)

    rstore = RedisFeatureStore(redis)
    pstore = PostgresFeatureStore(pg)

    # Redis write path (the real per-transaction op) — also warms the store.
    write = await run_bench(
        "redis update_and_get (write)", lambda: rstore.update_and_get(member=uuid4().hex, **rand_args()),
        WARMUP_OPS, CONCURRENCY,
    )
    # Apples-to-apples READ comparison: same operation, two backends.
    redis_read = await run_bench("redis get_features (read)", lambda: rstore.get_features(**rand_args()), BENCH_OPS, CONCURRENCY)
    pg_read = await run_bench("postgres get_features (read)", lambda: pstore.get_features(**rand_args()), BENCH_OPS, CONCURRENCY)

    lines = [
        f"Feature store A/B — {BENCH_OPS} ops, concurrency {CONCURRENCY}, ~{TARGET_ROWS} seeded rows",
        f"{'operation':32s} {'ops/sec':>12s} {'p50 ms':>10s} {'p99 ms':>10s}",
        "-" * 68,
    ]
    for r in (write, redis_read, pg_read):
        lines.append(f"{r['label']:32s} {r['ops']:12.0f} {r['p50']:10.2f} {r['p99']:10.2f}")
    speedup = redis_read["ops"] / pg_read["ops"] if pg_read["ops"] else 0.0
    lines.append("-" * 68)
    lines.append(
        f"=> Redis reads are {speedup:.1f}x the throughput of naive Postgres reads "
        f"(p99 {pg_read['p99']:.1f}ms -> {redis_read['p99']:.1f}ms)."
    )
    text = "\n".join(lines)
    print("\n" + text)
    os.makedirs("loadtest/results", exist_ok=True)
    with open("loadtest/results/feature_bench.txt", "w", encoding="utf-8") as f:
        f.write(text + "\n")

    await redis.aclose()
    await pg.close()


if __name__ == "__main__":
    asyncio.run(main())
