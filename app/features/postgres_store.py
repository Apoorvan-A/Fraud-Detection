"""Naive Postgres feature store: recompute features with aggregate queries on every
call. There is no incremental state — the transactions table IS the state, so each
read re-aggregates the user's history.

This is the "Postgres-read-per-transaction" approach we want to beat. Its cost scales with how much data Postgres must scan per user; the Redis
store's cost is ~constant. The A/B benchmark measures
exactly this gap. It is kept behind the same interface so the comparison changes ONE
variable (the backend) and nothing else.
"""

from datetime import datetime, timedelta, timezone

from app.config import settings
from app.features.base import FeatureSnapshot, FeatureStore


class PostgresFeatureStore(FeatureStore):
    def __init__(self, pg):
        self.pg = pg
        self.window_s = settings.velocity_window_seconds

    async def update_and_get(self, *, user_id, amount, lat, lon, ts_ms, category, member) -> FeatureSnapshot:
        # No separate "update": the worker already INSERTed the transaction row, so the
        # features are simply re-derived from the table on read.
        return await self.get_features(
            user_id=user_id, amount=amount, lat=lat, lon=lon, ts_ms=ts_ms, category=category
        )

    async def get_features(self, *, user_id, amount, lat, lon, ts_ms, category) -> FeatureSnapshot:
        now = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
        # Compute the window cutoff in Python and pass plain timestamps — avoids an
        # asyncpg type-inference ambiguity (timestamptz vs interval) with make_interval.
        cutoff = now - timedelta(seconds=self.window_s)
        async with self.pg.acquire() as conn:
            # One pass over the user's rows: windowed velocity, prior average amount,
            # lifetime count, and whether this category was seen before. Boundaries use
            # event_ts < now for "prior" features and <= now for the velocity window, so
            # we don't count the current txn into its own history where that's wrong.
            agg = await conn.fetchrow(
                """
                SELECT
                    count(*) FILTER (WHERE event_ts > $2 AND event_ts <= $3) AS vel,
                    avg(amount) FILTER (WHERE event_ts < $3)                 AS avg_amount,
                    count(*)                                                 AS total,
                    bool_or(merchant_category = $4 AND event_ts < $3)        AS cat_seen
                FROM transactions
                WHERE user_id = $1
                """,
                user_id, cutoff, now, category,
            )
            # Second query for the previous location (most recent row strictly before).
            prev = await conn.fetchrow(
                """
                SELECT lat, lon, event_ts
                FROM transactions
                WHERE user_id = $1 AND event_ts < $2
                ORDER BY event_ts DESC
                LIMIT 1
                """,
                user_id, now,
            )
        return FeatureSnapshot(
            user_id=user_id,
            velocity_10m=int(agg["vel"] or 0),
            avg_amount=float(agg["avg_amount"]) if agg["avg_amount"] is not None else 0.0,
            total_count=int(agg["total"] or 0),
            is_new_category=not bool(agg["cat_seen"]),
            prev_lat=float(prev["lat"]) if prev else None,
            prev_lon=float(prev["lon"]) if prev else None,
            prev_ts_ms=int(prev["event_ts"].timestamp() * 1000) if prev else None,
            current_amount=float(amount), current_lat=float(lat),
            current_lon=float(lon), current_ts_ms=int(ts_ms),
        )
