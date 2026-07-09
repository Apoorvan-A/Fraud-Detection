"""Redis feature store: per-user state across three keys, updated atomically.

Per user we keep:
  feat:h:{user}  HASH  — running aggregates: amount_sum, amount_cnt, count_total,
                          last_lat, last_lon, last_ts, last_amount
  feat:z:{user}  ZSET  — a sliding 10-min velocity window: member=unique id,
                          score=event time (ms). ZCARD after trimming = txn count.
  feat:c:{user}  SET   — the set of merchant categories the user has been seen in.

WHY THREE STRUCTURES, NOT ONE HASH:
A plain HINCRBY counter can't express a *rolling 10-minute* count — it has no notion
of time, so it would only ever grow and never "forget" old transactions. The correct
primitive for a time window is a sorted set keyed by timestamp (ZADD to insert,
ZREMRANGEBYSCORE to expire, ZCARD/ZCOUNT to count). "Seen categories" is a set
membership question, so a SET (SADD/SISMEMBER) is the natural primitive. The hash is
right for the monotonic aggregates. Using the correct structure per feature — and
documenting why — is the defensible choice.

WHY A LUA SCRIPT:
The update touches all three keys AND reads the prior state (for the avg/geo/new-cat
features). Redis runs a script atomically (single-threaded execution), so concurrent
workers processing two transactions for the SAME user cannot interleave — each update
is serialised and each scorer sees a consistent snapshot. It's also ONE round trip
instead of ~8, which matters on the hot path.
"""

from app.config import settings
from app.features.base import FeatureSnapshot, FeatureStore

# KEYS: [hash, zset, set]
# ARGV: [now_ms, window_ms, amount, lat, lon, category, member, ttl_seconds]
_LUA_UPDATE = """
local hash = KEYS[1]
-- 1) Read PRIOR state (before we mutate) for avg/geo/new-category features.
local prior_sum = tonumber(redis.call('HGET', hash, 'amount_sum') or '0')
local prior_cnt = tonumber(redis.call('HGET', hash, 'amount_cnt') or '0')
local prev_lat  = redis.call('HGET', hash, 'last_lat')
local prev_lon  = redis.call('HGET', hash, 'last_lon')
local prev_ts   = redis.call('HGET', hash, 'last_ts')
local prior_avg = 0
if prior_cnt > 0 then prior_avg = prior_sum / prior_cnt end

-- 2) Velocity: add this txn to the window, drop entries older than the window, count.
redis.call('ZADD', KEYS[2], ARGV[1], ARGV[7])
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', tonumber(ARGV[1]) - tonumber(ARGV[2]))
local vel = redis.call('ZCARD', KEYS[2])

-- 3) Categories: SADD returns 1 if this category is NEW for the user.
local is_new_cat = redis.call('SADD', KEYS[3], ARGV[6])

-- 4) Fold the txn into the aggregates and remember it as the latest.
redis.call('HINCRBYFLOAT', hash, 'amount_sum', ARGV[3])
redis.call('HINCRBY', hash, 'amount_cnt', 1)
local total = redis.call('HINCRBY', hash, 'count_total', 1)
redis.call('HSET', hash, 'last_lat', ARGV[4], 'last_lon', ARGV[5], 'last_ts', ARGV[1], 'last_amount', ARGV[3])

-- 5) TTL so idle users' keys expire (bounds memory; refreshed on each txn).
local ttl = tonumber(ARGV[8])
if ttl > 0 then
  redis.call('EXPIRE', hash, ttl)
  redis.call('EXPIRE', KEYS[2], ttl)
  redis.call('EXPIRE', KEYS[3], ttl)
end

-- Floats are returned as STRINGS (Redis truncates Lua numbers to integers).
return {vel, tostring(prior_avg), tostring(prev_lat or ''), tostring(prev_lon or ''),
        tostring(prev_ts or ''), is_new_cat, total}
"""


class RedisFeatureStore(FeatureStore):
    def __init__(self, redis):
        self.redis = redis
        self.window_ms = settings.velocity_window_seconds * 1000
        self.ttl = settings.feature_ttl_seconds
        # register_script => Redis caches the script by SHA; calls use EVALSHA (the
        # script body is sent over the wire only once).
        self._update = redis.register_script(_LUA_UPDATE)

    @staticmethod
    def _keys(user_id: str) -> tuple[str, str, str]:
        return f"feat:h:{user_id}", f"feat:z:{user_id}", f"feat:c:{user_id}"

    async def update_and_get(self, *, user_id, amount, lat, lon, ts_ms, category, member) -> FeatureSnapshot:
        h, z, c = self._keys(user_id)
        vel, prior_avg, prev_lat, prev_lon, prev_ts, is_new, total = await self._update(
            keys=[h, z, c],
            args=[ts_ms, self.window_ms, amount, lat, lon, category, member, self.ttl],
        )
        return FeatureSnapshot(
            user_id=user_id,
            velocity_10m=int(vel),
            avg_amount=float(prior_avg),
            total_count=int(total),
            is_new_category=bool(int(is_new)),
            prev_lat=float(prev_lat) if prev_lat else None,
            prev_lon=float(prev_lon) if prev_lon else None,
            prev_ts_ms=int(prev_ts) if prev_ts else None,
            current_amount=float(amount), current_lat=float(lat),
            current_lon=float(lon), current_ts_ms=int(ts_ms),
        )

    async def get_features(self, *, user_id, amount, lat, lon, ts_ms, category) -> FeatureSnapshot:
        # Read-only snapshot in ONE round trip via a pipeline (no mutation).
        h, z, c = self._keys(user_id)
        pipe = self.redis.pipeline(transaction=False)
        pipe.hgetall(h)
        pipe.zcount(z, ts_ms - self.window_ms, ts_ms)
        pipe.sismember(c, category)
        hash_, vel, seen = await pipe.execute()
        cnt = int(hash_.get("amount_cnt", 0) or 0)
        avg = (float(hash_.get("amount_sum", 0) or 0) / cnt) if cnt else 0.0
        plat, plon, pts = hash_.get("last_lat"), hash_.get("last_lon"), hash_.get("last_ts")
        return FeatureSnapshot(
            user_id=user_id,
            velocity_10m=int(vel),
            avg_amount=avg,
            total_count=int(hash_.get("count_total", 0) or 0),
            is_new_category=not bool(seen),
            prev_lat=float(plat) if plat else None,
            prev_lon=float(plon) if plon else None,
            prev_ts_ms=int(pts) if pts else None,
            current_amount=float(amount), current_lat=float(lat),
            current_lon=float(lon), current_ts_ms=int(ts_ms),
        )
