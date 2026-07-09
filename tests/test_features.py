"""Feature-store correctness (Redis backend): the Lua update must track the velocity
window, the new-category flag, the prior average, and the previous location correctly —
these are the inputs the rule engine trusts."""

import time
from uuid import uuid4

from app.features.redis_store import RedisFeatureStore


async def test_redis_feature_update_tracks_state(backends):
    pg, redis = backends
    store = RedisFeatureStore(redis)
    u = f"test-feat-{uuid4().hex}"
    now = int(time.time() * 1000)

    # 1st txn for this user, category 'grocery'
    s1 = await store.update_and_get(
        user_id=u, amount=100.0, lat=10.0, lon=20.0, ts_ms=now, category="grocery", member="m1"
    )
    assert s1.velocity_10m == 1
    assert s1.is_new_category is True       # never seen 'grocery' before
    assert s1.total_count == 1
    assert s1.prev_lat is None              # no prior location
    assert s1.avg_amount == 0.0            # no prior history

    # 2nd txn, same category, 1s later, different location
    s2 = await store.update_and_get(
        user_id=u, amount=200.0, lat=11.0, lon=21.0, ts_ms=now + 1000, category="grocery", member="m2"
    )
    assert s2.velocity_10m == 2             # both inside the 10-min window
    assert s2.is_new_category is False      # 'grocery' now seen
    assert s2.prev_lat == 10.0             # previous location = the 1st txn
    assert abs(s2.avg_amount - 100.0) < 1e-6  # prior avg = just the 1st txn (100)

    # 3rd txn, a NEW category
    s3 = await store.update_and_get(
        user_id=u, amount=50.0, lat=11.0, lon=21.0, ts_ms=now + 2000, category="travel", member="m3"
    )
    assert s3.is_new_category is True
    assert s3.velocity_10m == 3
    assert s3.total_count == 3
