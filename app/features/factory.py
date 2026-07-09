"""Pick the feature-store backend from config. The worker/scorer stay backend-agnostic
— flipping settings.feature_backend (redis|postgres) is the whole A/B switch."""

from app.config import settings
from app.features.base import FeatureStore
from app.features.postgres_store import PostgresFeatureStore
from app.features.redis_store import RedisFeatureStore

_store: FeatureStore | None = None


def get_feature_store(redis, pg) -> FeatureStore:
    # Cached singleton: build once per process (the Lua script is registered once).
    global _store
    if _store is None:
        if settings.feature_backend == "postgres":
            _store = PostgresFeatureStore(pg)
        else:
            _store = RedisFeatureStore(redis)
    return _store


def reset_feature_store() -> None:
    # Tests/benchmarks switch backends or recreate clients within a process; this lets
    # the next get_feature_store() rebind to the fresh client.
    global _store
    _store = None
