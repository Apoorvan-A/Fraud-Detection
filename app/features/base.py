"""Feature store interface + the snapshot the scorer consumes.

Both backends (Redis, Postgres) implement FeatureStore, so the worker and the scorer
don't know or care which is in use — selected by settings.feature_backend. This clean
seam is what lets us swap O(1) Redis for naive Postgres and measure the difference
with everything else held constant.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass
class FeatureSnapshot:
    """Per-user behavioural features for ONE transaction, shaped for the rule engine.

    'prev_*' describe the user's state BEFORE this transaction (needed by the
    geo-impossibility and new-category rules); aggregates include the current
    transaction where that's the natural meaning (velocity). The current txn is echoed
    back so the scorer has everything it needs in a single object.
    """

    user_id: str
    velocity_10m: int          # this user's txn count in the rolling window (incl. current)
    avg_amount: float          # user's PRIOR average amount (0.0 if no history) — amount-spike
    total_count: int           # lifetime txn count
    is_new_category: bool      # is this merchant_category new for the user?
    prev_lat: float | None     # previous txn location — for geo-impossibility
    prev_lon: float | None
    prev_ts_ms: int | None     # previous txn time (ms) — speed = distance / Δtime
    current_amount: float
    current_lat: float
    current_lon: float
    current_ts_ms: int


class FeatureStore(ABC):
    """Two operations: the live mutating update (worker hot path) and a read-only
    snapshot (used by the A/B benchmark to compare read cost fairly)."""

    @abstractmethod
    async def update_and_get(
        self, *, user_id: str, amount: float, lat: float, lon: float,
        ts_ms: int, category: str, member: str,
    ) -> FeatureSnapshot:
        """Atomically fold this transaction into the user's features and return the
        resulting snapshot. `member` is a unique id for the velocity window entry."""

    @abstractmethod
    async def get_features(
        self, *, user_id: str, amount: float, lat: float, lon: float,
        ts_ms: int, category: str,
    ) -> FeatureSnapshot:
        """Read the user's current features WITHOUT mutating (benchmark/read path)."""
