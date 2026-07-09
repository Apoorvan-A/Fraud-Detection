"""Layer 2: Isolation Forest anomaly scorer.

Isolation Forest is an UNSUPERVISED outlier detector: it isolates points that are easy
to separate from the rest (anomalies need fewer random splits). That fits fraud here —
we have lots of (mostly normal) transactions but no reliable fraud labels, so we learn
"what normal looks like" and score how far a transaction sits from it. Alternatives
considered: a supervised classifier, one-class SVM, an autoencoder.

The SAME `featurize()` is used at training and at scoring, so the model always sees the
features it was trained on. The model is loaded lazily and, if it's missing or broken,
scoring returns None — the caller (scorer.py) then falls back to the rules-only decision.
That graceful degradation is deliberate: the ML layer is an enhancement, never a hard
dependency.
"""

import math
from datetime import datetime, timezone

import joblib
import numpy as np

from app.config import settings
from app.features.base import FeatureSnapshot
from app.scoring.rules import _haversine_km

# Feature order is part of the model contract — train and score must agree.
FEATURES = ["log_amount", "velocity_10m", "amount_to_avg", "distance_km", "speed_kmh", "hour", "is_new_category"]


def featurize(s: FeatureSnapshot) -> list[float]:
    """Turn a FeatureSnapshot into the numeric vector the model consumes."""
    amount_to_avg = s.current_amount / s.avg_amount if s.avg_amount > 0 else 1.0
    if s.prev_lat is not None and s.prev_ts_ms is not None:
        dist = _haversine_km(s.prev_lat, s.prev_lon, s.current_lat, s.current_lon)
        dt_h = max((s.current_ts_ms - s.prev_ts_ms) / 3_600_000.0, 1 / 3600.0)
        speed = dist / dt_h
    else:
        dist, speed = 0.0, 0.0
    hour = datetime.fromtimestamp(s.current_ts_ms / 1000, tz=timezone.utc).hour
    return [
        math.log1p(s.current_amount),   # log scale: amounts span orders of magnitude
        float(s.velocity_10m),
        amount_to_avg,
        dist,
        speed,
        float(hour),
        1.0 if s.is_new_category else 0.0,
    ]


# Module-level cache with a sentinel so we attempt the load exactly once (and tests can
# reset it). "UNSET" = not tried yet; None = tried and unavailable.
_MODEL = "UNSET"


def _load():
    global _MODEL
    if _MODEL == "UNSET":
        try:
            _MODEL = joblib.load(settings.ml_model_path)
        except Exception:
            _MODEL = None  # missing/corrupt model => ML disabled, rules still decide
    return _MODEL


def reset_model_cache() -> None:
    """Force the next call to reload (used by tests / after retraining)."""
    global _MODEL
    _MODEL = "UNSET"


def ml_anomaly_score(s: FeatureSnapshot) -> float | None:
    """Return a 0-100 anomaly score (higher = more anomalous), or None if no model.

    sklearn's score_samples is higher-for-normal, so we negate it. We then map the raw
    anomaly value onto 0-100 using the p50/p99 captured at training time: a median-normal
    txn -> ~0, a 99th-percentile-anomalous txn -> ~100, clipped.
    """
    bundle = _load()
    if bundle is None:
        return None
    x = np.array([featurize(s)], dtype=float)
    raw = -float(bundle["model"].score_samples(x)[0])
    p50, p99 = bundle["p50"], bundle["p99"]
    if p99 <= p50:
        return 0.0
    return float(max(0.0, min(100.0, (raw - p50) / (p99 - p50) * 100.0)))
