"""Layer 2 (Isolation Forest) tests: featurization shape, that the model ranks an
obvious anomaly above a normal transaction, and — crucially — that scoring degrades
gracefully to None when the model file is missing (so the pipeline never hard-depends
on the ML layer)."""

import time

import pytest

from app.config import settings
from app.features.base import FeatureSnapshot
from app.scoring.ml import FEATURES, featurize, ml_anomaly_score, reset_model_cache

NOW = int(time.time() * 1000)


def snap(**kw) -> FeatureSnapshot:
    base = dict(
        user_id="u", velocity_10m=1, avg_amount=80.0, total_count=50,
        is_new_category=False, prev_lat=12.0, prev_lon=77.0, prev_ts_ms=NOW - 86_400_000,
        current_amount=75.0, current_lat=12.1, current_lon=77.1, current_ts_ms=NOW,
    )
    base.update(kw)
    return FeatureSnapshot(**base)


def test_featurize_shape():
    assert len(featurize(snap())) == len(FEATURES)


def test_model_ranks_anomaly_above_normal():
    reset_model_cache()
    normal = snap()
    anomaly = snap(
        velocity_10m=40, current_amount=8000.0, avg_amount=80.0,
        prev_lat=0.0, prev_lon=0.0, current_lat=60.0, current_lon=100.0, prev_ts_ms=NOW - 120_000,
    )
    sn, sa = ml_anomaly_score(normal), ml_anomaly_score(anomaly)
    if sn is None or sa is None:
        pytest.skip("model not trained (run `python -m ml.train`)")
    assert sa > sn  # the obvious anomaly scores higher


def test_graceful_fallback_when_model_missing():
    orig = settings.ml_model_path
    settings.ml_model_path = "ml/model/__does_not_exist__.joblib"
    reset_model_cache()
    try:
        assert ml_anomaly_score(snap()) is None  # no model => None, not a crash
    finally:
        settings.ml_model_path = orig
        reset_model_cache()
