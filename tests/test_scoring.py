"""Layer 1 rule-engine tests. Pure functions over a FeatureSnapshot, so no DB/Redis —
they pin the behaviour of each rule and the combined score/flag decision."""

from app.features.base import FeatureSnapshot
from app.scoring.scorer import score_transaction

NOW = 1_700_000_000_000  # fixed ms timestamp


def snap(**kw) -> FeatureSnapshot:
    """A benign baseline transaction; override fields to exercise a specific rule."""
    base = dict(
        user_id="u", velocity_10m=1, avg_amount=100.0, total_count=50,
        is_new_category=False, prev_lat=10.0, prev_lon=20.0, prev_ts_ms=NOW - 3_600_000,
        current_amount=100.0, current_lat=10.0, current_lon=20.0, current_ts_ms=NOW,
    )
    base.update(kw)
    return FeatureSnapshot(**base)


def _fired(result) -> set[str]:
    return {r.name for r in result.fired}


def test_clear_transaction_not_flagged():
    r = score_transaction(snap())
    assert r.score == 0
    assert r.flagged is False
    assert r.band == "clear"
    assert _fired(r) == set()


def test_velocity_rule_fires_and_flags():
    r = score_transaction(snap(velocity_10m=20))  # at/above ceiling -> subscore 100
    assert "velocity" in _fired(r)
    assert r.flagged is True


def test_amount_spike_fires():
    r = score_transaction(snap(current_amount=2000.0, avg_amount=100.0, total_count=50))  # 20x
    assert "amount_spike" in _fired(r)
    assert r.flagged is True


def test_amount_spike_silent_without_history():
    # New user (little history) -> we can't trust an "average", so the rule must not fire.
    r = score_transaction(snap(current_amount=5000.0, avg_amount=0.0, total_count=1))
    assert "amount_spike" not in _fired(r)


def test_geo_impossible_fires_and_flags():
    # ~7000 km apart in 1 minute -> absurd implied speed.
    r = score_transaction(snap(
        prev_lat=0.0, prev_lon=0.0, current_lat=50.0, current_lon=50.0,
        prev_ts_ms=NOW - 60_000, current_ts_ms=NOW,
    ))
    assert "geo_impossible" in _fired(r)
    assert r.flagged is True  # geo weight is 1.0, so it flags on its own


def test_new_category_alone_is_borderline_not_flagged():
    # New category fires (weight 0.4 -> 40 points): suspicious enough to escalate to ML,
    # but NOT enough to flag on its own. This is the borderline band.
    r = score_transaction(snap(is_new_category=True, total_count=50))
    assert _fired(r) == {"new_category"}
    assert r.flagged is False
    assert r.band == "borderline"


def test_combined_signals_flag():
    # Moderate velocity + a sizeable amount spike: neither maxed, but together they cross.
    r = score_transaction(snap(velocity_10m=15, current_amount=1000.0, avg_amount=100.0))
    assert {"velocity", "amount_spike"}.issubset(_fired(r))
    assert r.flagged is True
