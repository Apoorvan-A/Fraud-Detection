"""Layer 1: the deterministic rule engine.

Four rules, each looking at one dimension of a transaction and emitting a 0-100
sub-score (how suspicious THIS dimension is), a human reason, and a `detail` dict of
the raw magnitudes. The `detail` is deliberately structured because the LLM
explains a flag from exactly this (fired rules + magnitudes), never from raw JSON.

Why rules at all (not pure ML): rules are deterministic, auditable, and instantly
explainable ("velocity 23 in 10 min, geo-impossible 4000 km/h") — which is what a fraud
analyst and a regulator need. They encode known fraud patterns with zero training data
and make the common, obvious cases cheap. The ML layer exists to catch the
*non-obvious* combinations the rules miss.
"""

import math
from dataclasses import dataclass


@dataclass
class RuleResult:
    name: str
    score: float        # 0-100 subscore for this dimension
    fired: bool         # did this rule contribute (score > 0)?
    reason: str         # human-readable, includes the magnitude
    detail: dict        # structured magnitudes — consumed by the LLM explainer


def _haversine_km(lat1, lon1, lat2, lon2) -> float:
    """Great-circle distance in km between two lat/lon points."""
    r = 6371.0  # Earth radius, km
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlam / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _ramp(value, floor, ceiling) -> float:
    """Linear 0->100 ramp: 0 at/below floor, 100 at/above ceiling, linear between.
    Used by several rules so 'how suspicious' scales smoothly with the magnitude."""
    if value <= floor:
        return 0.0
    if value >= ceiling:
        return 100.0
    return (value - floor) / (ceiling - floor) * 100.0


def rule_velocity(s, cfg) -> RuleResult:
    """Too many transactions in a short window — classic card-testing / takeover signal."""
    v = s.velocity_10m
    score = _ramp(v, cfg.velocity_floor, cfg.velocity_ceiling)
    return RuleResult(
        "velocity", score, score > 0,
        f"{v} transactions in the last 10 min",
        {"velocity_10m": v, "floor": cfg.velocity_floor, "ceiling": cfg.velocity_ceiling},
    )


def rule_amount_spike(s, cfg) -> RuleResult:
    """Transaction far larger than the user's normal spend."""
    if s.total_count < cfg.min_history_for_amount or s.avg_amount <= 0:
        # Not enough history to know what's "normal" — don't fire on new users.
        return RuleResult("amount_spike", 0.0, False, "insufficient history for an amount baseline",
                          {"total_count": s.total_count})
    ratio = s.current_amount / s.avg_amount
    score = _ramp(ratio, cfg.amount_spike_multiple, cfg.amount_spike_ceiling)
    return RuleResult(
        "amount_spike", score, score > 0,
        f"amount {s.current_amount:.2f} is {ratio:.1f}x the user's average {s.avg_amount:.2f}",
        {"amount": round(s.current_amount, 2), "avg_amount": round(s.avg_amount, 2), "ratio": round(ratio, 2)},
    )


def rule_geo_impossible(s, cfg) -> RuleResult:
    """Two transactions whose locations are too far apart for the time between them —
    implied travel speed exceeds anything physically plausible."""
    if s.prev_lat is None or s.prev_lon is None or s.prev_ts_ms is None:
        return RuleResult("geo_impossible", 0.0, False, "no previous location to compare", {})
    dist_km = _haversine_km(s.prev_lat, s.prev_lon, s.current_lat, s.current_lon)
    # Floor Δt at 1 second so near-simultaneous far-apart txns register as very fast
    # (and we never divide by zero) without false-flagging normal out-of-order jitter.
    dt_hours = max((s.current_ts_ms - s.prev_ts_ms) / 3_600_000.0, 1 / 3600.0)
    speed = dist_km / dt_hours
    score = _ramp(speed, cfg.geo_max_kmh, cfg.geo_ceiling_kmh)
    return RuleResult(
        "geo_impossible", score, score > 0,
        f"implied {dist_km:.0f} km in {dt_hours * 60:.0f} min -> {speed:.0f} km/h",
        {"distance_km": round(dist_km, 1), "minutes": round(dt_hours * 60, 1), "speed_kmh": round(speed, 1)},
    )


def rule_new_category(s, cfg) -> RuleResult:
    """First time this (established) user transacts in a merchant category. Weak on its
    own — weighted low — but a useful corroborating signal."""
    if s.is_new_category and s.total_count >= cfg.new_category_min_history:
        return RuleResult("new_category", 100.0, True,
                          "first transaction in this merchant category for an established user",
                          {"total_count": s.total_count})
    return RuleResult("new_category", 0.0, False, "category already seen, or user too new", {})


# Order is irrelevant to the score (weights live in settings); listed by signal strength.
ALL_RULES = [rule_velocity, rule_amount_spike, rule_geo_impossible, rule_new_category]
