"""Orchestrates the two-layer score.

Layer 1 (rules) runs on every transaction and produces a 0-100 combined score. The
score lands in one of three bands:
  - clear      (< borderline_low)        -> not flagged, ML not needed
  - borderline ([low, high])             -> rules are uncertain -> consult Layer 2 ML
  - flagged    (> borderline_high)       -> flagged by rules alone

Layer 2 (Isolation Forest) is invoked ONLY for the borderline
band — that's the cost-control point: the cheap deterministic rules handle the clear-cut
majority, and the model is spent only where the rules can't decide.
"""

from dataclasses import dataclass

from app.config import settings
from app.features.base import FeatureSnapshot
from app.scoring.ml import ml_anomaly_score
from app.scoring.rules import ALL_RULES, RuleResult


@dataclass
class ScoreResult:
    score: int                       # combined 0-100
    flagged: bool
    band: str                        # "clear" | "borderline" | "flagged"
    rules: list[RuleResult]
    ml_score: float | None = None    # set by Layer 2 when consulted

    @property
    def fired(self) -> list[RuleResult]:
        return [r for r in self.rules if r.fired]

    def rules_json(self) -> list[dict]:
        """Structured breakdown of the fired rules — persisted to Postgres and
        handed to the LLM explainer. Only fired rules, with their magnitudes."""
        return [
            {"name": r.name, "score": round(r.score, 1), "reason": r.reason, "detail": r.detail}
            for r in self.fired
        ]


def score_transaction(snapshot: FeatureSnapshot) -> ScoreResult:
    cfg = settings
    results = [rule(snapshot, cfg) for rule in ALL_RULES]

    # Weighted combination, capped at 100. Weights let a single critical rule (geo)
    # flag on its own while softer signals (new category) only matter in combination.
    weights = {
        "velocity": cfg.w_velocity,
        "amount_spike": cfg.w_amount_spike,
        "geo_impossible": cfg.w_geo,
        "new_category": cfg.w_new_category,
    }
    total = min(100.0, sum(weights[r.name] * r.score for r in results))
    score = int(round(total))

    if score > cfg.borderline_high:
        band = "flagged"
    elif score >= cfg.borderline_low:
        band = "borderline"
    else:
        band = "clear"

    flagged = score >= cfg.flag_threshold
    result = ScoreResult(score=score, flagged=flagged, band=band, rules=results)

    # --- Layer 2: consult the ML model ONLY for borderline scores -----------------
    # This is the cost-control point: clear and clearly-fraudulent transactions are
    # decided by the cheap rules; the model is spent only where the rules are unsure.
    # Graceful fallback: ml_anomaly_score returns None if the model is unavailable, so
    # the rules-only decision stands — the ML layer is an enhancement, never a hard dep.
    if band == "borderline" and cfg.ml_enabled:
        ml = ml_anomaly_score(snapshot)
        if ml is not None:
            w = cfg.ml_blend_weight
            result.ml_score = ml
            result.score = int(round((1 - w) * score + w * ml))
            result.flagged = result.score >= cfg.flag_threshold
    return result
