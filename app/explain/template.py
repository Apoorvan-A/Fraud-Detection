"""A deterministic, no-LLM explainer.

Composes a readable explanation directly from the structured breakdown — no API call.
It serves three purposes: (1) the test double (deterministic, offline), (2) the
out-of-the-box fallback when no GEMINI_API_KEY is set, so the dashboard still shows
explanations and the full pipeline is demoable, and (3) proof that the Explainer seam is
real — swapping providers is a one-line change.
"""

from app.explain.base import Explainer


class TemplateExplainer(Explainer):
    async def explain(self, breakdown: dict) -> str:
        rules = breakdown.get("rules", [])
        reasons = "; ".join(r.get("reason", "") for r in rules if r.get("reason")) or "anomalous activity"
        ml = breakdown.get("ml_score")
        ml_note = f" An ML anomaly check scored it {round(ml)}/100." if ml is not None else ""
        return f"Flagged at risk {breakdown.get('score')}/100 because {reasons}.{ml_note}"
