"""The Explainer interface — the swappability seam (so the provider is pluggable).

One method: take a flagged transaction's structured breakdown, return a short
plain-English explanation. Implementations must NEVER change the decision — they only
describe a decision the rules + ML already made. The provider (Gemini, template, …)
lives behind this so the pipeline doesn't know or care which LLM is used, and tests can
inject a fake.
"""

from abc import ABC, abstractmethod


class Explainer(ABC):
    @abstractmethod
    async def explain(self, breakdown: dict) -> str:
        """Return a 2-3 sentence explanation of why `breakdown` was flagged.

        `breakdown` is the STRUCTURED signal set (fired rules + magnitudes + a few
        features), not the raw transaction JSON — constraint (d).
        """
