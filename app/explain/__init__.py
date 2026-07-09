"""LLM explainability. A flagged transaction's STRUCTURED breakdown (fired
rules + magnitudes) is turned into a plain-English explanation by a swappable Explainer
(Gemini, or a no-LLM template fallback), asynchronously and off the scoring hot path.
The explanation NEVER affects the decision."""
