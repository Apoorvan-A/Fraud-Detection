"""Two-layer scoring: Layer 1 deterministic rules (rules.py) and Layer 2 ML
(ml.py), orchestrated by scorer.py. Rules run first and on every transaction;
the ML model is consulted only for borderline rule scores."""
