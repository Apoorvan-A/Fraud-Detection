"""Train the Layer 2 Isolation Forest on SIMULATED transactions.

We have no labelled fraud, so we synthesise a realistic population (~95% normal, ~5%
anomalous) of feature snapshots, featurize them with the SAME function the scorer uses,
and fit an Isolation Forest. We also capture the p50/p99 of the raw anomaly score on the
training set so the scorer can map raw scores onto a stable 0-100 scale.

Run:  python -m ml.train
Output: ml/model/iforest.joblib  (gitignored; regenerate any time)

This is trained on simulated data on purpose — the project's value is the *architecture*
(unsupervised model, consulted only on borderline cases, graceful fallback). In
production you'd retrain on real transactions and, once you have analyst outcomes, likely
move to a supervised model.
"""

import math
import os
import random
from datetime import datetime, timezone

import joblib
import numpy as np
from sklearn.ensemble import IsolationForest

from app.config import settings
from app.features.base import FeatureSnapshot
from app.scoring.ml import FEATURES, featurize

N_SAMPLES = 20_000
ANOMALY_RATE = 0.05
SEED = 42


def _gen_snapshot(anomaly: bool) -> FeatureSnapshot:
    # Random hour so the 'hour' feature carries variance.
    hour = random.randint(0, 23)
    now_ms = int(datetime.now(timezone.utc).replace(hour=hour, minute=0).timestamp() * 1000)
    if not anomaly:
        amount = random.lognormvariate(math.log(80), 0.6)        # typical small spend
        velocity = random.choices([1, 2, 3], [0.6, 0.3, 0.1])[0]
        avg = amount * random.uniform(0.7, 1.4)                  # near the user's norm
        prev_lat, prev_lon = random.uniform(-60, 60), random.uniform(-150, 150)
        cur_lat, cur_lon = prev_lat + random.uniform(-0.5, 0.5), prev_lon + random.uniform(-0.5, 0.5)
        dt_s = random.uniform(600, 86_400)                       # >= 10 min apart (plausible)
        is_new = random.random() < 0.05
    else:
        # An anomaly exhibits one or more extreme dimensions.
        amount = random.lognormvariate(math.log(3000), 0.8)      # large amount
        velocity = random.choice([15, 25, 40])                   # burst
        avg = amount / random.uniform(8, 30)                     # huge vs the user's norm
        prev_lat, prev_lon = random.uniform(-60, 60), random.uniform(-150, 150)
        cur_lat, cur_lon = prev_lat + random.uniform(20, 80), prev_lon + random.uniform(20, 120)  # big jump
        dt_s = random.uniform(60, 600)                           # in a short time
        is_new = random.random() < 0.7
    return FeatureSnapshot(
        user_id="sim", velocity_10m=velocity, avg_amount=avg, total_count=50,
        is_new_category=is_new, prev_lat=prev_lat, prev_lon=prev_lon,
        prev_ts_ms=now_ms - int(dt_s * 1000), current_amount=amount,
        current_lat=cur_lat, current_lon=cur_lon, current_ts_ms=now_ms,
    )


def main() -> None:
    random.seed(SEED)
    np.random.seed(SEED)

    snaps = [_gen_snapshot(random.random() < ANOMALY_RATE) for _ in range(N_SAMPLES)]
    X = np.array([featurize(s) for s in snaps], dtype=float)

    # contamination tells the model the expected anomaly fraction; n_jobs=-1 uses all cores.
    model = IsolationForest(n_estimators=200, contamination=ANOMALY_RATE, random_state=SEED, n_jobs=-1)
    model.fit(X)

    raw = -model.score_samples(X)                # higher = more anomalous
    p50, p99 = float(np.percentile(raw, 50)), float(np.percentile(raw, 99))

    os.makedirs(os.path.dirname(settings.ml_model_path), exist_ok=True)
    joblib.dump({"model": model, "p50": p50, "p99": p99, "features": FEATURES, "version": 1},
                settings.ml_model_path)
    print(f"[train] {N_SAMPLES} samples, anomaly_rate={ANOMALY_RATE}; "
          f"p50={p50:.4f} p99={p99:.4f}; saved -> {settings.ml_model_path}")


if __name__ == "__main__":
    main()
