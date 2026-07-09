"""Pure transaction-generation logic (no network) — kept separate from the runner so it
can be unit-tested.

Each simulated user has a stable "normal": a home location, a typical spend, and a small
set of usual categories. Normal transactions stay close to that profile; anomalies are
deliberate deviations matching what the rules/ML look for (amount spike, geo jump, new
category, velocity burst). That realism is what makes flags meaningful in the demo.
"""

import math
import random
from dataclasses import dataclass

from faker import Faker

# Categories a normal user shops in vs. categories that read as out-of-pattern.
NORMAL_CATEGORIES = ["grocery", "dining", "fuel", "online", "pharmacy", "transport", "utilities"]
RARE_CATEGORIES = ["jewelry", "electronics", "travel", "gambling", "crypto", "luxury"]

# "velocity" isn't a single-payload anomaly — the runner produces it as a rapid BURST of
# otherwise-normal transactions. The other three are single anomalous payloads.
ANOMALY_TYPES = ["amount", "geo", "category", "velocity"]


@dataclass
class SimUser:
    user_id: str
    home_lat: float
    home_lon: float
    typical_amount: float
    categories: list[str]


def build_users(n: int, rng: random.Random, prefix: str = "user-") -> list[SimUser]:
    return [
        SimUser(
            user_id=f"{prefix}{i:04d}",
            home_lat=rng.uniform(-60, 60),
            home_lon=rng.uniform(-150, 150),
            typical_amount=rng.uniform(20, 300),
            categories=rng.sample(NORMAL_CATEGORIES, k=rng.randint(2, 4)),
        )
        for i in range(n)
    ]


def _wrap_lon(lon: float) -> float:
    return ((lon + 180) % 360) - 180  # keep longitude in [-180, 180)


def _clamp_lat(lat: float) -> float:
    return max(-90.0, min(90.0, lat))


def _normal_amount(user: SimUser, rng: random.Random) -> float:
    # Lognormal around the user's typical spend => realistic right-skewed amounts.
    return max(1.0, rng.lognormvariate(math.log(user.typical_amount), 0.4))


def _near_home(user: SimUser, rng: random.Random) -> tuple[float, float]:
    # Small jitter (~100 m). It must be tiny relative to the simulator's COMPRESSED
    # time: txns for a user can be a second or two apart here, so a big jitter would
    # imply impossible speeds and spuriously trip the geo rule on normal traffic.
    return _clamp_lat(user.home_lat + rng.uniform(-0.001, 0.001)), _wrap_lon(user.home_lon + rng.uniform(-0.001, 0.001))


def choose_anomaly(rng: random.Random, rate: float) -> str | None:
    """Per-decision coin flip: return an anomaly type with probability `rate`, else None."""
    return rng.choice(ANOMALY_TYPES) if rng.random() < rate else None


def make_transaction(user: SimUser, fake: Faker, rng: random.Random, anomaly: str | None,
                     ts_iso: str, fixed_location: bool = False) -> dict:
    """Build ONE transaction payload. `anomaly` is None (normal) or one of amount/geo/
    category (velocity is handled by the runner sending many of these rapidly).
    `fixed_location` pins the txn to the user's exact home — used for velocity bursts so a
    burst (txns milliseconds apart) doesn't also look like impossible travel."""
    if anomaly == "amount":
        amount = user.typical_amount * rng.uniform(8, 30)   # far above the user's norm
        lat, lon = _near_home(user, rng)
        category = rng.choice(user.categories)
    elif anomaly == "geo":
        # A location implausibly far from home (the geo-impossibility signal).
        lat = _clamp_lat(user.home_lat + rng.choice([-1, 1]) * rng.uniform(40, 80))
        lon = _wrap_lon(user.home_lon + rng.choice([-1, 1]) * rng.uniform(40, 120))
        amount = _normal_amount(user, rng)
        category = rng.choice(user.categories)
    elif anomaly == "category":
        amount = _normal_amount(user, rng)
        lat, lon = _near_home(user, rng)
        category = rng.choice(RARE_CATEGORIES)              # a category outside their norm
    else:  # normal
        amount = _normal_amount(user, rng)
        lat, lon = (user.home_lat, user.home_lon) if fixed_location else _near_home(user, rng)
        category = rng.choice(user.categories)

    return {
        "txn_id": str(fake.uuid4()),
        "user_id": user.user_id,
        "amount": round(amount, 2),
        "currency": "USD",
        "merchant": fake.company()[:128],
        "merchant_category": category,
        "lat": round(lat, 5),
        "lon": round(lon, 5),
        "event_ts": ts_iso,
    }
