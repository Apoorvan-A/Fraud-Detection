"""Simulator generator tests: the anomaly rate is honoured, every generated payload is
valid against the API schema, and a geo anomaly really is far from home."""

import random
from datetime import datetime, timezone

from faker import Faker

from app.schemas import TransactionIn
from app.scoring.rules import _haversine_km
from simulator.generator import build_users, choose_anomaly, make_transaction


def test_anomaly_rate_is_approximately_honoured():
    rng = random.Random(123)
    n, rate = 20_000, 0.05
    anomalies = sum(1 for _ in range(n) if choose_anomaly(rng, rate) is not None)
    assert 0.04 < anomalies / n < 0.06  # ~5%


def test_all_payloads_validate_against_the_api_schema():
    rng = random.Random(1)
    fake = Faker()
    Faker.seed(1)
    users = build_users(5, rng)
    now = datetime.now(timezone.utc).isoformat()
    for anomaly in (None, "amount", "geo", "category"):
        for u in users:
            payload = make_transaction(u, fake, rng, anomaly, now)
            TransactionIn(**payload)  # raises if amount/coords/currency/etc. are invalid


def test_geo_anomaly_is_far_from_home():
    rng = random.Random(2)
    fake = Faker()
    u = build_users(1, rng)[0]
    p = make_transaction(u, fake, rng, "geo", datetime.now(timezone.utc).isoformat())
    assert _haversine_km(u.home_lat, u.home_lon, p["lat"], p["lon"]) > 1000  # implausibly far
