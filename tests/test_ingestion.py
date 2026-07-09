"""Ingestion API tests — the guarantees the endpoint must make:
authentication, input validation, and idempotency. For the streaming
architecture: the API now ENQUEUES (202) instead of writing synchronously (201), and
idempotency is enforced by a Redis SETNX fast-path (with the DB constraint as the
durable backstop, exercised in test_pipeline.py)."""

from datetime import datetime, timezone

from app.config import settings
from app.redis_client import get_redis
from tests.conftest import get_token


def _valid_payload(user_id: str = "test-user-1") -> dict:
    return {
        "txn_id": "txn-abc-123",
        "user_id": user_id,
        "amount": 42.50,
        "currency": "USD",
        "merchant": "Acme Store",
        "merchant_category": "grocery",
        "lat": 12.97,
        "lon": 77.59,
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }


async def test_token_rejects_bad_credentials(client):
    res = await client.post("/token", json={"client_id": "demo-client", "client_secret": "wrong"})
    assert res.status_code == 401


async def test_post_requires_auth(client):
    res = await client.post(
        "/transactions", json=_valid_payload(), headers={"Idempotency-Key": "test-k1"}
    )
    assert res.status_code in (401, 403)


async def test_post_rejects_invalid_amount(client):
    token = await get_token(client)
    bad = _valid_payload()
    bad["amount"] = -5  # violates gt=0 => 422 before the handler runs
    res = await client.post(
        "/transactions", json=bad,
        headers={"Authorization": f"Bearer {token}", "Idempotency-Key": "test-bad-amt"},
    )
    assert res.status_code == 422


async def test_post_requires_idempotency_key(client):
    token = await get_token(client)
    res = await client.post(
        "/transactions", json=_valid_payload(), headers={"Authorization": f"Bearer {token}"}
    )
    assert res.status_code == 422  # missing required header


async def test_accepts_and_enqueues_valid_transaction(client):
    token = await get_token(client)
    res = await client.post(
        "/transactions", json=_valid_payload("test-user-accept"),
        headers={"Authorization": f"Bearer {token}", "Idempotency-Key": "test-accept-1"},
    )
    assert res.status_code == 202  # accepted for async processing
    assert res.json()["status"] == "accepted"
    assert "stream_id" in res.json()  # it really went onto the stream


async def test_idempotency_prevents_double_enqueue(client):
    """Same Idempotency-Key twice => first 202, second 200, and the duplicate is NOT
    enqueued a second time (verified via stream length delta)."""
    token = await get_token(client)
    headers = {"Authorization": f"Bearer {token}", "Idempotency-Key": "test-idem-unique"}
    payload = _valid_payload("test-user-idem")
    redis = get_redis()

    len_before = await redis.xlen(settings.stream_name)

    first = await client.post("/transactions", json=payload, headers=headers)
    assert first.status_code == 202
    len_after_first = await redis.xlen(settings.stream_name)
    assert len_after_first == len_before + 1  # exactly one message enqueued

    # Retry with the SAME key (client timeout + retry of a request that succeeded).
    second = await client.post("/transactions", json=payload, headers=headers)
    assert second.status_code == 200
    assert second.json()["status"] == "duplicate_ignored"
    len_after_second = await redis.xlen(settings.stream_name)
    assert len_after_second == len_after_first  # duplicate did NOT enqueue again
