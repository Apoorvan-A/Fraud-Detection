"""Producer side: turn a validated transaction into a Redis Stream event and append
it. Used by the API (hot path), the simulator, and load/benchmark tooling — keeping
the wire format in ONE place means producer and consumer can't drift apart.
"""

from app.config import settings
from app.schemas import TransactionIn


def serialize_event(txn: TransactionIn, idempotency_key: str) -> dict[str, str]:
    """Flatten a transaction into the string key/values a Redis Stream entry holds.

    Everything is stringified here and parsed back in processing.process_transaction.
    """
    return {
        "idempotency_key": idempotency_key,
        "txn_id": txn.txn_id,
        "user_id": txn.user_id,
        "amount": str(txn.amount),
        "currency": txn.currency,
        "merchant": txn.merchant,
        "merchant_category": txn.merchant_category,
        "lat": str(txn.lat),
        "lon": str(txn.lon),
        "event_ts": txn.event_ts.isoformat(),
    }


async def enqueue(redis, event: dict[str, str]) -> str:
    """XADD the event onto the stream; returns the generated stream message id.

    maxlen + approximate trimming ('~') bounds memory: Redis trims old entries a
    whole macro-node at a time, which is far cheaper than exact trimming and is fine
    for a safety cap. The cap is set well above worker throughput so live (unacked)
    messages are never trimmed out from under the workers.
    """
    return await redis.xadd(
        settings.stream_name, event, maxlen=settings.stream_maxlen, approximate=True
    )
