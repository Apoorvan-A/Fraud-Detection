"""Pipeline tests: the worker's durability + reliability guarantees —
   - a valid event is persisted (durably, idempotently) to Postgres,
   - a poison (unprocessable) message is dead-lettered, not retried forever,
   - a message stuck on a dead consumer is reclaimed and processed by another.

Each test uses a UNIQUE stream/group/dlq name so they're fully isolated, and cleans
up its Redis keys at the end.
"""

from datetime import datetime, timezone
from uuid import uuid4

import pytest_asyncio

from app.pipeline.consumer import StreamConsumer
from app.pipeline.processing import process_transaction


def _valid_event(idem: str, user_id: str = "test-user-pipe") -> dict:
    return {
        "idempotency_key": idem,
        "txn_id": f"txn-{idem}",
        "user_id": user_id,
        "amount": "99.95",
        "currency": "USD",
        "merchant": "Pipe Co",
        "merchant_category": "online",
        "lat": "10.0",
        "lon": "20.0",
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }


async def test_process_persists_valid_event(backends):
    pg, redis = backends
    idem = f"test-proc-{uuid4().hex}"
    await process_transaction(pg, redis, _valid_event(idem))
    async with pg.acquire() as conn:
        count = await conn.fetchval(
            "SELECT count(*) FROM transactions WHERE idempotency_key=$1", idem
        )
    assert count == 1


async def test_process_is_idempotent_at_db_level(backends):
    """The durable backstop: processing the SAME event twice => still one row
    (ON CONFLICT DO NOTHING), even though Redis SETNX isn't involved here."""
    pg, redis = backends
    idem = f"test-proc-dup-{uuid4().hex}"
    event = _valid_event(idem)
    await process_transaction(pg, redis, event)
    await process_transaction(pg, redis, event)  # duplicate slips past Redis -> DB saves us
    async with pg.acquire() as conn:
        count = await conn.fetchval(
            "SELECT count(*) FROM transactions WHERE idempotency_key=$1", idem
        )
    assert count == 1


async def test_poison_message_is_dead_lettered(backends):
    pg, redis = backends
    suffix = uuid4().hex
    stream, group, dlq = f"test_stream_{suffix}", f"test_grp_{suffix}", f"test_dlq_{suffix}"
    consumer = StreamConsumer(
        redis, pg, stream=stream, group=group, dlq=dlq, idle_ms=0, max_deliveries=1
    )
    await consumer.ensure_group()

    # A structurally invalid event (amount can't be parsed) => PoisonMessage on process.
    bad = _valid_event(f"test-poison-{suffix}")
    bad["amount"] = "not-a-number"
    await redis.xadd(stream, bad)

    # Read it as a consumer and handle it; the handler should route it to the DLQ.
    resp = await redis.xreadgroup(group, "c1", {stream: ">"}, count=10)
    for _s, messages in resp:
        for msg_id, fields in messages:
            await consumer._handle("c1", msg_id, fields)

    try:
        assert await redis.xlen(dlq) == 1                      # poison landed in DLQ
        pending = await redis.xpending(stream, group)
        assert pending["pending"] == 0                          # and was acked (not stuck)
        async with pg.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM transactions WHERE idempotency_key=$1",
                bad["idempotency_key"],
            )
        assert count == 0                                       # never persisted
    finally:
        await redis.delete(stream, dlq)


async def test_stuck_message_is_reclaimed(backends):
    pg, redis = backends
    suffix = uuid4().hex
    stream, group, dlq = f"test_stream_{suffix}", f"test_grp_{suffix}", f"test_dlq_{suffix}"
    consumer = StreamConsumer(
        redis, pg, stream=stream, group=group, dlq=dlq, idle_ms=0, max_deliveries=5
    )
    await consumer.ensure_group()

    idem = f"test-reclaim-{suffix}"
    await redis.xadd(stream, _valid_event(idem))

    # Simulate a consumer that read the message then DIED without acking: it's now
    # pending (delivered=1) and owned by "deadguy".
    await redis.xreadgroup(group, "deadguy", {stream: ">"}, count=1)

    # The reclaimer rescues it: idle>=0, delivered(1) < max(5) => claim + reprocess + ack.
    await consumer.reclaim_once("reclaimer")

    try:
        async with pg.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM transactions WHERE idempotency_key=$1", idem
            )
        assert count == 1                                       # got processed after all
        pending = await redis.xpending(stream, group)
        assert pending["pending"] == 0                          # no longer stuck
    finally:
        await redis.delete(stream, dlq)
