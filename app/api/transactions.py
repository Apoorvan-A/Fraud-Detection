"""POST /transactions — the ingestion endpoint.

Supports TWO modes, selected by settings.ingest_mode, so the architectural decision
can be A/B load-tested in an IDENTICAL environment (same containers, same network):

  - 'stream' (DEFAULT): dedupe via Redis SETNX, append the event
    to a Redis Stream, return 202. The durable Postgres write happens in the worker,
    OFF the request hot path.
  - 'sync' (the naive BASELINE): write the transaction to Postgres synchronously in
    the request path and return 201.

Keeping both behind a flag (not just in git history) means the before/after numbers come
from one setup with a single variable changed — the honest way to justify the streaming
architecture.
"""

from decimal import Decimal

from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import JSONResponse

from app.auth import require_auth
from app.config import settings
from app.db import get_pool
from app.pipeline.producer import enqueue, serialize_event
from app.redis_client import get_redis
from app.schemas import TransactionIn

router = APIRouter(tags=["ingestion"])


@router.post("/transactions", status_code=202)
async def ingest_transaction(
    txn: TransactionIn,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    _claims: dict = Depends(require_auth),
):
    # Branch on the configured mode. Default is 'stream'; 'sync' exists only for the
    # apples-to-apples benchmark.
    if settings.ingest_mode == "sync":
        return await _ingest_sync(txn, idempotency_key)
    return await _ingest_stream(txn, idempotency_key)


async def _ingest_stream(txn: TransactionIn, idempotency_key: str):
    """Design path: O(1) Redis dedup + enqueue, return 202. Worker persists later."""
    redis = get_redis()
    # SET NX EX => True if new, None if the key already exists (a retry => safe no-op).
    # Not the source of truth: the worker's INSERT ... ON CONFLICT is the DURABLE dedup
    # backstop, so a duplicate that slips past Redis still isn't double-inserted.
    is_new = await redis.set(
        f"idem:{idempotency_key}", "1", nx=True, ex=settings.idem_ttl_seconds
    )
    if not is_new:
        return JSONResponse(status_code=200, content={"status": "duplicate_ignored"})

    event = serialize_event(txn, idempotency_key)
    try:
        msg_id = await enqueue(redis, event)
    except Exception:
        # Compensating action: enqueue failed, so RELEASE the idempotency key. Otherwise
        # it would linger and a legitimate retry would be wrongly rejected as a duplicate
        # of a transaction that was never actually accepted.
        await redis.delete(f"idem:{idempotency_key}")
        raise HTTPException(status_code=503, detail="could not enqueue; please retry")

    return {"status": "accepted", "stream_id": msg_id}


async def _ingest_sync(txn: TransactionIn, idempotency_key: str):
    """Naive baseline: synchronous Postgres write in the request path, return 201.

    Kept only as the A/B comparison point — the streaming path is the real design.
    """
    amount = Decimal(str(txn.amount))  # Decimal(str(x)) avoids binary-float artefacts
    async with get_pool().acquire() as conn:
        # ON CONFLICT DO NOTHING + RETURNING: a new key returns a row; a retry conflicts
        # and returns nothing (the UNIQUE constraint arbitrates — safe under races).
        row = await conn.fetchrow(
            """
            INSERT INTO transactions
                (idempotency_key, txn_id, user_id, amount, currency,
                 merchant, merchant_category, lat, lon, event_ts)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING id
            """,
            idempotency_key, txn.txn_id, txn.user_id, amount, txn.currency,
            txn.merchant, txn.merchant_category, txn.lat, txn.lon, txn.event_ts,
        )
        if row is None:
            existing = await conn.fetchrow(
                "SELECT id FROM transactions WHERE idempotency_key=$1", idempotency_key
            )
            return JSONResponse(
                status_code=200,
                content={"status": "duplicate_ignored", "id": existing["id"]},
            )
    return JSONResponse(status_code=201, content={"status": "accepted", "id": row["id"]})
