"""Per-transaction processing — the work a worker does for ONE stream message.

It:
  - parse the event and persist it to Postgres (durably, idempotently),
  - update the per-user feature store,
  - run Layer 1 rules + Layer 2 ML, persist the score/flags, and publish flags.

It is deliberately separate from the stream mechanics (consumer.py) so the business
logic is unit-testable on its own and the consumer only worries about read/ack/retry.
"""

import json
import logging
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from app.config import settings
from app.explain.factory import get_explainer
from app.features.factory import get_feature_store
from app.scoring.scorer import score_transaction

log = logging.getLogger("worker")


class PoisonMessage(Exception):
    """Raised when an event can never be processed (malformed/unparseable).

    The consumer treats this as a reason to dead-letter rather than retry forever.
    """


async def process_transaction(pg_pool, redis, event: dict) -> None:
    # Stream fields arrive as strings. Parse + coerce; anything unparseable is a
    # poison message (a retry would fail identically), so we surface it as such.
    try:
        amount = Decimal(event["amount"])
        lat = float(event["lat"])
        lon = float(event["lon"])
        event_ts = datetime.fromisoformat(event["event_ts"])
        idempotency_key = event["idempotency_key"]
        txn_id = event["txn_id"]
        user_id = event["user_id"]
        currency = event["currency"]
        merchant = event["merchant"]
        merchant_category = event["merchant_category"]
    except (KeyError, InvalidOperation, ValueError) as e:
        raise PoisonMessage(f"unparseable transaction event: {e}") from e

    async with pg_pool.acquire() as conn:
        # ON CONFLICT DO NOTHING = the DURABLE idempotency backstop. The API already
        # dedupes with a fast Redis SETNX, but Redis is not the source of truth (a
        # flush/eviction could drop the key). The UNIQUE(idempotency_key) constraint
        # guarantees that even a duplicate that slips through is never inserted twice.
        # RETURNING lets us detect whether THIS call actually inserted (new) or the row
        # already existed (duplicate / a reclaimed message being reprocessed).
        row = await conn.fetchrow(
            """
            INSERT INTO transactions
                (idempotency_key, txn_id, user_id, amount, currency,
                 merchant, merchant_category, lat, lon, event_ts)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING id
            """,
            idempotency_key, txn_id, user_id, amount, currency,
            merchant, merchant_category, lat, lon, event_ts,
        )

    if row is None:
        # Duplicate: the transaction is already persisted AND its features were already
        # folded in on the first pass, so STOP. Re-folding would double-count the user's
        # running aggregates — the velocity zset is keyed by idempotency_key and is
        # naturally idempotent, but count/sum are not. Skipping here makes the whole
        # worker step idempotent under at-least-once redelivery. The dual-write
        # (Postgres + Redis) tradeoff.
        log.debug("duplicate %s; skipping feature update", idempotency_key)
        return

    # --- update the per-user feature store (atomic, ONLY for new txns) ---
    # Fold this transaction into the user's rolling features. The returned snapshot is
    # what the rule engine + ML will score. The backend (Redis vs naive
    # Postgres) is chosen by settings.feature_backend; this code doesn't care which.
    store = get_feature_store(redis, pg_pool)
    ts_ms = int(event_ts.timestamp() * 1000)
    snapshot = await store.update_and_get(
        user_id=user_id, amount=float(amount), lat=lat, lon=lon,
        ts_ms=ts_ms, category=merchant_category, member=idempotency_key,
    )

    # --- score the transaction (Layer 1 rules + Layer 2 ML) ---
    result = score_transaction(snapshot)
    async with pg_pool.acquire() as conn:
        # Persist the score + decision + the structured breakdown of which rules fired.
        # rules_fired (JSONB) is what the dashboard renders and what the LLM
        # explains — it's the audit trail of WHY this transaction was flagged.
        await conn.execute(
            """
            UPDATE transactions
               SET score = $1, flagged = $2, rules_fired = $3::jsonb,
                   ml_score = $4, scored_at = now()
             WHERE id = $5
            """,
            result.score, result.flagged, json.dumps(result.rules_json()),
            result.ml_score, row["id"],
        )
    if result.flagged:
        log.info("FLAGGED txn id=%s user=%s score=%d rules=%s",
                 row["id"], user_id, result.score, [r.name for r in result.fired])
        # Publish to the dashboard channel (Redis pub/sub); the API relays it to every
        # connected dashboard WebSocket. Pub/sub (fire-and-forget) is right here: a live
        # dashboard only cares about flags happening NOW — a closed dashboard should miss
        # them, not accumulate a backlog (unlike the durable ingestion stream).
        await redis.publish(settings.dashboard_channel, json.dumps({
            "id": row["id"], "user_id": user_id, "amount": float(amount),
            "currency": currency, "merchant": merchant, "merchant_category": merchant_category,
            "score": result.score, "ml_score": result.ml_score,
            "rules": [{"name": r.name, "reason": r.reason} for r in result.fired],
            "explanation": None,  # filled later by the async explainer
            "ts": datetime.now(timezone.utc).isoformat(),
        }))

        # enqueue the STRUCTURED breakdown for ASYNC explanation — off this hot
        # path, on its own stream. Only if an explainer is configured, so we don't queue
        # work nothing will consume. The explainer worker writes the explanation back and
        # pushes it to the dashboard; if it fails, the raw breakdown above is the fallback.
        if get_explainer() is not None:
            await redis.xadd(settings.explain_stream, {"breakdown": json.dumps({
                "id": row["id"], "user_id": user_id, "amount": float(amount),
                "currency": currency, "merchant": merchant, "merchant_category": merchant_category,
                "score": result.score, "ml_score": result.ml_score,
                "rules": result.rules_json(),  # name + score + reason + magnitudes (structured)
                "features": {
                    "velocity_10m": snapshot.velocity_10m,
                    "avg_amount": round(snapshot.avg_amount, 2),
                    "is_new_category": snapshot.is_new_category,
                },
            })}, maxlen=settings.explain_maxlen, approximate=True)
