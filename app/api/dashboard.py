"""Live dashboard: a WebSocket feed of flagged transactions.

Data path: the worker PUBLISHES each flagged transaction to a Redis pub/sub channel; a
background task in the API SUBSCRIBES to that channel and fans every message out to all
connected dashboard WebSockets.

Why Redis pub/sub here (not the Stream we use for ingestion): a live dashboard only cares
about what's happening NOW. Pub/sub is fire-and-forget with no persistence — a dashboard
that's closed should simply miss those flags, not come back to a giant backlog. That's the
opposite of the ingestion path, where losing a message is unacceptable (hence a Stream
with acks there). Right tool per job.
"""

import asyncio
import json
import logging

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.config import settings
from app.db import get_pool

log = logging.getLogger("api")
router = APIRouter()


class ConnectionManager:
    """Tracks connected dashboard sockets and broadcasts to them."""

    def __init__(self):
        self.active: set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self.active.discard(ws)

    async def broadcast(self, message: str) -> None:
        # Iterate a copy: a failed send disconnects (mutates the set) mid-loop.
        for ws in list(self.active):
            try:
                await ws.send_text(message)
            except Exception:
                self.disconnect(ws)


manager = ConnectionManager()


async def _recent_flags() -> list[dict]:
    """Last N flagged transactions from Postgres, so a fresh dashboard isn't blank."""
    async with get_pool().acquire() as conn:
        rows = await conn.fetch(
            """SELECT id, user_id, amount, currency, merchant, merchant_category,
                      score, ml_score, rules_fired, explanation, scored_at
                 FROM transactions WHERE flagged
                ORDER BY scored_at DESC LIMIT $1""",
            settings.dashboard_recent_limit,
        )
    items = []
    for r in rows:
        rules = json.loads(r["rules_fired"]) if r["rules_fired"] else []
        items.append({
            "id": r["id"], "user_id": r["user_id"], "amount": float(r["amount"]),
            "currency": r["currency"], "merchant": r["merchant"],
            "merchant_category": r["merchant_category"], "score": r["score"],
            "ml_score": float(r["ml_score"]) if r["ml_score"] is not None else None,
            "rules": [{"name": x["name"], "reason": x["reason"]} for x in rules],
            "explanation": r["explanation"],  # may already be set for older flags
            "ts": r["scored_at"].isoformat() if r["scored_at"] else None,
        })
    return items


@router.websocket("/ws/flagged")
async def ws_flagged(ws: WebSocket):
    await manager.connect(ws)
    try:
        # Seed the client with recent history (oldest first so it can prepend uniformly).
        for item in reversed(await _recent_flags()):
            await ws.send_text(json.dumps(item))
        # We don't expect client messages; reading just lets us notice a disconnect.
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(ws)
    except Exception:
        manager.disconnect(ws)


async def redis_subscriber() -> None:
    """Background task (started in the app lifespan): relay Redis 'flagged' pub/sub
    messages to every connected dashboard socket."""
    from app.redis_client import get_redis  # imported here to avoid a startup import cycle

    pubsub = get_redis().pubsub()
    await pubsub.subscribe(settings.dashboard_channel)
    log.info("dashboard subscriber listening on '%s'", settings.dashboard_channel)
    try:
        async for msg in pubsub.listen():
            if msg.get("type") == "message":
                await manager.broadcast(msg["data"])
    except asyncio.CancelledError:
        pass  # normal on shutdown
    finally:
        await pubsub.unsubscribe(settings.dashboard_channel)
        await pubsub.aclose()
