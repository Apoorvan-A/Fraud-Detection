"""Explainer consumer: reads flagged-transaction breakdowns off `explain_stream`, asks
the Explainer for plain English, writes it back to Postgres, and publishes a dashboard
update.

Deliberately BEST-EFFORT — unlike the ingestion consumer there is no retry/DLQ. An
explanation is optional (the decision and its structured breakdown already exist), so on
any failure we log and ack: the transaction simply keeps showing its rules_fired
breakdown, which is the graceful fallback we want. This runs inside the worker
process (no new service) as a small pool of consumer tasks, bounded so we don't hammer the
LLM free tier.
"""

import asyncio
import json
import logging
import os
import socket

from redis.exceptions import ResponseError

from app.config import settings

log = logging.getLogger("worker")


class ExplainerConsumer:
    def __init__(self, redis, pg_pool, explainer, *, stream=None, group=None, channel=None,
                 batch=10, block_ms=2000, timeout_s=None):
        self.redis = redis
        self.pg = pg_pool
        self.explainer = explainer
        self.stream = stream or settings.explain_stream
        self.group = group or settings.explain_group
        self.channel = channel or settings.dashboard_channel  # reuse the dashboard pub/sub
        self.batch = batch
        self.block_ms = block_ms
        self.timeout_s = timeout_s if timeout_s is not None else settings.gemini_timeout_seconds
        self._running = False
        self._base = f"{socket.gethostname()}-{os.getpid()}-explain"

    async def ensure_group(self) -> None:
        try:
            await self.redis.xgroup_create(self.stream, self.group, id="0", mkstream=True)
        except ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

    async def consume_loop(self, index: int) -> None:
        consumer = f"{self._base}-{index}"
        self._running = True
        while self._running:
            resp = await self.redis.xreadgroup(
                self.group, consumer, {self.stream: ">"}, count=self.batch, block=self.block_ms
            )
            if not resp:
                continue
            for _stream, messages in resp:
                for msg_id, fields in messages:
                    await self._handle(msg_id, fields)

    async def _handle(self, msg_id: str, fields: dict) -> None:
        try:
            breakdown = json.loads(fields["breakdown"])
            # Timeout-bounded so a slow/hung LLM call can't stall the consumer.
            text = (await asyncio.wait_for(self.explainer.explain(breakdown), timeout=self.timeout_s)).strip()
            if text:
                async with self.pg.acquire() as conn:
                    await conn.execute(
                        "UPDATE transactions SET explanation = $1, explained_at = now() WHERE id = $2",
                        text, breakdown["id"],
                    )
                # Push the explanation to any open dashboards (type-tagged so the client
                # updates the existing row rather than adding a new one).
                await self.redis.publish(
                    self.channel, json.dumps({"type": "explanation", "id": breakdown["id"], "explanation": text})
                )
        except Exception as e:
            # Graceful fallback: no explanation this time; the raw breakdown remains.
            log.warning("explanation failed (msg %s): %s — keeping raw breakdown", msg_id, e)
        finally:
            await self.redis.xack(self.stream, self.group, msg_id)  # best-effort: always ack

    def stop(self) -> None:
        self._running = False
