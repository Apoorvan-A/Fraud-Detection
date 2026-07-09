"""Consumer side: a Redis Streams consumer-group worker with retry + dead-letter.

Why Redis Streams (vs a list, pub/sub, or Kafka).
Short version: a Stream is an append-only log with CONSUMER GROUPS, which give us
exactly the primitives a worker pool needs:
  - work is distributed across consumers (each message goes to exactly one),
  - every delivered-but-unacked message sits in a Pending Entries List (PEL), so a
    crash mid-processing doesn't lose the message — another consumer can reclaim it,
  - delivery counts let us detect a "poison" message and divert it to a dead-letter
    stream instead of blocking the pipeline forever.
"""

import asyncio
import logging
import os
import socket

from redis.exceptions import ResponseError

from app.config import settings
from app.pipeline.processing import PoisonMessage, process_transaction

log = logging.getLogger("worker")


class StreamConsumer:
    """Owns the stream mechanics: read, ack, reclaim, dead-letter. The actual
    per-message work is delegated to `handler` (default: process_transaction) so this
    class stays about delivery semantics and the business logic stays testable alone.
    Most knobs are injectable so tests can use aggressive values (idle_ms=0 etc.)."""

    def __init__(
        self, redis, pg_pool, *, stream=None, group=None, dlq=None, batch=None,
        block_ms=None, max_deliveries=None, idle_ms=None, reclaim_interval_s=None,
        handler=process_transaction,
    ):
        self.redis = redis
        self.pg = pg_pool
        self.stream = stream or settings.stream_name
        self.group = group or settings.consumer_group
        self.dlq = dlq or settings.dlq_stream
        self.batch = batch or settings.xread_count
        self.block_ms = block_ms if block_ms is not None else settings.xread_block_ms
        self.max_deliveries = max_deliveries or settings.max_deliveries
        self.idle_ms = idle_ms if idle_ms is not None else settings.reclaim_idle_ms
        self.reclaim_interval_s = reclaim_interval_s or settings.reclaim_interval_s
        self.handler = handler
        self._running = False
        # Unique base so consumer names never collide across processes/hosts. The
        # consumer name is how Redis tracks who holds which pending message.
        self._base = f"{socket.gethostname()}-{os.getpid()}"

    async def ensure_group(self) -> None:
        """Create the consumer group (and the stream) if they don't exist yet."""
        try:
            # id="0" => the group sees ALL existing messages, so anything enqueued
            # before the worker started is still processed (no loss). mkstream creates
            # the stream if the API hasn't XADDed yet. On restart the group already
            # exists (BUSYGROUP) and KEEPS its position — acked messages aren't redone.
            await self.redis.xgroup_create(self.stream, self.group, id="0", mkstream=True)
            log.info("created consumer group '%s' on '%s'", self.group, self.stream)
        except ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise  # a real error, not "group already exists"

    async def consume_loop(self, index: int) -> None:
        """One consumer task: block-read new messages and handle each."""
        consumer = f"{self._base}-{index}"
        self._running = True
        while self._running:
            # ">" = give me messages never delivered to any consumer in this group.
            # block= lets us wait efficiently instead of busy-polling.
            resp = await self.redis.xreadgroup(
                self.group, consumer, {self.stream: ">"}, count=self.batch, block=self.block_ms
            )
            if not resp:
                continue  # block timed out with no new messages — loop again
            for _stream, messages in resp:
                for msg_id, fields in messages:
                    await self._handle(consumer, msg_id, fields)

    async def _handle(self, consumer: str, msg_id: str, fields: dict) -> None:
        try:
            await self.handler(self.pg, self.redis, fields)
            # ACK only AFTER successful processing. This is the at-least-once contract:
            # if we crash before the ack, the message stays pending and gets retried.
            await self.redis.xack(self.stream, self.group, msg_id)
        except PoisonMessage as e:
            # Structurally unprocessable (e.g. malformed) — retrying can't help, so
            # dead-letter immediately rather than burning the retry budget.
            await self._dead_letter(msg_id, fields, str(e))
        except Exception as e:
            # Transient failure (DB blip, etc.): leave it UNACKED. It remains in the
            # PEL and the reclaim loop retries it later; after max_deliveries it is
            # dead-lettered so one stubborn message can't wedge the pipeline.
            log.warning("processing failed for %s (will retry): %s", msg_id, e)

    async def _dead_letter(self, msg_id: str, fields: dict, error: str) -> None:
        """Move a message to the DLQ stream and ack the original so it stops cycling."""
        await self.redis.xadd(self.dlq, {**fields, "_error": error, "_orig_id": msg_id})
        await self.redis.xack(self.stream, self.group, msg_id)
        log.error("dead-lettered %s: %s", msg_id, error)

    async def reclaim_loop(self) -> None:
        """Periodically rescue messages stuck pending on a dead/slow consumer."""
        self._running = True
        consumer = f"{self._base}-reclaimer"
        while self._running:
            try:
                await self.reclaim_once(consumer)
            except Exception as e:  # never let the reclaimer die silently
                log.warning("reclaim cycle error: %s", e)
            await asyncio.sleep(self.reclaim_interval_s)

    async def reclaim_once(self, consumer: str = "reclaimer") -> None:
        # Pending messages idle longer than idle_ms => their consumer probably died
        # mid-processing without acking.
        pending = await self.redis.xpending_range(
            self.stream, self.group, min="-", max="+", count=100, idle=self.idle_ms
        )
        for p in pending:
            msg_id = p["message_id"]
            if p["times_delivered"] >= self.max_deliveries:
                # Keeps failing across retries => poison by repetition. Dead-letter it.
                rows = await self.redis.xrange(self.stream, min=msg_id, max=msg_id)
                fields = rows[0][1] if rows else {}
                await self._dead_letter(msg_id, fields, f"max_deliveries({self.max_deliveries}) exceeded")
                continue
            # Reassign to ourselves (XCLAIM bumps times_delivered) and retry.
            claimed = await self.redis.xclaim(
                self.stream, self.group, consumer, min_idle_time=self.idle_ms, message_ids=[msg_id]
            )
            for cid, cfields in claimed:
                await self._handle(consumer, cid, cfields)

    def stop(self) -> None:
        self._running = False
