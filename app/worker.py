"""Worker entrypoint:  python -m app.worker

Runs a pool of async consumer tasks (settings.worker_concurrency) plus one reclaim
task, all sharing ONE Redis consumer group so work is split across them. To scale
out, run MORE of these processes (e.g. `docker compose up --scale worker=4`): the
consumer group guarantees each message is delivered to exactly one consumer across
all processes — one service plus a worker process, no separate message broker and no
microservice split.
"""

import asyncio
import logging
import os
import signal

from app.config import settings
from app.db import close_db, get_pool, init_db
from app.explain.consumer import ExplainerConsumer
from app.explain.factory import get_explainer
from app.pipeline.consumer import StreamConsumer
from app.redis_client import close_redis, get_redis, init_redis

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
log = logging.getLogger("worker")


def _ensure_model() -> None:
    """Train the Isolation Forest on first run if the model file is absent.

    This makes `docker compose up` self-contained: a fresh checkout has no model
    (it's gitignored), so the worker trains one on startup. If it's already present
    (committed mount, prior run), we skip — training is ~seconds, only paid once.
    Layer 2 also degrades gracefully if training is disabled, so this is convenience,
    not a hard requirement.
    """
    if not settings.ml_enabled:
        return
    if os.path.exists(settings.ml_model_path):
        return
    log.info("ML model missing at %s — training on first run...", settings.ml_model_path)
    from ml.train import main as train_model  # imported lazily (pulls sklearn)
    train_model()


async def main() -> None:
    # The worker needs both backends: Redis (the stream) and Postgres (where it writes).
    await init_db()
    await init_redis()
    _ensure_model()  # first-run convenience: train the ML model if it's not there yet

    consumer = StreamConsumer(get_redis(), get_pool())
    await consumer.ensure_group()

    # N consumer tasks share the load; one reclaim task rescues stuck messages.
    tasks = [
        asyncio.create_task(consumer.consume_loop(i))
        for i in range(settings.worker_concurrency)
    ]
    tasks.append(asyncio.create_task(consumer.reclaim_loop()))
    log.info(
        "worker up: %d consumers + reclaimer on stream '%s' (group '%s')",
        settings.worker_concurrency, settings.stream_name, settings.consumer_group,
    )

    # Explainer consumers run in THIS same process (no new service / no
    # microservice split). Start them only if an explainer is configured.
    explainer = get_explainer()
    ex_consumer = None
    if explainer is not None:
        ex_consumer = ExplainerConsumer(get_redis(), get_pool(), explainer)
        await ex_consumer.ensure_group()
        tasks += [asyncio.create_task(ex_consumer.consume_loop(i)) for i in range(settings.explain_concurrency)]
        log.info("explainer up: %d consumers (%s)", settings.explain_concurrency, type(explainer).__name__)

    # Graceful shutdown: stop reading, cancel tasks, close connections.
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            # Windows event loop doesn't support signal handlers; Ctrl+C raises
            # KeyboardInterrupt instead, handled in __main__. In Docker (Linux) the
            # SIGTERM handler fires on `docker stop` for a clean drain.
            pass

    await stop.wait()
    log.info("shutting down worker...")
    consumer.stop()
    if ex_consumer is not None:
        ex_consumer.stop()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await close_redis()
    await close_db()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
