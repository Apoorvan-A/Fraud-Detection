"""FastAPI application factory + the /token auth endpoint.

Run locally:   uvicorn app.main:app --host 0.0.0.0 --port 8000
In Docker:     the api service runs this same module (added to compose later).
"""

import asyncio
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles

from app.api import dashboard, health, transactions
from app.auth import create_access_token, verify_client
from app.db import close_db, init_db
from app.redis_client import close_redis, init_redis
from app.schemas import TokenRequest, TokenResponse


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: open the DB pool (+ apply schema) and the Redis client, then start the
    # dashboard pub/sub relay task (Redis 'flagged' channel -> connected WebSockets).
    await init_db()
    await init_redis()
    sub_task = asyncio.create_task(dashboard.redis_subscriber())
    yield
    # Shutdown: stop the relay task, then release both backends cleanly.
    sub_task.cancel()
    with suppress(asyncio.CancelledError):
        await sub_task
    await close_redis()
    await close_db()


def create_app() -> FastAPI:
    app = FastAPI(
        title="Fraud Detection — Ingestion API",
        version="0.1.0",
        lifespan=lifespan,
    )

    @app.post("/token", response_model=TokenResponse, tags=["auth"])
    async def issue_token(req: TokenRequest):
        """Exchange client credentials for a short-lived JWT (machine-to-machine).

        A calling SYSTEM authenticates here once, then uses the returned Bearer token
        on /transactions. No user accounts — see app/auth.py.
        """
        if not verify_client(req.client_id, req.client_secret):
            # Same error whether id or secret is wrong => don't reveal which.
            raise HTTPException(status_code=401, detail="invalid client credentials")
        token, expires_in = create_access_token(subject=req.client_id)
        return TokenResponse(access_token=token, expires_in=expires_in)

    # Routers are split by concern (ops/auth/ingestion) so the app stays readable as
    # the dashboard WebSocket and other routes are added in later steps.
    app.include_router(health.router)
    app.include_router(transactions.router)
    app.include_router(dashboard.router)  # /ws/flagged

    # Serve the plain HTML/JS dashboard and send
    # the root there for convenience.
    app.mount("/dashboard", StaticFiles(directory="dashboard", html=True), name="dashboard")

    @app.get("/", include_in_schema=False)
    async def root():
        return RedirectResponse(url="/dashboard/")

    return app


app = create_app()
