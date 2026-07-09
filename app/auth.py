"""Machine-to-machine authentication using short-lived JWTs.

Why JWT + M2M (not user login / sessions): the caller of a fraud-scoring service is
another SYSTEM — a payment gateway or checkout backend — not a human. So there are
no user accounts or passwords. A calling system swaps a client_id/secret for a
short-lived signed token (POST /token), then presents that token as a Bearer header
on every /transactions call. The API verifies the signature statelessly (no session
store, no DB lookup per request — important on the hot path). Full rationale +
rejected alternatives (API keys, mTLS, OAuth client-credentials server).
"""

import hmac
import time

import jwt  # PyJWT
from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import settings

# Extracts "Authorization: Bearer <token>"; auto_error=True => 403/401 if missing.
_bearer = HTTPBearer(auto_error=True)


def create_access_token(subject: str) -> tuple[str, int]:
    """Mint a signed JWT for `subject` (the client_id). Returns (token, ttl_seconds)."""
    now = int(time.time())
    payload = {
        "sub": subject,            # who the token represents
        "iat": now,                # issued-at
        "exp": now + settings.jwt_expiry_seconds,  # short expiry limits blast radius if leaked
    }
    token = jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)
    return token, settings.jwt_expiry_seconds


def verify_client(client_id: str, client_secret: str) -> bool:
    """Constant-time check of presented client credentials against config.

    hmac.compare_digest is used instead of `==` on purpose: a normal string compare
    short-circuits on the first differing byte, which leaks how many leading bytes an
    attacker guessed correctly (a timing side-channel). compare_digest takes the same
    time regardless, so the secret can't be probed byte-by-byte.
    """
    ok_id = hmac.compare_digest(client_id, settings.client_id)
    ok_secret = hmac.compare_digest(client_secret, settings.client_secret)
    return ok_id and ok_secret


async def require_auth(creds: HTTPAuthorizationCredentials = Depends(_bearer)) -> dict:
    """FastAPI dependency: validate the Bearer JWT and return its claims.

    Stateless: we only verify the signature + expiry. No DB/Redis hit, so auth adds
    negligible latency to the ingestion hot path.
    """
    try:
        claims = jwt.decode(
            creds.credentials,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],  # pin the algorithm: never trust the token's own "alg" header (alg=none attack)
        )
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="invalid token")
    return claims
