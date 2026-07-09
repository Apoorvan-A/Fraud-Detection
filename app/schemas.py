"""Pydantic request/response models.

These are the API contract AND the first line of defence: FastAPI validates the body
against TransactionIn BEFORE our handler runs, so malformed input (negative amount,
bad coordinates, missing field) is rejected with a 422 and never reaches the database
or the stream. Validation is centralised here, not sprinkled through handlers.
"""

from datetime import datetime, timezone

from pydantic import BaseModel, Field, field_validator


class TransactionIn(BaseModel):
    """A single transaction as submitted by a calling system."""

    txn_id: str = Field(min_length=1, max_length=64, description="business transaction id")
    user_id: str = Field(min_length=1, max_length=64)
    # gt=0 rejects zero/negative; le caps absurd values. float in transit is fine
    # because amount is only ever a FEATURE (ratios, comparisons), never used for
    # ledger math — the DB column is NUMERIC(14,2) and is the precision authority.
    amount: float = Field(gt=0, le=1_000_000, description="positive transaction amount")
    currency: str = Field(pattern=r"^[A-Z]{3}$", description="ISO-4217 code, e.g. USD")
    merchant: str = Field(min_length=1, max_length=128)
    merchant_category: str = Field(min_length=1, max_length=64)
    # Coordinate bounds are validated so the geo-impossibility rule can trust
    # its inputs and never divides by a nonsense distance.
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    event_ts: datetime = Field(description="client event time, ISO-8601")

    @field_validator("event_ts")
    @classmethod
    def ensure_tz_aware(cls, v: datetime) -> datetime:
        # Postgres TIMESTAMPTZ needs a timezone-aware datetime. If a client sends a
        # naive timestamp we assume UTC rather than letting the driver guess or error,
        # so times are never silently shifted.
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v


class TokenRequest(BaseModel):
    """Body for POST /token — a calling system's credentials."""

    client_id: str
    client_secret: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int
