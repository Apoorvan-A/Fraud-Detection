"""Centralised configuration (12-factor: config comes from the environment).

Everything tunable lives here so there are no magic numbers scattered through the
code, and so the same image runs in dev and in docker-compose just by changing env
vars. pydantic-settings validates/coerces types at startup, so a malformed value
fails fast on boot instead of mid-request.
"""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # env vars win over .env; .env is read for convenience in LOCAL dev. In Docker
    # the values are injected by compose, so .env is not required there.
    # extra="ignore" => unrelated env vars (e.g. POSTGRES_* consumed only by the
    # postgres container) don't cause a validation error here.
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # ---- Postgres (source of truth) ----
    database_url: str = "postgresql://fraud_user:fraud_password@localhost:5432/fraud_db"
    # A POOL, not a single connection: the API is concurrent, so requests must be
    # able to grab a connection without serialising on one. min keeps a few warm so
    # the first requests after boot aren't slow; max caps us below Postgres'
    # max_connections so a load spike can't exhaust the server.
    db_pool_min: int = 5
    db_pool_max: int = 20

    # ---- Auth (machine-to-machine JWT) ----
    jwt_secret: str = "dev-only-change-me"
    jwt_algorithm: str = "HS256"
    jwt_expiry_seconds: int = 3600
    client_id: str = "demo-client"
    client_secret: str = "demo-secret"

    # ---- Redis (Streams + feature store) ----
    redis_url: str = "redis://localhost:6379/0"

    # ---- Redis Streams pipeline ----
    stream_name: str = "txn_stream"          # the append-only event log
    consumer_group: str = "workers"          # all worker processes share this group
    dlq_stream: str = "txn_dlq"              # dead-letter stream for poison messages
    stream_maxlen: int = 1_000_000           # approximate cap so the stream can't grow unbounded
    idem_ttl_seconds: int = 86_400           # 24h dedup window for the Redis SETNX fast-path

    # ---- Worker pool ----
    worker_concurrency: int = 4              # async consumer tasks per worker process
    xread_block_ms: int = 2000               # block this long (ms) waiting for new messages
    xread_count: int = 50                    # max messages pulled per XREADGROUP call
    reclaim_idle_ms: int = 30_000            # a pending message idle this long is "stuck"
    reclaim_interval_s: int = 10             # how often the reclaim loop runs
    max_deliveries: int = 5                  # after this many delivery attempts -> dead-letter

    # ---- Feature store ----
    # 'redis'    = per-user hash + sorted-set window + set, O(1) atomic Lua update (kept).
    # 'postgres' = recompute features with an aggregate query per transaction (naive).
    feature_backend: str = "redis"
    velocity_window_seconds: int = 600       # 10-minute rolling velocity window
    feature_ttl_seconds: int = 2_592_000     # 30d: idle users' feature keys expire (bounds RAM)

    # ---- Scoring: Layer 1 rule engine ----
    flag_threshold: int = 50            # combined rule score >= this -> flagged
    borderline_low: int = 35            # scores in [low, high] -> escalate to Layer 2 ML
    borderline_high: int = 65
    # Weights: how much each rule's 0-100 subscore contributes to the combined score.
    # geo-impossibility can flag on its own (weight 1.0); softer signals must combine.
    w_velocity: float = 0.7
    w_amount_spike: float = 0.7
    w_geo: float = 1.0
    w_new_category: float = 0.4
    # Velocity: txns in the 10-min window -> 0 at/below floor, 100 at/above ceiling.
    velocity_floor: int = 3
    velocity_ceiling: int = 20
    # Amount spike: current/avg ratio -> 0 below multiple, 100 at/above ceiling.
    amount_spike_multiple: float = 5.0
    amount_spike_ceiling: float = 20.0
    min_history_for_amount: int = 5     # need this many prior txns to trust the average
    # Geo: implied km/h between consecutive txns -> 0 below max, 100 at/above ceiling.
    geo_max_kmh: float = 1000.0         # faster than a commercial flight = implausible
    geo_ceiling_kmh: float = 5000.0
    new_category_min_history: int = 5   # a new category only matters for established users

    # ---- Dashboard ----
    dashboard_channel: str = "flagged"   # Redis pub/sub channel: worker -> API -> WebSocket
    dashboard_recent_limit: int = 20     # recent flags sent to a newly-connected client

    # ---- LLM explainability (async, off the hot path) ----
    # Provider is swappable behind the Explainer interface:
    #   auto     = Gemini if GEMINI_API_KEY is set, else the no-LLM TemplateExplainer
    #   gemini   = Google Gemini (requires the key; disabled if missing)
    #   template = deterministic no-LLM fallback (also the test double / no-key demo)
    #   none     = explanations off entirely
    explain_provider: str = "auto"
    gemini_api_key: str = ""             # from gitignored .env — NEVER committed
    gemini_model: str = "gemini-1.5-flash"
    gemini_timeout_seconds: float = 12.0
    explain_stream: str = "explain_stream"   # flagged-txn breakdowns queued for explanation
    explain_group: str = "explainers"
    explain_maxlen: int = 100_000
    explain_concurrency: int = 2         # bounded so we don't hammer the LLM free tier

    # ---- Scoring: Layer 2 Isolation Forest ----
    ml_enabled: bool = True
    ml_model_path: str = "ml/model/iforest.joblib"
    # In the borderline band only: final = (1 - w)*rule_score + w*ml_score. Lets the
    # model push a borderline txn over the line, or pull it back below.
    ml_blend_weight: float = 0.5

    # ---- Ingestion mode (A/B benchmark switch) ----
    # 'stream' = dedupe + enqueue to Redis, return 202 (the default).
    # 'sync'   = synchronous Postgres write, return 201 (the naive baseline).
    # Kept as a RUNTIME flag so both can be load-tested in an IDENTICAL environment
    # (same containers, same network) — the only honest way to compare architectures.
    ingest_mode: str = "stream"


@lru_cache
def get_settings() -> Settings:
    # lru_cache => the env is parsed exactly once per process. Config is immutable
    # for the lifetime of the process, so a cached singleton is correct and cheap.
    return Settings()


# Import-time singleton other modules can `from app.config import settings`.
settings = get_settings()
