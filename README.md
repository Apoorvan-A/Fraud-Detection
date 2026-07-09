# Real-Time Fraud Detection System

An event-driven service that scores payment transactions for fraud in real time.
Transactions arrive over an authenticated API, flow through a stateful streaming
pipeline, are scored by a two-layer engine (deterministic rules + ML), and flagged
results surface on a live dashboard. Flagged transactions also get an asynchronous,
plain-English LLM explanation (off the hot path, with a graceful fallback).

The focus is **systems engineering under throughput** — stateful stream processing,
defensible design tradeoffs, and *measured* performance.

## Architecture

```
client ─POST /transactions─▶ FastAPI  ─XADD─▶ Redis Stream ─▶ worker pool
        (JWT, validate,        (202, ~ms)     (append-only,     │ feature store (Redis hash+zset+set, atomic Lua)
         Redis idempotency)                    consumer group)  │ Layer 1 rules → Layer 2 IsolationForest (borderline only)
                                                                │ persist → Postgres (source of truth)
                                                                └ if flagged → Redis pub/sub ─▶ API ─WebSocket─▶ dashboard
                                               (poison msgs → dead-letter stream)
```

Single service + one worker process; no broker beyond Redis. A flagged transaction's
structured breakdown is also sent asynchronously to an LLM for a plain-English explanation.

## Stack

FastAPI · Redis (Streams + hashes + pub/sub) · PostgreSQL · scikit-learn (Isolation
Forest) · Google Gemini (async explanations) · Docker / docker-compose · k6 (load tests).

## Quick start (one command)

**Prerequisite:** Docker Desktop (Docker + Compose).

```bash
cp .env.example .env        # defaults work for local; change JWT_SECRET for anything real
docker compose up --build   # starts postgres, redis, api, worker
```

That's it. On first run the worker **auto-trains** the Isolation Forest model (the model
file is gitignored). Postgres schema is applied automatically. Then open:

- **Dashboard:** http://localhost:8000/dashboard/  (live flagged-transaction feed)
- **API health:** http://localhost:8000/health
- **API docs:** http://localhost:8000/docs

### Generate demo traffic

Drive the system with a realistic stream (~5% anomalies) and watch flags appear on the
dashboard:

```bash
# via Docker (no host Python needed):
docker compose run --rm --no-deps worker \
  python -m simulator.simulate --base-url http://api:8000 --rate 25 --duration 120

# or from a local venv (see "Development" below):
python -m simulator.simulate --rate 25 --duration 120
```

## Load-test results

All runs: k6, 50 VUs, 30 s, full stack in Docker.

**1) Ingestion — synchronous Postgres write vs. Redis Streams enqueue** (A/B in one Docker env):

| Mode | Throughput | p50 | p95 | p99 | max |
|------|-----------:|----:|----:|----:|----:|
| `sync` (naive baseline) | 1308 req/s | 33.2 ms | 71.6 ms | 102.2 ms | 581 ms |
| `stream` (the design) | **1420 req/s** | 34.0 ms | **48.1 ms** | **60.6 ms** | **262 ms** |

→ streaming cuts **p99 by 41%**, and the gap widens as per-txn work grows (it moves to the worker).

**2) Feature store — Redis vs. naive Postgres-read-per-transaction** (per-op, 5000 ops, c=32, ~150k rows):

| Operation | ops/sec | p50 | p99 |
|-----------|--------:|----:|----:|
| Redis `update_and_get` (worker's real op) | **3634** | 6.4 ms | 10.5 ms |
| naive Postgres `get_features` | 770 | 22.2 ms | 47.6 ms |

→ **4.7× the throughput**, ~4.5× lower p99; the gap grows with per-user history (Postgres rescans, Redis is flat).

**3) Final full stack** (worker running feature store + rules + Isolation Forest):

| Ingestion throughput | p50 | p95 | p99 | worker backlog after |
|---------------------:|----:|----:|----:|---------------------:|
| **1275 req/s** (0% errors) | 37.9 ms | 56.0 ms | **70.5 ms** | **0** (kept up) |

→ ingestion p99 is unchanged vs. enqueue-only mode even though the worker now runs the
full pipeline — the stream decouples them.

### Reproduce

```bash
# ingestion load test (stream mode, on the compose network):
docker run --rm --network frauddet_default -e BASE_URL=http://api:8000 \
  -v "$PWD/loadtest:/scripts" grafana/k6 run /scripts/ingest_baseline.js

# the sync-vs-stream A/B: recreate the api with INGEST_MODE=sync, re-run, then set it back
INGEST_MODE=sync docker compose up -d --force-recreate api

# feature store A/B (needs a local venv):
python -m bench.feature_store_bench
```

## Development

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt   # (Linux/mac: .venv/bin/pip)
docker compose up -d postgres redis        # tests/bench/simulator need these
python -m pytest -q                         # 32 tests
python -m ml.train                          # retrain the model into ml/model/
```

## Configuration

All settings come from the environment (see `.env.example`) and are centralised in
[`app/config.py`](app/config.py): database/Redis URLs, JWT + client credentials, the
streaming/worker knobs, the rule thresholds & weights, the ML blend, `INGEST_MODE`
(`stream`|`sync`, the A/B switch), and the LLM explainer settings. `.env` is gitignored.

## Project layout

```
app/            FastAPI app, config, auth, DB, Redis
  api/          transactions, health, dashboard (WebSocket)
  pipeline/     producer (XADD), consumer (worker pool + DLQ + reclaim), processing
  features/     feature store: base + Redis (Lua) + naive Postgres + factory
  scoring/      Layer 1 rules, Layer 2 Isolation Forest, scorer
  explain/      swappable LLM explainer (Gemini + template fallback) + consumer
  worker.py     consumer entrypoint
ml/             train.py (Isolation Forest) → ml/model/ (gitignored)
simulator/      Faker-based transaction generator + async runner
dashboard/      plain HTML/JS live feed
loadtest/       k6 script + results
bench/          feature-store A/B benchmark
tests/          32 tests (ingestion, pipeline/DLQ, features, scoring, ML, dashboard, simulator, explain)
```

## LLM explainability

Each flagged transaction gets a plain-English explanation, generated **asynchronously**
off the hot path. It **explains, never decides** (the rules + ML decide); it **degrades
gracefully** (if the LLM call fails, the dashboard still shows the structured rule
breakdown); its **input is structured** (fired rules + magnitudes, not raw JSON); and the
**provider is swappable** behind a clean interface.

By default (`EXPLAIN_PROVIDER=auto` with no key) it uses a deterministic **template**
explainer, so explanations appear out of the box. To use **Google Gemini**, add a free key
to `.env` and restart — no code change:

```bash
# .env  (gitignored — never commit a real key)
EXPLAIN_PROVIDER=auto
GEMINI_API_KEY=your-free-key-from-https://aistudio.google.com/apikey
GEMINI_MODEL=gemini-1.5-flash
```
```bash
docker compose up -d --force-recreate worker   # picks up the key
```

Explanations show in the dashboard's "AI explanation" column and stream in live as they're
generated.
