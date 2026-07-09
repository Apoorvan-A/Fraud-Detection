"""Fraud detection service package.

Two entrypoints share this package (one service plus a worker process, no microservice
split):
  - app.main:app    -> the FastAPI ingestion API (+ dashboard WebSocket)
  - app.worker      -> the Redis Streams consumer
"""

__version__ = "0.1.0"
