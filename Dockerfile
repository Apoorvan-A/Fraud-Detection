# Single image shared by the API and the worker — "one service plus a worker process".
FROM python:3.10-slim

# No .pyc files; unbuffered stdout so logs show up immediately in `docker logs`.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install dependencies first so this layer is cached unless requirements.txt changes
# (code changes then don't trigger a full reinstall).
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Bake in the application code + schema + dashboard + ML training code so the image runs
# standalone (the compose file also bind-mounts these in dev for live-edit without
# rebuilds). The trained model itself is gitignored/dockerignored and provided at runtime.
COPY app ./app
COPY schema.sql ./schema.sql
COPY dashboard ./dashboard
COPY ml ./ml
COPY simulator ./simulator

EXPOSE 8000
# Default command = the API. The worker service overrides this in docker-compose.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
