#!/usr/bin/env bash
# Lightweight multi-process supervisor for Render free-tier single Docker Web Service.
# Runs:
#   1. Outbox relay (python -m app.workers.outbox_tasks)
#   2. Celery worker + embedded Beat scheduler (--pool=solo --concurrency=1 -B)
#   3. Uvicorn FastAPI server (--workers 1)
#
# Exits non-zero if ANY critical process exits so Render restarts the container cleanly.

set -Eeuo pipefail

export PYTHONPATH="/app"
export PORT="${PORT:-10000}"
export CELERY_POOL="${CELERY_POOL:-solo}"
export CELERY_CONCURRENCY="${CELERY_CONCURRENCY:-1}"
export CELERY_LOGLEVEL="${CELERY_LOGLEVEL:-warning}"
export UVICORN_LOGLEVEL="${UVICORN_LOGLEVEL:-info}"

PIDS=()
NAMES=()
SHUTTING_DOWN=0

log() {
  printf '{"level":"INFO","component":"start-render","message":"%s"}\n' "$1"
}

err() {
  printf '{"level":"ERROR","component":"start-render","message":"%s"}\n' "$1" >&2
}

# 1. Validate required configuration
for var in DATABASE_URL REDIS_URL JWT_SECRET PAYMENT_WEBHOOK_SECRET; do
  if [ -z "${!var:-}" ]; then
    err "Missing required environment variable: ${var}"
    exit 1
  fi
done

if [ -z "${CELERY_BROKER_URL:-}" ]; then
  export CELERY_BROKER_URL="${REDIS_URL}"
fi

# 2-4. Single-process bootstrap: wait for DB/Redis, apply Alembic migrations once, recover state
log "Running bootstrap (dependency wait + Alembic upgrade + startup recovery)..."
python /app/scripts/recover_on_startup.py bootstrap

cleanup() {
  if [ "${SHUTTING_DOWN}" -eq 1 ]; then
    return
  fi
  SHUTTING_DOWN=1
  log "Shutdown signal received; stopping child processes gracefully..."
  for pid in "${PIDS[@]:-}"; do
    if [ -n "${pid}" ] && kill -0 "${pid}" 2>/dev/null; then
      kill -TERM "${pid}" 2>/dev/null || true
    fi
  done

  # Wait up to 12 seconds for clean exit, then force-kill stragglers to avoid orphans
  local deadline=$((SECONDS + 12))
  while [ "${SECONDS}" -lt "${deadline}" ]; do
    local alive=0
    for pid in "${PIDS[@]:-}"; do
      if [ -n "${pid}" ] && kill -0 "${pid}" 2>/dev/null; then
        alive=1
      fi
    done
    [ "${alive}" -eq 0 ] && break
    sleep 0.5
  done

  for pid in "${PIDS[@]:-}"; do
    if [ -n "${pid}" ] && kill -0 "${pid}" 2>/dev/null; then
      kill -KILL "${pid}" 2>/dev/null || true
    fi
  done
  wait || true
  log "All child processes stopped."
}

trap cleanup SIGTERM SIGINT

# 5. Start outbox relay
log "Starting outbox relay..."
python -m app.workers.outbox_tasks &
PIDS+=($!)
NAMES+=("outbox-relay")

# 6. Start Celery worker + embedded Beat scheduler in ONE Python process to fit 512MB RAM
log "Starting Celery worker + Beat (pool=${CELERY_POOL}, concurrency=${CELERY_CONCURRENCY})..."
celery -A app.workers.celery_app:celery_app worker \
  --pool="${CELERY_POOL}" \
  --concurrency="${CELERY_CONCURRENCY}" \
  --loglevel="${CELERY_LOGLEVEL}" \
  --without-heartbeat \
  --without-mingle \
  --without-gossip \
  -Q dispatch,maintenance \
  -B \
  --schedule=/tmp/celerybeat-schedule &
PIDS+=($!)
NAMES+=("celery-worker-beat")

# 7. Start Uvicorn (single worker on Render free tier: 512MB RAM / 0.1 CPU)
log "Starting Uvicorn API on 0.0.0.0:${PORT}..."
uvicorn app.main:app \
  --host 0.0.0.0 \
  --port "${PORT}" \
  --workers 1 \
  --proxy-headers \
  --forwarded-allow-ips='*' \
  --timeout-keep-alive 75 \
  --no-access-log \
  --log-level "${UVICORN_LOGLEVEL}" &
PIDS+=($!)
NAMES+=("uvicorn-api")

# 8. Supervise all child processes using wait -n (event-driven, zero busy polling)
EXIT_CODE=0
set +e
wait -n "${PIDS[@]}"
EXIT_CODE=$?
set -e

DEAD_NAME="unknown"
for idx in "${!PIDS[@]}"; do
  if ! kill -0 "${PIDS[$idx]}" 2>/dev/null; then
    DEAD_NAME="${NAMES[$idx]}"
    break
  fi
done

if [ "${SHUTTING_DOWN}" -eq 0 ]; then
  err "Critical process exited unexpectedly: ${DEAD_NAME} (exit=${EXIT_CODE}). Terminating container."
  cleanup
  exit "${EXIT_CODE:-1}"
fi

cleanup
exit 0
