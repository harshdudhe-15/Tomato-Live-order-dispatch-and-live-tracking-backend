# Testing Guide

## Test Layers

| Directory | Scope | Dependencies |
|---|---|---|
| `tests/unit/` | Security/JWT/HMAC, Pydantic aliases & conflicts, state machine authorization, Haversine/ETA/smoothing, batching permutations, surge scoring, SSE formatting, deterministic support answers | None (pure in-memory) |
| `tests/contract/` | Every mandatory evaluator endpoint path and exact response field | PostgreSQL + Redis |
| `tests/integration/` | IDOR checks, cross-customer rejection, AI support fallback & mocked LLM tool calling, validation error envelope | PostgreSQL + Redis |
| `tests/concurrency/` | 20 concurrent identical orders, 5 concurrent dispatch workers, 20 parallel offer acceptances, expired offer before cleanup, webhook replay/forgery/mismatch, race-safe offline eviction | PostgreSQL + Redis |

## Running Locally

```bash
# Unit tests only (no DB/Redis required)
pytest tests/unit -v

# Full suite (requires running PostgreSQL + Redis)
export TEST_DATABASE_URL=postgresql+asyncpg://tomato:tomato@localhost:5432/tomato
export TEST_REDIS_URL=redis://localhost:6379/15
pytest --cov=app --cov-report=term-missing
```

## Load & Stress Simulation

```bash
# Default G2 profile: 100 riders, 200 orders in 120s
python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 200 --duration 120

# Evaluator stress profile: 100 riders, 300 orders in 120s + race/replay/forgery
python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 300 --duration 120 \
  --race-accept --duplicate-orders --duplicate-webhooks --forged-webhooks
```
