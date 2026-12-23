# Evaluation Category Mapping

> Note: Target points reflect the assessment rubric, not awarded scores. Statuses distinguish strictly between unit-verified code and integration/deployment items that require live PostgreSQL, Redis, or external credentials.

| Category | Target pts | Key Source Files | Automated Tests | Status |
|---|---:|---|---|---|
| API design & auth (M1) | 10 | `app/api/dependencies.py`, `app/api/routes/auth.py`, `app/api/routes/eval.py`, `app/core/security.py`, `app/core/errors.py` | `tests/unit/test_core_unit.py`, `tests/contract/test_evaluator_contracts.py`, `tests/integration/test_auth_support_ratelimit.py` | Unit-verified; live DB integration NOT VERIFIED locally |
| State machine & idempotency (M2) | 15 | `app/services/order_service.py`, `app/schemas/orders.py`, `app/models/entities.py`, `migrations/versions/0001_initial_schema.py` | `tests/unit/test_core_unit.py`, `tests/concurrency/test_dispatch_concurrency.py` | Unit-verified; live DB integration NOT VERIFIED locally |
| Location store (M3) | 10 | `app/services/location_service.py`, `app/api/routes/riders.py`, `app/utils/geo.py` | `tests/unit/test_core_unit.py`, `tests/concurrency/test_dispatch_concurrency.py` | Implemented; Redis runtime NOT VERIFIED locally |
| Dispatch under concurrency (M4, G1) | 20 | `app/services/dispatch_service.py`, `app/services/outbox_service.py`, `app/workers/celery_app.py`, `app/workers/dispatch_tasks.py`, `app/workers/maintenance_tasks.py`, `app/workers/outbox_tasks.py` | `tests/concurrency/test_dispatch_concurrency.py` | Implemented; live PG+Redis concurrency NOT VERIFIED locally |
| Realtime tracking & ETA (M5) | 15 | `app/api/routes/tracking.py`, `app/services/tracking_service.py`, `app/services/eta_service.py` | `tests/unit/test_core_unit.py` | Unit-verified; live SSE streaming NOT VERIFIED locally |
| Payment webhook (M6) | 10 | `app/api/routes/payments.py`, `app/services/payment_service.py`, `app/core/security.py`, `scripts/mock_payment.py` | `tests/unit/test_core_unit.py`, `tests/concurrency/test_dispatch_concurrency.py` | Unit-verified; live DB integration NOT VERIFIED locally |
| AI support (M7) | 10 | `app/ai/agent.py`, `app/ai/tools.py`, `app/ai/prompts.py`, `app/ai/delay_classifier.py`, `app/api/routes/support.py` | `tests/unit/test_core_unit.py`, `tests/integration/test_auth_support_ratelimit.py` | Unit-verified; live Gemini API NOT VERIFIED (no key configured) |
| Engineering & simulator (G2) | 10 | `Dockerfile`, `docker-compose.yml`, `.github/workflows/ci.yml`, `railway.json`, `scripts/simulator.py`, `scripts/smoke_test.py`, `scripts/benchmark.py`, `docs/*` | GitHub Actions CI | Ready; remote deploy & benchmark pending live infra |
| Bonus features (B1, B2, B3) | 30 | `app/services/batching_service.py`, `app/services/surge_service.py`, `app/core/rate_limit.py`, `app/api/routes/admin.py` | `tests/unit/test_core_unit.py` | B1/B2 unit-verified; B3 Redis Lua ready (NOT VERIFIED locally) |
| **Total target** | **130** | | | |
