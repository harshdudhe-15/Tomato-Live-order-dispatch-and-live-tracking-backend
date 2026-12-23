.PHONY: up down logs migrate test lint smoke sim stress

up:
	docker compose up --build -d

down:
	docker compose down -v

logs:
	docker compose logs -f api worker outbox-relay scheduler

migrate:
	alembic upgrade head

test:
	pytest --cov=app --cov-report=term-missing

lint:
	ruff check app tests scripts

smoke:
	python scripts/smoke_test.py --base-url http://localhost:8000

sim:
	python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 200 --duration 120

stress:
	python scripts/simulator.py --base-url http://localhost:8000 --riders 100 --orders 300 --duration 120 --race-accept --duplicate-orders --duplicate-webhooks --forged-webhooks
