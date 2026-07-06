# Convenience targets over the documented `vpipe` CLI and pytest.
# All targets honour APP_PROFILE (default: local).
APP_PROFILE ?= local
export APP_PROFILE

.PHONY: install migrate seed run-relay run-engine run-worker serve \
        test test-unit test-integration test-e2e lint-imports up down

install:
	pip install -e ".[dev]"

migrate:
	vpipe migrate

seed:
	vpipe seed

run-relay:
	vpipe run-relay

run-engine:
	vpipe run-engine

# Usage: make run-worker TYPE=library_scanner
run-worker:
	vpipe run-worker $(TYPE)

serve:
	uvicorn vpipe.interfaces.main:app --reload

test:
	python -m pytest -q

test-unit:
	python -m pytest tests/unit -q

test-integration:
	python -m pytest tests/integration -q

test-e2e:
	python -m pytest tests/e2e -q

lint-imports:
	lint-imports

up:
	docker compose up -d

down:
	docker compose down
