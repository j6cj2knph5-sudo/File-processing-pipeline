.PHONY: install lint fmt test test-fast test-unit test-integration test-local migrate db-up db-down db-reset up down logs sample-data

install:            ## create .venv and install the locked dependencies
	uv sync

lint:               ## static checks (must stay clean)
	uv run ruff check . && uv run ruff format --check .

fmt:                ## auto-format and auto-fix
	uv run ruff format . && uv run ruff check --fix .

test:               ## the whole suite inside the test container (unit + integration + slow)
	docker compose --profile test run --rm --build tests

test-fast:          ## everything except the slow large-file test, on the host
	uv run pytest -m "not slow"

test-unit:          ## no database needed
	uv run pytest tests/unit

test-integration:   ## needs Postgres: `make db-up` first
	uv run pytest tests/integration -m "not slow"

test-local:         ## everything, on the host (needs Postgres)
	uv run pytest

migrate:            ## apply database migrations (needs Postgres up)
	uv run alembic upgrade head

up:                 ## start the whole stack (api on :8000)
	docker compose up -d --build --wait api worker reaper cleaner

down:               ## stop the stack (volumes are kept)
	docker compose down

logs:               ## follow the logs of every service
	docker compose logs -f

db-up:              ## start Postgres and wait until healthy
	docker compose up -d --wait postgres

db-down:
	docker compose stop postgres

db-reset:           ## destroy the database volume (data loss!)
	docker compose down -v

sample-data:        ## write sample inputs (good and broken) into ./samples
	python3 scripts/generate_sample_data.py --out samples  # standard library only, no uv needed
