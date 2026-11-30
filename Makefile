.PHONY: install lint fmt test-unit test-integration migrate db-up db-down db-reset

install:            ## create .venv and install locked dependencies
	uv sync

lint:               ## static checks (must stay clean)
	uv run ruff check . && uv run ruff format --check .

fmt:                ## auto-format and auto-fix
	uv run ruff format . && uv run ruff check --fix .

test-unit:          ## no Docker needed
	uv run pytest tests/unit

test-integration:   ## needs Postgres: `make db-up` first
	uv run pytest tests/integration

migrate:            ## apply database migrations (needs Postgres up)
	uv run alembic upgrade head

db-up:              ## start Postgres and wait until healthy
	docker compose up -d --wait postgres

db-down:
	docker compose stop postgres

db-reset:           ## destroy the DB volume (data loss!)
	docker compose down -v
