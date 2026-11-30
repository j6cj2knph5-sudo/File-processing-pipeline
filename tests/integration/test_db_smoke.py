"""T0 smoke test: the Postgres from docker-compose is reachable and is version 16."""

import os

import psycopg

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg://pipeline:pipeline@localhost:5432/pipeline"
)


def _psycopg_dsn(url: str) -> str:
    """psycopg wants `postgresql://`, SQLAlchemy URLs carry a `+psycopg` driver suffix."""
    return url.replace("+psycopg", "", 1)


def test_postgres_is_reachable() -> None:
    with psycopg.connect(_psycopg_dsn(DATABASE_URL)) as conn:
        version = conn.execute("SHOW server_version").fetchone()[0]
    assert version.startswith("16")
