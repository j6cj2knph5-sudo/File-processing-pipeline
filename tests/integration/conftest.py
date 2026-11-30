"""Integration fixtures: a real Postgres (from docker compose), migrated once per run.

Every test starts from empty tables, so tests are independent of each other and of order.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.orm import Session, sessionmaker

from db_helpers import alembic_config
from pipeline.config import get_settings
from pipeline.db.session import make_engine, make_session_factory
from pipeline_system import System

TEST_DATABASE_NAME = "pipeline_test"


def _ensure_test_database(url: str) -> str:
    """Create the test database if needed and return its URL.

    The tests must never share a database with the running stack: a live worker claims any
    PENDING job it sees, and would steal jobs from a test run (this happened once, see
    DECISIONS.md, testing).
    """
    target = make_url(url).set(database=TEST_DATABASE_NAME)
    admin = create_engine(make_url(url).set(database="postgres"), isolation_level="AUTOCOMMIT")
    try:
        with admin.connect() as conn:
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :name"),
                {"name": TEST_DATABASE_NAME},
            ).first()
            if exists is None:
                conn.execute(text(f'CREATE DATABASE "{TEST_DATABASE_NAME}"'))
    finally:
        admin.dispose()
    return target.render_as_string(hide_password=False)


@pytest.fixture(scope="session")
def database_url() -> str:
    return _ensure_test_database(get_settings().database_url)


@pytest.fixture(scope="session")
def engine(database_url: str) -> Iterator[Engine]:
    eng = make_engine(database_url)
    yield eng
    eng.dispose()


@pytest.fixture(scope="session", autouse=True)
def migrated(database_url: str) -> None:
    command.upgrade(alembic_config(database_url), "head")


@pytest.fixture(scope="session")
def session_factory(engine: Engine) -> sessionmaker[Session]:
    return make_session_factory(engine)


@pytest.fixture
def db_session(engine: Engine, session_factory: sessionmaker[Session]) -> Iterator[Session]:
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE job_steps, jobs, file_references RESTART IDENTITY CASCADE"))
    session = session_factory()
    yield session
    session.rollback()
    session.close()


@pytest.fixture
def system(database_url: str, tmp_path: Path, db_session) -> System:
    sys = System(database_url, tmp_path / "store")
    yield sys
    sys.client.close()
