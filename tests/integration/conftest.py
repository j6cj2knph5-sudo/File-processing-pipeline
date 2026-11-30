"""Integration fixtures: a real Postgres (from docker compose), migrated once per run.

Every test starts from empty tables, so tests are independent of each other and of order.
"""

from collections.abc import Iterator

import pytest
from alembic import command
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from db_helpers import alembic_config
from pipeline.config import get_settings
from pipeline.db.session import make_engine, make_session_factory


@pytest.fixture(scope="session")
def database_url() -> str:
    return get_settings().database_url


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
