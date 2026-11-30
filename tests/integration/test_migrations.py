from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import inspect
from sqlalchemy.engine import Engine

from db_helpers import alembic_config
from pipeline.db import models  # noqa: F401 - registers the tables
from pipeline.db.base import Base


def test_models_match_the_migrated_schema(engine: Engine) -> None:
    """Drift check: if a model changes without a migration, this fails."""
    with engine.connect() as conn:
        differences = compare_metadata(MigrationContext.configure(conn), Base.metadata)
    assert differences == []


def test_all_tables_exist(engine: Engine) -> None:
    tables = set(inspect(engine).get_table_names())
    assert {"file_references", "jobs", "job_steps"} <= tables


def test_downgrade_then_upgrade_again(database_url: str, engine: Engine) -> None:
    config = alembic_config(database_url)
    command.downgrade(config, "base")
    assert "jobs" not in set(inspect(engine).get_table_names())
    command.upgrade(config, "head")
    assert "jobs" in set(inspect(engine).get_table_names())
