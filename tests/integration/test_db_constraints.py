"""The database itself refuses bad data, even if the application code forgets to check."""

import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from pipeline.db.repositories.files import create_file
from pipeline.db.repositories.jobs import StepDraft, create_job
from pipeline.domain.enums import FileKind

DRAFT = [StepDraft(type="validate", params={"expected_type": "csv"}, max_attempts=2)]


def make_file(session: Session) -> uuid.UUID:
    row = create_file(
        session,
        kind=FileKind.INPUT,
        storage_path=f"jobs/x/input/{uuid.uuid4()}.csv",
        original_filename="in.csv",
        size=10,
        content_type="text/csv",
        sha256="a" * 64,
    )
    return row.id


def new_job(session: Session, **kwargs) -> uuid.UUID:
    job = create_job(
        session,
        api_key_id=kwargs.pop("api_key_id", "key-1"),
        input_file_id=make_file(session),
        steps=DRAFT,
        max_recoveries=3,
        **kwargs,
    )
    return job.id


def test_job_status_must_be_a_known_value(db_session: Session) -> None:
    job_id = new_job(db_session)
    db_session.commit()
    with pytest.raises(IntegrityError, match="status_valid"):
        db_session.execute(text("UPDATE jobs SET status = 'BOGUS' WHERE id = :id"), {"id": job_id})
        db_session.flush()
    db_session.rollback()


def test_file_kind_must_be_a_known_value(db_session: Session) -> None:
    with pytest.raises(IntegrityError, match="kind_valid"):
        db_session.execute(
            text(
                "INSERT INTO file_references (id, kind, storage_path, original_filename, size, "
                "content_type, sha256) VALUES (:id, 'NOPE', 'p', 'f', 1, 't', :sha)"
            ),
            {"id": uuid.uuid4(), "sha": "a" * 64},
        )
    db_session.rollback()


def test_progress_must_be_between_0_and_100(db_session: Session) -> None:
    job_id = new_job(db_session)
    db_session.commit()
    with pytest.raises(IntegrityError, match="progress_range"):
        db_session.execute(
            text("UPDATE job_steps SET progress_percent = 101 WHERE job_id = :id"), {"id": job_id}
        )
    db_session.rollback()


def test_same_idempotency_key_for_the_same_api_key_is_refused(db_session: Session) -> None:
    new_job(db_session, api_key_id="key-1", idempotency_key="order-7")
    db_session.commit()
    with pytest.raises(IntegrityError, match="uq_jobs_api_key_idempotency"):
        new_job(db_session, api_key_id="key-1", idempotency_key="order-7")
    db_session.rollback()


def test_same_idempotency_key_for_different_keys_is_fine(db_session: Session) -> None:
    new_job(db_session, api_key_id="key-1", idempotency_key="order-7")
    new_job(db_session, api_key_id="key-2", idempotency_key="order-7")
    db_session.commit()


def test_jobs_without_idempotency_key_never_collide(db_session: Session) -> None:
    new_job(db_session)
    new_job(db_session)
    db_session.commit()


def test_job_must_reference_an_existing_input_file(db_session: Session) -> None:
    from pipeline.db.models import Job

    db_session.add(
        Job(
            id=uuid.uuid4(),
            api_key_id="k",
            input_file_id=uuid.uuid4(),  # no such file
            pipeline=[],
            max_recoveries=3,
        )
    )
    with pytest.raises(IntegrityError, match="foreign key"):
        db_session.commit()
    db_session.rollback()


def test_deleting_a_job_deletes_its_steps(db_session: Session) -> None:
    job_id = new_job(db_session)
    db_session.commit()
    db_session.execute(text("DELETE FROM jobs WHERE id = :id"), {"id": job_id})
    db_session.commit()
    remaining = db_session.execute(
        text("SELECT count(*) FROM job_steps WHERE job_id = :id"), {"id": job_id}
    ).scalar_one()
    assert remaining == 0
