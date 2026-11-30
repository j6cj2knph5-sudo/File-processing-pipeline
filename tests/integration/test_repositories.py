"""Repository behaviour on a real database: claiming, leases, and step transitions."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from pipeline.db.models import Job, JobStep
from pipeline.db.repositories import jobs as job_repo
from pipeline.db.repositories import steps as step_repo
from pipeline.db.repositories.files import create_file
from pipeline.db.repositories.jobs import ClaimedJob, StepDraft, claim_next, create_job
from pipeline.domain.enums import ErrorType, FileKind, JobStatus, StepStatus
from pipeline.domain.errors import InvalidTransitionError

STEPS = [
    StepDraft(type="validate", params={"expected_type": "csv"}, max_attempts=2),
    StepDraft(type="convert", params={"output_format": "json"}, max_attempts=2),
    StepDraft(type="compress", params={"algorithm": "gzip"}, max_attempts=5),
]


def make_job(session: Session, steps: list[StepDraft] = STEPS, key: str | None = None) -> uuid.UUID:
    file = create_file(
        session,
        kind=FileKind.INPUT,
        storage_path=f"jobs/{uuid.uuid4()}/input/in.csv",
        original_filename="in.csv",
        size=100,
        content_type="text/csv",
        sha256="b" * 64,
    )
    job = create_job(
        session,
        api_key_id="key-1",
        input_file_id=file.id,
        steps=steps,
        max_recoveries=3,
        idempotency_key=key,
    )
    session.commit()
    return job.id


def fetch_job(session: Session, job_id: uuid.UUID) -> Job:
    session.expire_all()
    return session.get(Job, job_id)


def fetch_steps(session: Session, job_id: uuid.UUID) -> list[JobStep]:
    session.expire_all()
    rows = session.query(JobStep).filter(JobStep.job_id == job_id).order_by(JobStep.step_index)
    return list(rows)


def claim(session: Session, worker: str = "worker-a") -> ClaimedJob | None:
    result = claim_next(session, worker_id=worker)
    session.commit()
    return result


class TestCreate:
    def test_job_and_steps_are_stored_in_order(self, db_session: Session) -> None:
        job_id = make_job(db_session)

        job = fetch_job(db_session, job_id)
        assert job.status == JobStatus.PENDING.value
        assert job.lease_token == 0
        assert job.current_step_index == 0
        assert job.pipeline[0] == {"step": "validate", "params": {"expected_type": "csv"}}
        assert len(job.pipeline) == 3

        steps = fetch_steps(db_session, job_id)
        assert [s.type for s in steps] == ["validate", "convert", "compress"]
        assert [s.step_index for s in steps] == [0, 1, 2]
        assert all(s.status == StepStatus.PENDING.value for s in steps)
        assert [s.max_attempts for s in steps] == [2, 2, 5]
        assert all(s.attempt == 0 and s.progress_percent == 0 for s in steps)

    def test_a_job_needs_at_least_one_step(self, db_session: Session) -> None:
        with pytest.raises(ValueError, match="at least one step"):
            make_job(db_session, steps=[])

    def test_storage_round_trip_keeps_params(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        step = fetch_steps(db_session, job_id)[0]
        assert step.params == {"expected_type": "csv"}


class TestClaim:
    def test_claim_takes_the_job_and_fences_it(self, db_session: Session) -> None:
        job_id = make_job(db_session)

        claimed = claim(db_session, "worker-a")

        assert claimed == ClaimedJob(id=job_id, lease_token=1)
        job = fetch_job(db_session, job_id)
        assert job.status == JobStatus.PROCESSING.value
        assert job.worker_id == "worker-a"
        assert job.heartbeat_at is not None
        assert job.started_at is not None

    def test_empty_queue_returns_none(self, db_session: Session) -> None:
        assert claim(db_session) is None

    def test_a_claimed_job_is_not_claimed_again(self, db_session: Session) -> None:
        make_job(db_session)
        assert claim(db_session) is not None
        assert claim(db_session, "worker-b") is None

    def test_oldest_job_is_claimed_first(self, db_session: Session) -> None:
        first = make_job(db_session)
        second = make_job(db_session)
        assert claim(db_session).id == first
        assert claim(db_session).id == second

    def test_job_in_the_future_is_not_claimed(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        later = datetime.now(UTC) + timedelta(hours=1)
        db_session.execute(
            text("UPDATE jobs SET available_at = :t WHERE id = :id"), {"t": later, "id": job_id}
        )
        db_session.commit()
        assert claim(db_session) is None

        db_session.execute(
            text("UPDATE jobs SET available_at = now() - interval '1 second' WHERE id = :id"),
            {"id": job_id},
        )
        db_session.commit()
        assert claim(db_session).id == job_id

    def test_only_pending_jobs_are_claimable(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        db_session.execute(
            text("UPDATE jobs SET status = 'COMPLETED' WHERE id = :id"), {"id": job_id}
        )
        db_session.commit()
        assert claim(db_session) is None

    def test_each_claim_increments_the_lease_token(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        first = claim(db_session)
        assert job_repo.release_for_retry(
            db_session, job_id, first.lease_token, datetime.now(UTC), "boom"
        )
        db_session.commit()

        second = claim(db_session, "worker-b")
        assert second == ClaimedJob(id=job_id, lease_token=2)

    def test_retry_release_makes_the_job_claimable_again(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        first = claim(db_session)
        job_repo.release_for_retry(db_session, job_id, first.lease_token, datetime.now(UTC), "x")
        db_session.commit()
        job = fetch_job(db_session, job_id)
        assert job.status == JobStatus.PENDING.value
        assert job.worker_id is None
        assert claim(db_session, "worker-b").id == job_id


class TestFencing:
    def test_a_worker_that_lost_its_lease_cannot_complete_the_job(
        self, db_session: Session
    ) -> None:
        job_id = make_job(db_session)
        stale = claim(db_session, "worker-a")
        job_repo.release_for_retry(db_session, job_id, stale.lease_token, datetime.now(UTC), "x")
        db_session.commit()
        current = claim(db_session, "worker-b")

        assert not job_repo.mark_completed(db_session, job_id, stale.lease_token, None)
        assert not job_repo.mark_failed(db_session, job_id, stale.lease_token, "late")
        db_session.commit()
        assert fetch_job(db_session, job_id).status == JobStatus.PROCESSING.value

        assert job_repo.mark_completed(db_session, job_id, current.lease_token, None)
        db_session.commit()
        assert fetch_job(db_session, job_id).status == JobStatus.COMPLETED.value

    def test_stale_worker_cannot_start_or_complete_steps(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        stale = claim(db_session, "worker-a")
        job_repo.release_for_retry(db_session, job_id, stale.lease_token, datetime.now(UTC), "x")
        db_session.commit()
        claim(db_session, "worker-b")

        assert not step_repo.start_step(db_session, job_id, stale.lease_token, 0, None)
        db_session.rollback()
        assert fetch_steps(db_session, job_id)[0].status == StepStatus.PENDING.value

    def test_stale_worker_cannot_skip_steps(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        stale = claim(db_session, "worker-a")
        job_repo.release_for_retry(db_session, job_id, stale.lease_token, datetime.now(UTC), "x")
        db_session.commit()
        claim(db_session, "worker-b")

        assert not step_repo.skip_steps_from(db_session, job_id, stale.lease_token, 1)
        db_session.commit()
        assert [s.status for s in fetch_steps(db_session, job_id)] == ["PENDING"] * 3


class TestStepLifecycle:
    def test_step_runs_and_completes(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        held = claim(db_session)

        assert step_repo.start_step(db_session, job_id, held.lease_token, 0, None)
        db_session.commit()
        step = fetch_steps(db_session, job_id)[0]
        assert (step.status, step.attempt) == (StepStatus.RUNNING.value, 1)
        assert fetch_job(db_session, job_id).current_step_index == 0

        assert step_repo.complete_step(
            db_session,
            job_id,
            held.lease_token,
            0,
            output_file_id=None,
            result_meta={"row_count": 7},
            duration_ms=42,
        )
        db_session.commit()
        step = fetch_steps(db_session, job_id)[0]
        assert step.status == StepStatus.COMPLETED.value
        assert step.result_meta == {"row_count": 7}
        assert step.progress_percent == 100
        assert step.duration_ms == 42
        assert step.completed_at is not None

    def test_a_pending_step_cannot_be_completed(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        held = claim(db_session)
        with pytest.raises(InvalidTransitionError):
            step_repo.complete_step(
                db_session, job_id, held.lease_token, 0,
                output_file_id=None, result_meta=None, duration_ms=1,
            )  # fmt: skip

    def test_a_completed_step_cannot_be_started_again(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        held = claim(db_session)
        step_repo.start_step(db_session, job_id, held.lease_token, 0, None)
        step_repo.complete_step(
            db_session, job_id, held.lease_token, 0,
            output_file_id=None, result_meta=None, duration_ms=1,
        )  # fmt: skip
        db_session.commit()
        with pytest.raises(InvalidTransitionError):
            step_repo.start_step(db_session, job_id, held.lease_token, 0, None)
        db_session.rollback()

    def test_transient_retry_keeps_attempt_count_and_records_the_error(
        self, db_session: Session
    ) -> None:
        job_id = make_job(db_session)
        held = claim(db_session)
        step_repo.start_step(db_session, job_id, held.lease_token, 0, None)
        step_repo.retry_step(db_session, job_id, held.lease_token, 0, "webhook 503")
        db_session.commit()

        step = fetch_steps(db_session, job_id)[0]
        assert step.status == StepStatus.PENDING.value
        assert step.attempt == 1
        assert step.error_type == ErrorType.TRANSIENT.value
        assert step.error_message == "webhook 503"

        step_repo.start_step(db_session, job_id, held.lease_token, 0, None)
        db_session.commit()
        assert fetch_steps(db_session, job_id)[0].attempt == 2

    def test_permanent_failure_skips_the_rest(self, db_session: Session) -> None:
        job_id = make_job(db_session)
        held = claim(db_session)
        step_repo.start_step(db_session, job_id, held.lease_token, 0, None)
        step_repo.fail_step(
            db_session, job_id, held.lease_token, 0,
            error_type=ErrorType.PERMANENT, message="line 4: expected 3 fields",
        )  # fmt: skip
        assert step_repo.skip_steps_from(db_session, job_id, held.lease_token, 1)
        assert job_repo.mark_failed(
            db_session, job_id, held.lease_token, "line 4: expected 3 fields"
        )
        db_session.commit()

        steps = fetch_steps(db_session, job_id)
        assert [s.status for s in steps] == ["FAILED", "SKIPPED", "SKIPPED"]
        assert steps[0].error_type == ErrorType.PERMANENT.value
        job = fetch_job(db_session, job_id)
        assert job.status == JobStatus.FAILED.value
        assert job.error_message == "line 4: expected 3 fields"
        assert job.completed_at is not None

    def test_completed_job_clears_its_worker(self, db_session: Session) -> None:
        job_id = make_job(db_session, steps=STEPS[:1])
        held = claim(db_session)
        assert job_repo.mark_completed(db_session, job_id, held.lease_token, None)
        db_session.commit()
        job = fetch_job(db_session, job_id)
        assert job.status == JobStatus.COMPLETED.value
        assert job.worker_id is None
        assert job.heartbeat_at is None


class TestFileReferences:
    def test_file_reference_is_stored_with_its_metadata(self, db_session: Session) -> None:
        row = create_file(
            db_session,
            kind=FileKind.OUTPUT,
            storage_path="jobs/a/l1/out.csv",
            original_filename="out.csv",
            size=5,
            content_type="text/csv",
            sha256="c" * 64,
        )
        db_session.commit()
        assert row.kind == FileKind.OUTPUT.value
        assert row.expires_at is None
        assert row.deleted_at is None

    def test_storage_path_is_unique(self, db_session: Session) -> None:
        from sqlalchemy.exc import IntegrityError

        create_file(
            db_session,
            kind=FileKind.INPUT,
            storage_path="jobs/same/input/x.csv",
            original_filename="x.csv",
            size=1,
            content_type="text/csv",
            sha256="d" * 64,
        )
        with pytest.raises(IntegrityError):
            create_file(
                db_session,
                kind=FileKind.INPUT,
                storage_path="jobs/same/input/x.csv",
                original_filename="x.csv",
                size=1,
                content_type="text/csv",
                sha256="d" * 64,
            )
        db_session.rollback()
