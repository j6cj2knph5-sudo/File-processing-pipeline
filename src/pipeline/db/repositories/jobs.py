"""Jobs: creation, the claim (the queue), and lease-guarded job transitions.

The claim uses `FOR UPDATE SKIP LOCKED`: concurrent workers never wait for each other and never
receive the same job. Claiming increments `lease_token`, which fences every later write by the
previous holder.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import func, select, text, update
from sqlalchemy.orm import Session

from pipeline.db.models import Job, JobStep
from pipeline.domain.enums import JobStatus, StepStatus
from pipeline.domain.state_machine import assert_job_transition


@dataclass(frozen=True)
class StepDraft:
    """One step of a new job, as validated by the API."""

    type: str
    params: dict[str, Any]
    max_attempts: int


@dataclass(frozen=True)
class ClaimedJob:
    id: UUID
    lease_token: int


CLAIM_SQL = text(
    """
    WITH next AS (
        SELECT id FROM jobs
        WHERE status = 'PENDING' AND available_at <= now()
        ORDER BY created_at, id
        FOR UPDATE SKIP LOCKED
        LIMIT 1
    )
    UPDATE jobs AS j
    SET status = 'PROCESSING',
        lease_token = j.lease_token + 1,
        worker_id = :worker_id,
        heartbeat_at = now(),
        started_at = COALESCE(j.started_at, now())
    FROM next
    WHERE j.id = next.id
    RETURNING j.id, j.lease_token
    """
)


def create_job(
    session: Session,
    *,
    api_key_id: str,
    input_file_id: UUID,
    steps: list[StepDraft],
    max_recoveries: int,
    idempotency_key: str | None = None,
    request_fingerprint: str | None = None,
    job_id: UUID | None = None,
) -> Job:
    """Insert the job and its steps in the caller's transaction. The job is claimable at once.

    `job_id` is optional so the caller can pick it in advance (the upload is stored under it).
    """
    if not steps:
        raise ValueError("a job needs at least one step")

    job = Job(
        id=job_id or uuid4(),
        api_key_id=api_key_id,
        idempotency_key=idempotency_key,
        request_fingerprint=request_fingerprint,
        input_file_id=input_file_id,
        pipeline=[{"step": step.type, "params": step.params} for step in steps],
        status=JobStatus.PENDING.value,
        current_step_index=0,
        lease_token=0,
        available_at=func.now(),
        max_recoveries=max_recoveries,
    )
    session.add(job)
    session.add_all(
        JobStep(
            job_id=job.id,
            step_index=index,
            type=step.type,
            params=step.params,
            status=StepStatus.PENDING.value,
            attempt=0,
            max_attempts=step.max_attempts,
            progress_percent=0,
        )
        for index, step in enumerate(steps)
    )
    session.flush()
    return job


def find_by_idempotency_key(session: Session, api_key_id: str, key: str) -> Job | None:
    """The job created with this Idempotency-Key by this API key, if any."""
    return session.execute(
        select(Job).where(Job.api_key_id == api_key_id, Job.idempotency_key == key)
    ).scalar_one_or_none()


def claim_next(session: Session, *, worker_id: str) -> ClaimedJob | None:
    """Atomically take the oldest claimable job. Returns None when the queue is empty."""
    row = session.execute(CLAIM_SQL, {"worker_id": worker_id}).first()
    if row is None:
        return None
    return ClaimedJob(id=row.id, lease_token=row.lease_token)


def holds_lease(session: Session, job_id: UUID, token: int) -> bool:
    """True if `token` is still the current lease on a PROCESSING job."""
    row = session.execute(
        text(
            "SELECT 1 FROM jobs WHERE id = :id AND lease_token = :token AND status = 'PROCESSING'"
        ),
        {"id": job_id, "token": token},
    ).first()
    return row is not None


def set_current_step(session: Session, job_id: UUID, token: int, index: int) -> bool:
    return _fenced_update(
        session,
        job_id,
        token,
        from_status=JobStatus.PROCESSING,
        values={"current_step_index": index},
    )


def mark_completed(session: Session, job_id: UUID, token: int, output_file_id: UUID | None) -> bool:
    assert_job_transition(JobStatus.PROCESSING, JobStatus.COMPLETED)
    return _fenced_update(
        session,
        job_id,
        token,
        from_status=JobStatus.PROCESSING,
        values={
            "status": JobStatus.COMPLETED.value,
            "output_file_id": output_file_id,
            "completed_at": func.now(),
            "worker_id": None,
            "heartbeat_at": None,
        },
    )


def mark_failed(session: Session, job_id: UUID, token: int, message: str) -> bool:
    assert_job_transition(JobStatus.PROCESSING, JobStatus.FAILED)
    return _fenced_update(
        session,
        job_id,
        token,
        from_status=JobStatus.PROCESSING,
        values={
            "status": JobStatus.FAILED.value,
            "error_message": message,
            "completed_at": func.now(),
            "worker_id": None,
            "heartbeat_at": None,
        },
    )


def release_for_retry(
    session: Session, job_id: UUID, token: int, available_at: datetime, message: str
) -> bool:
    """Give the job back to the queue (transient failure). Any worker may pick it up later."""
    assert_job_transition(JobStatus.PROCESSING, JobStatus.PENDING)
    return _fenced_update(
        session,
        job_id,
        token,
        from_status=JobStatus.PROCESSING,
        values={
            "status": JobStatus.PENDING.value,
            "available_at": available_at,
            "error_message": message,
            "worker_id": None,
            "heartbeat_at": None,
        },
    )


def mark_cancelled(session: Session, job_id: UUID, token: int) -> bool:
    """PROCESSING -> CANCELLED, by the worker that saw the cancel request."""
    assert_job_transition(JobStatus.PROCESSING, JobStatus.CANCELLED)
    return _fenced_update(
        session,
        job_id,
        token,
        from_status=JobStatus.PROCESSING,
        values={
            "status": JobStatus.CANCELLED.value,
            "completed_at": func.now(),
            "worker_id": None,
            "heartbeat_at": None,
        },
    )


class CancelOutcome:
    CANCELLED = "cancelled"  # was PENDING: cancelled at once
    REQUESTED = "requested"  # is PROCESSING: the worker will stop it at its next check
    TERMINAL = "terminal"  # already finished, nothing to cancel


def request_cancel(session: Session, job_id: UUID) -> str:
    """Cancel a job if it is still PENDING; otherwise ask a running worker to stop it."""
    pending = session.execute(
        update(Job)
        .where(Job.id == job_id, Job.status == JobStatus.PENDING.value)
        .values(status=JobStatus.CANCELLED.value, completed_at=func.now())
        .execution_options(synchronize_session=False)
    )
    if pending.rowcount == 1:
        session.execute(
            update(JobStep)
            .where(JobStep.job_id == job_id, JobStep.status == StepStatus.PENDING.value)
            .values(status=StepStatus.SKIPPED.value)
            .execution_options(synchronize_session=False)
        )
        return CancelOutcome.CANCELLED

    running = session.execute(
        update(Job)
        .where(Job.id == job_id, Job.status == JobStatus.PROCESSING.value)
        .values(cancel_requested=True)
        .execution_options(synchronize_session=False)
    )
    if running.rowcount == 1:
        return CancelOutcome.REQUESTED
    return CancelOutcome.TERMINAL


class ResumeOutcome:
    RESUMED = "resumed"
    NOT_FAILED = "not_failed"  # only FAILED jobs can be resumed
    EXPIRED = "expired"  # some file the job needs is gone


def resume_job(session: Session, job_id: UUID) -> str:
    """Put a FAILED job back to PENDING. Completed steps are kept and are not run again.

    Also clears `expires_at` on the files the job needs, in the same transaction. Without that, a
    job that failed, was given a retention deadline and then resumed could have its files deleted
    while it is running again (the bug in the plan's section 5.5, fixed here).
    """
    job = session.execute(select(Job).where(Job.id == job_id).with_for_update()).scalar_one()
    if job.status != JobStatus.FAILED.value:
        return ResumeOutcome.NOT_FAILED

    steps = session.scalars(select(JobStep).where(JobStep.job_id == job_id)).all()
    needed = [job.input_file_id] + [
        step.output_file_id
        for step in steps
        if step.status == StepStatus.COMPLETED.value and step.output_file_id is not None
    ]
    gone = session.execute(
        text(
            "SELECT count(*) FROM file_references WHERE id = ANY(:ids) "
            "AND (deleted_at IS NOT NULL OR (expires_at IS NOT NULL AND expires_at < now()))"
        ),
        {"ids": needed},
    ).scalar_one()
    if gone:
        return ResumeOutcome.EXPIRED

    session.execute(
        text("UPDATE file_references SET expires_at = NULL WHERE id = ANY(:ids)"),
        {"ids": needed},
    )
    session.execute(
        update(JobStep)
        .where(
            JobStep.job_id == job_id,
            JobStep.status.in_([StepStatus.FAILED.value, StepStatus.SKIPPED.value]),
        )
        .values(
            status=StepStatus.PENDING.value,
            attempt=0,
            error_type=None,
            error_message=None,
            completed_at=None,
            duration_ms=None,
            progress_percent=0,
        )
        .execution_options(synchronize_session=False)
    )
    first_pending = min(
        step.step_index for step in steps if step.status != StepStatus.COMPLETED.value
    )
    session.execute(
        update(Job)
        .where(Job.id == job_id)
        .values(
            status=JobStatus.PENDING.value,
            current_step_index=first_pending,
            error_message=None,
            completed_at=None,
            recovery_count=0,
            worker_id=None,
            heartbeat_at=None,
            available_at=func.now(),
        )
        .execution_options(synchronize_session=False)
    )
    return ResumeOutcome.RESUMED


def _fenced_update(
    session: Session,
    job_id: UUID,
    token: int,
    *,
    from_status: JobStatus,
    values: dict[str, Any],
) -> bool:
    statement = (
        update(Job)
        .where(Job.id == job_id, Job.lease_token == token, Job.status == from_status.value)
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    return session.execute(statement).rowcount == 1
