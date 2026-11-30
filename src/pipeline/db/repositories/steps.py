"""Job steps: step-level transitions, each fenced by the job's lease token."""

from typing import Any
from uuid import UUID

from sqlalchemy import exists, func, update
from sqlalchemy.orm import Session

from pipeline.db.models import Job, JobStep
from pipeline.db.repositories.jobs import holds_lease, set_current_step
from pipeline.domain.enums import ErrorType, JobStatus, StepStatus
from pipeline.domain.errors import InvalidTransitionError
from pipeline.domain.state_machine import assert_step_transition


def start_step(
    session: Session, job_id: UUID, token: int, index: int, input_file_id: UUID | None
) -> bool:
    """PENDING -> RUNNING, and point the job at this step. Caller rolls back on False."""
    assert_step_transition(StepStatus.PENDING, StepStatus.RUNNING)
    started = _fenced_step_update(
        session,
        job_id,
        token,
        index,
        from_status=StepStatus.PENDING,
        values={
            "status": StepStatus.RUNNING.value,
            "attempt": JobStep.attempt + 1,
            "started_at": func.now(),
            "completed_at": None,
            "error_message": None,
            "error_type": None,
            "progress_percent": 0,
            "input_file_id": input_file_id,
        },
    )
    return started and set_current_step(session, job_id, token, index)


def complete_step(
    session: Session,
    job_id: UUID,
    token: int,
    index: int,
    *,
    output_file_id: UUID | None,
    result_meta: dict[str, Any] | None,
    duration_ms: int,
) -> bool:
    assert_step_transition(StepStatus.RUNNING, StepStatus.COMPLETED)
    return _fenced_step_update(
        session,
        job_id,
        token,
        index,
        from_status=StepStatus.RUNNING,
        values={
            "status": StepStatus.COMPLETED.value,
            "output_file_id": output_file_id,
            "result_meta": result_meta,
            "progress_percent": 100,
            "completed_at": func.now(),
            "duration_ms": duration_ms,
        },
    )


def fail_step(
    session: Session,
    job_id: UUID,
    token: int,
    index: int,
    *,
    error_type: ErrorType,
    message: str,
) -> bool:
    assert_step_transition(StepStatus.RUNNING, StepStatus.FAILED)
    return _fenced_step_update(
        session,
        job_id,
        token,
        index,
        from_status=StepStatus.RUNNING,
        values={
            "status": StepStatus.FAILED.value,
            "error_type": error_type.value,
            "error_message": message,
            "completed_at": func.now(),
        },
    )


def retry_step(session: Session, job_id: UUID, token: int, index: int, message: str) -> bool:
    """RUNNING -> PENDING after a transient error; the attempt count is kept."""
    assert_step_transition(StepStatus.RUNNING, StepStatus.PENDING)
    return _fenced_step_update(
        session,
        job_id,
        token,
        index,
        from_status=StepStatus.RUNNING,
        values={
            "status": StepStatus.PENDING.value,
            "error_type": ErrorType.TRANSIENT.value,
            "error_message": message,
            "completed_at": None,
        },
    )


def skip_steps_from(session: Session, job_id: UUID, token: int, index: int) -> bool:
    """PENDING or RUNNING -> SKIPPED for every step at or after `index`.

    RUNNING is included for cancellation, which interrupts the step that is running.
    False if the lease was lost.
    """
    if not holds_lease(session, job_id, token):
        return False
    session.execute(
        update(JobStep)
        .where(
            JobStep.job_id == job_id,
            JobStep.step_index >= index,
            JobStep.status.in_([StepStatus.PENDING.value, StepStatus.RUNNING.value]),
        )
        .values(status=StepStatus.SKIPPED.value)
        .execution_options(synchronize_session=False)
    )
    return True


def _fenced_step_update(
    session: Session,
    job_id: UUID,
    token: int,
    index: int,
    *,
    from_status: StepStatus,
    values: dict[str, Any],
) -> bool:
    lease_held = exists().where(
        Job.id == job_id,
        Job.lease_token == token,
        Job.status == JobStatus.PROCESSING.value,
    )
    statement = (
        update(JobStep)
        .where(
            JobStep.job_id == job_id,
            JobStep.step_index == index,
            JobStep.status == from_status.value,
            lease_held,
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    if session.execute(statement).rowcount == 1:
        return True
    if holds_lease(session, job_id, token):
        # The lease is ours, so the step is simply in the wrong state: a bug in the caller,
        # not a lost lease. Raise instead of returning False, which means "lease lost".
        raise InvalidTransitionError(
            f"step {index} is not {from_status.value}; the change was not applied"
        )
    return False
