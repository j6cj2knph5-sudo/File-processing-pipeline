"""GET /jobs/{id}: the job, its steps, progress, and the result when it is ready."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends
from sqlalchemy import select
from sqlalchemy.orm import Session

from pipeline.api.deps import Caller, get_caller, get_session
from pipeline.api.schemas import ErrorOut, JobStatus, ResultOut, StepOut
from pipeline.db.models import FileReference, Job, JobStep
from pipeline.domain.enums import JobStatus as JobState
from pipeline.domain.enums import StepStatus
from pipeline.domain.errors import NotFoundError

router = APIRouter()


def owned_job(session: Session, caller: Caller, job_id: UUID) -> Job:
    """Another key's job is reported as missing, so job ids cannot be probed."""
    job = session.get(Job, job_id)
    if job is None or job.api_key_id != caller.api_key_id:
        raise NotFoundError("job not found")
    return job


def owned_steps(session: Session, job_id: UUID) -> list[JobStep]:
    return list(
        session.scalars(
            select(JobStep).where(JobStep.job_id == job_id).order_by(JobStep.step_index)
        )
    )


@router.get("/jobs/{job_id}", response_model=JobStatus)
def get_job(
    job_id: UUID,
    caller: Annotated[Caller, Depends(get_caller)],
    session: Annotated[Session, Depends(get_session)],
) -> JobStatus:
    job = owned_job(session, caller, job_id)
    steps = owned_steps(session, job_id)
    output = None
    if job.status == JobState.COMPLETED.value and job.output_file_id is not None:
        output = session.get(FileReference, job.output_file_id)

    return JobStatus(
        job_id=job.id,
        status=job.status,
        current_step_index=job.current_step_index,
        current_step=_current_step_type(steps, job.current_step_index),
        progress_percent=_progress(job.status, steps),
        created_at=job.created_at,
        started_at=job.started_at,
        completed_at=job.completed_at,
        error=_error(job, steps),
        cancel_requested=job.cancel_requested,
        recovery_count=job.recovery_count,
        result=_result(job, output),
        steps=[_step_out(job.id, step) for step in steps],
    )


def _current_step_type(steps: list[JobStep], index: int) -> str | None:
    return steps[index].type if 0 <= index < len(steps) else None


def _progress(status: str, steps: list[JobStep]) -> float:
    """Share of the pipeline done: completed steps, plus the running step's own percentage."""
    if status == JobState.COMPLETED.value:
        return 100.0
    if not steps:
        return 0.0
    done = sum(1 for s in steps if s.status == StepStatus.COMPLETED.value)
    running = [s.progress_percent for s in steps if s.status == StepStatus.RUNNING.value]
    partial = (running[0] / 100) if running else 0.0
    return round((done + partial) / len(steps) * 100, 1)


def _error(job: Job, steps: list[JobStep]) -> ErrorOut | None:
    if job.status != JobState.FAILED.value:
        return None
    failed = next((s for s in steps if s.status == StepStatus.FAILED.value), None)
    return ErrorOut(
        message=job.error_message or "job failed",
        step_index=failed.step_index if failed else None,
    )


def _result(job: Job, output: FileReference | None) -> ResultOut | None:
    if output is None or job.status != JobState.COMPLETED.value:
        return None
    return ResultOut(
        file_id=output.id,
        download_url=f"/jobs/{job.id}/result",
        size=output.size,
        sha256=output.sha256,
        content_type=output.content_type,
        expires_at=output.expires_at,
    )


def _step_out(job_id: UUID, step: JobStep) -> StepOut:
    has_output = step.output_file_id is not None and step.status == StepStatus.COMPLETED.value
    return StepOut(
        index=step.step_index,
        type=step.type,
        status=step.status,
        attempt=step.attempt,
        max_attempts=step.max_attempts,
        progress_percent=step.progress_percent,
        error_type=step.error_type,
        error_message=step.error_message,
        started_at=step.started_at,
        completed_at=step.completed_at,
        duration_ms=step.duration_ms,
        result_meta=step.result_meta,
        output_url=f"/jobs/{job_id}/steps/{step.step_index}/result" if has_output else None,
    )
