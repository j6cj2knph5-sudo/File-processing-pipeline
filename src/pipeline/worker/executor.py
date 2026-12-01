"""Runs one claimed job, step by step.

Each step is committed on its own:
  start (RUNNING) -> run (writes a temp file) -> register output + COMPLETED, in one transaction.
Every write is fenced by the lease token. When the lease is lost the worker stops at once and
removes the output of the step it was running; the worker that took over decides what happens.

Failures:
  permanent (bad data, bad params)  -> step FAILED, later steps SKIPPED, job FAILED
  transient (unexpected, disk full) -> step back to PENDING, job back to the queue after a backoff,
                                       until the step's attempts run out; then as permanent
  input file missing or modified    -> permanent (size and sha256 are checked before each step)
  cancel requested                  -> running step and later steps SKIPPED, job CANCELLED

A job that was partly run before resumes from the first step that is not COMPLETED, using the
output of the last completed step as its input.
"""

import time
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from uuid import UUID

from sqlalchemy import func
from sqlalchemy.orm import Session, sessionmaker

from pipeline.db.models import FileReference, Job, JobStep
from pipeline.db.repositories import jobs as job_repo
from pipeline.db.repositories import steps as step_repo
from pipeline.db.repositories.files import create_file, promote_to_output
from pipeline.domain.enums import ErrorType, FileKind, FileType, StepStatus
from pipeline.domain.errors import (
    IncompatibleStepError,
    PermanentStepError,
    StepInterruptedError,
    TransientStepError,
)
from pipeline.domain.pipeline_spec import PipelineSpec, StepSpec
from pipeline.logging import get_logger, job_context
from pipeline.steps.base import StepContext, StepResult
from pipeline.steps.chain import check_step
from pipeline.steps.registry import get_runner, runner_class
from pipeline.storage import paths
from pipeline.storage.local import LocalStorage, check_integrity, is_disk_full
from pipeline.worker.backoff import RetryPolicy
from pipeline.worker.monitor import REASON_CANCEL, REASON_TIMEOUT, LeaseMonitor
from pipeline.worker.progress import CompositeProgress, StepProgress

log = get_logger(__name__)
INTERMEDIATE_EXTENSION = "bin"  # the real type is known only after the step runs; kept in the DB


@dataclass(frozen=True)
class _Current:
    """The file the next step reads from."""

    file_id: UUID
    path: Path
    file_type: FileType
    size: int  # as recorded in `files`; checked before the step reads the file
    sha256: str


@dataclass(frozen=True)
class _Settings:
    policy: RetryPolicy
    monitor: LeaseMonitor
    progress_interval: float


def execute_job(
    job_id: UUID,
    lease_token: int,
    session_factory: sessionmaker[Session],
    storage: LocalStorage,
    policy: RetryPolicy | None = None,
    heartbeat_interval: float = 10.0,
    stall_timeout: float = 120.0,
    progress_interval: float = 2.0,
    step_timeout: float = 900.0,
) -> None:
    """Run the job until it is COMPLETED, FAILED, CANCELLED, requeued, or the lease is lost."""
    monitor = LeaseMonitor(
        session_factory,
        job_id,
        lease_token,
        heartbeat_interval,
        stall_timeout,
        step_timeout=step_timeout,
    )
    options = _Settings(policy or RetryPolicy(), monitor, progress_interval)
    with job_context(job_id=str(job_id), lease_token=lease_token):
        monitor.start()
        try:
            spec, current, start = _resume_point(session_factory, job_id, storage)
            log.info("job.started", first_step=start, steps=len(spec.pipeline))

            for index in range(start, len(spec.pipeline)):
                next_file = _run_step(
                    session_factory, storage, job_id, lease_token, index, spec.pipeline[index],
                    current, options,
                )  # fmt: skip
                if next_file is None:
                    return  # failed, cancelled, requeued (all recorded) or lease lost
                current = next_file

            _complete(session_factory, job_id, lease_token, current)
        finally:
            monitor.stop()


def _resume_point(
    session_factory: sessionmaker[Session], job_id: UUID, storage: LocalStorage
) -> tuple[PipelineSpec, _Current, int]:
    with session_factory() as session:
        job = session.get(Job, job_id)
        if job is None:
            raise LookupError(f"job {job_id} does not exist")
        spec = PipelineSpec.model_validate({"pipeline": job.pipeline})
        steps = (
            session.query(JobStep).filter(JobStep.job_id == job_id).order_by(JobStep.step_index)
        ).all()

        current = _file_state(session, job.input_file_id, storage)
        start = 0
        for step in steps:
            if step.status != StepStatus.COMPLETED.value:
                break
            if step.output_file_id is not None:
                current = _file_state(session, step.output_file_id, storage)
            start += 1
    return spec, current, start


def _file_state(session: Session, file_id: UUID, storage: LocalStorage) -> _Current:
    row = session.get(FileReference, file_id)
    if row is None:
        raise LookupError(f"file {file_id} does not exist")
    return _Current(
        file_id=row.id,
        path=storage.resolve(row.storage_path),
        file_type=FileType.from_mime(row.content_type),
        size=row.size,
        sha256=row.sha256,
    )


def _run_step(
    session_factory: sessionmaker[Session],
    storage: LocalStorage,
    job_id: UUID,
    token: int,
    index: int,
    step: StepSpec,
    current: _Current,
    options: _Settings,
) -> _Current | None:
    """Run one step. Returns the file for the next step, or None if the job stopped here."""
    with job_context(step_index=index, step_type=step.step):
        options.monitor.begin_step()  # a new step starts with fresh stall and timeout clocks
        if not _start(session_factory, job_id, token, index, current.file_id):
            return None
        attempt, max_attempts = _attempts(session_factory, job_id, index)

        # Checked after the step starts, so an input mismatch is recorded as a failure of a step
        # that ran (RUNNING -> FAILED), rather than a change to a step that never started.
        try:
            check_step(index, current.file_type, step)
        except IncompatibleStepError as e:
            _fail(session_factory, job_id, token, index, ErrorType.PERMANENT, e.message)
            return None

        # The bytes must be the ones recorded when the file was written. Retrying cannot bring
        # back a deleted or altered file, so a mismatch is permanent.
        if (problem := check_integrity(current.path, current.size, current.sha256)) is not None:
            _fail(session_factory, job_id, token, index, ErrorType.PERMANENT, problem)
            return None

        try:
            runner = get_runner(step.step)
        except KeyError:
            _fail(
                session_factory, job_id, token, index, ErrorType.PERMANENT,
                f"step '{step.step}' is not available in this version of the worker",
            )  # fmt: skip
            return None

        output_rel = paths.step_output_path(job_id, token, index, step.step, INTERMEDIATE_EXTENSION)
        ctx = StepContext(
            input_path=current.path,
            input_type=current.file_type,
            output_path=storage.resolve(output_rel),
            params=step.params,
            progress=CompositeProgress(
                options.monitor,
                StepProgress(
                    session_factory,
                    job_id,
                    token,
                    index,
                    input_size=current.path.stat().st_size,
                    interval=options.progress_interval,
                ),
            ),
            should_stop=options.monitor.should_stop,
            job_id=job_id,
        )
        started = time.monotonic()
        try:
            result: StepResult = runner.run(ctx)
        except StepInterruptedError:
            if options.monitor.reason == REASON_TIMEOUT:
                _transient(
                    session_factory, job_id, token, index, attempt, max_attempts,
                    "step exceeded its time limit",
                    options, step, current,
                )  # fmt: skip
                return None
            return _interrupted(session_factory, job_id, token, index, options.monitor.reason)
        except PermanentStepError as e:
            _give_up(
                session_factory, job_id, token, index, step, current, ErrorType.PERMANENT, str(e)
            )
            return None
        except TransientStepError as e:
            _transient(
                session_factory, job_id, token, index, attempt, max_attempts, str(e), options,
                step, current,
            )  # fmt: skip
            return None
        except Exception as e:
            # Treated as transient, until the attempt limit turns it into a failure. A full disk
            # gets its own message: space may be freed (the cleaner runs), so a retry can work.
            if is_disk_full(e):
                log.warning("step.disk_full", error=str(e))
                message = "disk full"
            else:
                log.exception("step.internal_error")
                message = "internal error"
            _transient(
                session_factory, job_id, token, index, attempt, max_attempts,
                message, options, step, current,
            )  # fmt: skip
            return None

        duration_ms = round((time.monotonic() - started) * 1000)
        return _commit_step(
            session_factory, storage, job_id, token, index, step, current, result, output_rel,
            duration_ms,
        )  # fmt: skip


def _start(
    session_factory: sessionmaker[Session],
    job_id: UUID,
    token: int,
    index: int,
    input_file_id: UUID,
) -> bool:
    with session_factory() as session:
        started = step_repo.start_step(session, job_id, token, index, input_file_id)
        if not started:
            session.rollback()
            log.warning("lease.lost", phase="start_step")
            return False
        session.commit()
    log.info("step.started")
    return True


def _attempts(session_factory: sessionmaker[Session], job_id: UUID, index: int) -> tuple[int, int]:
    with session_factory() as session:
        step = session.get(JobStep, (job_id, index))
        return step.attempt, step.max_attempts


def _commit_step(
    session_factory: sessionmaker[Session],
    storage: LocalStorage,
    job_id: UUID,
    token: int,
    index: int,
    step: StepSpec,
    current: _Current,
    result: StepResult,
    output_rel: str,
    duration_ms: int,
) -> _Current | None:
    with session_factory() as session:
        output_id = None
        if result.output is not None:
            row = create_file(
                session,
                kind=FileKind.INTERMEDIATE,
                storage_path=output_rel,
                original_filename=_download_name(
                    index, step.step, result.output_type or current.file_type
                ),
                size=result.output.size,
                content_type=(result.output_type or current.file_type).mime_type,
                sha256=result.output.sha256,
            )  # fmt: skip
            output_id = row.id
        completed = step_repo.complete_step(
            session,
            job_id,
            token,
            index,
            output_file_id=output_id,
            result_meta=result.meta or None,
            duration_ms=duration_ms,
        )
        if not completed:
            session.rollback()
            _discard(storage, output_rel)
            log.warning("lease.lost", phase="complete_step")
            return None
        session.commit()
    log.info("step.completed", duration_ms=duration_ms)

    if result.output is None:  # passthrough: the next step reads the same file
        return current
    return _Current(
        file_id=output_id,  # type: ignore[arg-type]
        path=storage.resolve(output_rel),
        file_type=result.output_type or current.file_type,
        size=result.output.size,
        sha256=result.output.sha256,
    )


def _transient(
    session_factory: sessionmaker[Session],
    job_id: UUID,
    token: int,
    index: int,
    attempt: int,
    max_attempts: int,
    message: str,
    options: _Settings,
    step: StepSpec,
    current: _Current,
) -> None:
    """Retry with backoff while attempts remain; otherwise give up (see _give_up)."""
    if attempt >= max_attempts:
        _give_up(
            session_factory, job_id, token, index, step, current, ErrorType.TRANSIENT,
            f"gave up after {attempt} attempts: {message}",
        )  # fmt: skip
        return

    delay = options.policy.delay(attempt)
    with session_factory() as session:
        ok = step_repo.retry_step(session, job_id, token, index, message) and (
            job_repo.release_for_retry(
                session,
                job_id,
                token,
                available_at=func.now() + timedelta(seconds=delay),
                message=message,
            )
        )
        if not ok:
            session.rollback()
            log.warning("lease.lost", phase="retry")
            return
        session.commit()
    log.info("step.retry_scheduled", attempt=attempt, delay_seconds=round(delay, 2))


def _interrupted(
    session_factory: sessionmaker[Session],
    job_id: UUID,
    token: int,
    index: int,
    reason: str | None,
) -> None:
    if reason != REASON_CANCEL:
        log.warning("lease.lost", phase="running")
        return None  # someone else owns the job now; the running step's output is discarded
    with session_factory() as session:
        ok = step_repo.skip_steps_from(session, job_id, token, index) and (
            job_repo.mark_cancelled(session, job_id, token)
        )
        if not ok:
            session.rollback()
            log.warning("lease.lost", phase="cancel")
            return None
        session.commit()
    log.info("job.cancelled", at_step=index)
    return None


def _give_up(
    session_factory: sessionmaker[Session],
    job_id: UUID,
    token: int,
    index: int,
    step: StepSpec,
    current: _Current,
    error_type: ErrorType,
    message: str,
) -> None:
    """A step will not succeed. Normally that fails the job; a step can declare otherwise.

    `notify` does (failure_fails_job = False): the data was processed correctly, so a missing
    webhook completes the job and leaves the step FAILED, visible in the status API.
    """
    if runner_class(step.step).failure_fails_job:
        _fail(session_factory, job_id, token, index, error_type, message)
        return

    with session_factory() as session:
        ok = step_repo.fail_step(
            session, job_id, token, index, error_type=error_type, message=message
        ) and job_repo.mark_completed(session, job_id, token, current.file_id)
        if not ok:
            session.rollback()
            log.warning("lease.lost", phase="notify_failed")
            return
        promote_to_output(session, current.file_id)
        session.commit()
    log.warning("step.failed", error_type=error_type.value, message=message)
    log.info("job.completed", notify_failed=True, output_file_id=str(current.file_id))


def _fail(
    session_factory: sessionmaker[Session],
    job_id: UUID,
    token: int,
    index: int,
    error_type: ErrorType,
    message: str,
) -> None:
    """Record a failed step, skip the rest, and fail the job. All in one transaction."""
    with session_factory() as session:
        ok = (
            step_repo.fail_step(
                session, job_id, token, index, error_type=error_type, message=message
            )
            and step_repo.skip_steps_from(session, job_id, token, index + 1)
            and job_repo.mark_failed(session, job_id, token, message)
        )
        if not ok:
            session.rollback()
            log.warning("lease.lost", phase="fail")
            return
        session.commit()
    log.info("step.failed", error_type=error_type.value, message=message)
    log.info("job.failed")


def _complete(
    session_factory: sessionmaker[Session],
    job_id: UUID,
    token: int,
    final: _Current,
) -> None:
    with session_factory() as session:
        promote_to_output(session, final.file_id)
        if not job_repo.mark_completed(session, job_id, token, final.file_id):
            session.rollback()
            log.warning("lease.lost", phase="complete_job")
            return
        session.commit()
    log.info("job.completed", output_file_id=str(final.file_id))


def _download_name(index: int, step_type: str, file_type: FileType) -> str:
    """The name a client sees: the on-disk name is generic, the download name has the real type."""
    return f"step{index}_{step_type}.{file_type.extension}"


def _discard(storage: LocalStorage, relative_path: str) -> None:
    storage.delete(relative_path)
