"""Runs one claimed job, step by step.

Each step is committed on its own:
  start (RUNNING) -> run (writes a temp file) -> register output + COMPLETED, in one transaction.
Every write is fenced by the lease token. When the lease is lost the worker stops at once and
removes the output of the step it was running; the worker that took over decides what happens.

A job that was partly run before (after a crash, in T12) resumes from the first step that is not
COMPLETED, using the output of the last completed step as its input.
"""

import time
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from sqlalchemy.orm import Session, sessionmaker

from pipeline.db.models import FileReference, Job, JobStep
from pipeline.db.repositories import jobs as job_repo
from pipeline.db.repositories import steps as step_repo
from pipeline.db.repositories.files import create_file, promote_to_output
from pipeline.domain.enums import ErrorType, FileKind, FileType, StepStatus
from pipeline.domain.errors import IncompatibleStepError, PermanentStepError, TransientStepError
from pipeline.domain.pipeline_spec import PipelineSpec, StepSpec
from pipeline.domain.type_compat import check_step
from pipeline.logging import get_logger, job_context
from pipeline.steps.base import StepContext, StepResult
from pipeline.steps.registry import get_runner
from pipeline.storage import paths
from pipeline.storage.local import LocalStorage

log = get_logger(__name__)
INTERMEDIATE_EXTENSION = "bin"  # the real type is known only after the step runs; kept in the DB


@dataclass(frozen=True)
class _Current:
    """The file the next step reads from."""

    file_id: UUID
    path: Path
    file_type: FileType


def execute_job(
    job_id: UUID,
    lease_token: int,
    session_factory: sessionmaker[Session],
    storage: LocalStorage,
) -> None:
    """Run the job to COMPLETED or FAILED, or stop quietly if the lease is lost."""
    with job_context(job_id=str(job_id), lease_token=lease_token):
        spec, current, start = _resume_point(session_factory, job_id, storage)
        log.info("job.started", first_step=start, steps=len(spec.pipeline))

        for index in range(start, len(spec.pipeline)):
            next_file = _run_step(
                session_factory, storage, job_id, lease_token, index, spec.pipeline[index], current
            )
            if next_file is None:
                return  # failed (already recorded) or lease lost (nothing to record)
            current = next_file

        _complete(session_factory, job_id, lease_token, current)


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
    )


def _run_step(
    session_factory: sessionmaker[Session],
    storage: LocalStorage,
    job_id: UUID,
    token: int,
    index: int,
    step: StepSpec,
    current: _Current,
) -> _Current | None:
    """Run one step. Returns the file for the next step, or None if the job stopped here."""
    with job_context(step_index=index, step_type=step.step):
        if not _start(session_factory, job_id, token, index, current.file_id):
            return None

        # Checked after the step starts, so an input mismatch is recorded as a failure of a step
        # that ran (RUNNING -> FAILED), rather than a change to a step that never started.
        try:
            check_step(index, current.file_type, step)
        except IncompatibleStepError as e:
            _fail(session_factory, job_id, token, index, ErrorType.PERMANENT, e.message)
            return None

        output_rel = paths.step_output_path(job_id, token, index, step.step, INTERMEDIATE_EXTENSION)
        ctx = StepContext(
            input_path=current.path,
            input_type=current.file_type,
            output_path=storage.resolve(output_rel),
            params=step.params,
        )
        started = time.monotonic()
        try:
            runner = get_runner(step.step)
        except KeyError:
            _fail(
                session_factory, job_id, token, index, ErrorType.PERMANENT,
                f"step '{step.step}' is not available in this version of the worker",
            )  # fmt: skip
            return None
        try:
            result: StepResult = runner.run(ctx)
        except PermanentStepError as e:
            _fail(session_factory, job_id, token, index, ErrorType.PERMANENT, str(e))
            return None
        except TransientStepError as e:
            # T11 turns this into a retry. Until then a transient error fails the job.
            _fail(session_factory, job_id, token, index, ErrorType.TRANSIENT, str(e))
            return None
        except Exception:
            log.exception("step.internal_error")
            _fail(session_factory, job_id, token, index, ErrorType.PERMANENT, "internal error")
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
            )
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
    )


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
