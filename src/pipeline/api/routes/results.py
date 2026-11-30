"""Downloads: the final result of a job, and the output of a single step."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends
from fastapi.responses import FileResponse
from sqlalchemy.orm import Session

from pipeline.api.deps import Caller, get_caller, get_session, get_storage
from pipeline.api.routes.status import owned_job, owned_steps
from pipeline.db.models import FileReference
from pipeline.domain.enums import JobStatus, StepStatus
from pipeline.domain.errors import ConflictError, GoneError, NotFoundError
from pipeline.storage.local import LocalStorage

router = APIRouter()


@router.get("/jobs/{job_id}/result")
def download_result(
    job_id: UUID,
    caller: Annotated[Caller, Depends(get_caller)],
    storage: Annotated[LocalStorage, Depends(get_storage)],
    session: Annotated[Session, Depends(get_session)],
) -> FileResponse:
    job = owned_job(session, caller, job_id)
    if job.status != JobStatus.COMPLETED.value or job.output_file_id is None:
        raise ConflictError(
            f"the job is {job.status}; the result is available once it is COMPLETED",
            {"status": job.status},
        )
    output = session.get(FileReference, job.output_file_id)
    return _file_response(storage, output)


@router.get("/jobs/{job_id}/steps/{step_index}/result")
def download_step_result(
    job_id: UUID,
    step_index: int,
    caller: Annotated[Caller, Depends(get_caller)],
    storage: Annotated[LocalStorage, Depends(get_storage)],
    session: Annotated[Session, Depends(get_session)],
) -> FileResponse:
    owned_job(session, caller, job_id)
    step = next((s for s in owned_steps(session, job_id) if s.step_index == step_index), None)
    if step is None:
        raise NotFoundError("step not found")
    if step.status != StepStatus.COMPLETED.value:
        raise ConflictError(
            f"the step is {step.status}; its output is available once it is COMPLETED",
            {"status": step.status},
        )
    if step.output_file_id is None:
        raise NotFoundError("this step passes its input through and has no output of its own")
    output = session.get(FileReference, step.output_file_id)
    return _file_response(storage, output)


def _file_response(storage: LocalStorage, row: FileReference | None) -> FileResponse:
    if row is None or row.deleted_at is not None:
        raise GoneError("the file was removed after its retention period")
    path = storage.resolve(row.storage_path)
    if not path.is_file():
        raise GoneError("the file is no longer available")
    return FileResponse(path, media_type=row.content_type, filename=row.original_filename)
