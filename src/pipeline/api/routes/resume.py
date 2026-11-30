"""POST /jobs/{id}/resume: run a FAILED job again from its first step that did not complete."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Response
from sqlalchemy.orm import Session

from pipeline.api.deps import Caller, get_caller, get_session
from pipeline.api.routes.status import owned_job
from pipeline.api.schemas import ResumeOut
from pipeline.db.repositories.jobs import ResumeOutcome, resume_job
from pipeline.domain.errors import ConflictError

router = APIRouter()


@router.post("/jobs/{job_id}/resume", response_model=ResumeOut, status_code=202)
def resume(
    job_id: UUID,
    caller: Annotated[Caller, Depends(get_caller)],
    session: Annotated[Session, Depends(get_session)],
    response: Response,
) -> ResumeOut:
    job = owned_job(session, caller, job_id)
    outcome = resume_job(session, job.id)
    if outcome == ResumeOutcome.NOT_FAILED:
        session.rollback()
        raise ConflictError(
            f"only a FAILED job can be resumed; this job is {job.status}",
            {"status": job.status},
        )
    if outcome == ResumeOutcome.EXPIRED:
        session.rollback()
        raise ConflictError(
            "the job's files have expired or been removed; it cannot be resumed",
        )
    session.commit()
    return ResumeOut(job_id=job.id, status="PENDING")
