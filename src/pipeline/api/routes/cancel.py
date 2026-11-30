"""POST /jobs/{id}/cancel: cancel a pending job now, or ask a running job to stop."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Response
from sqlalchemy.orm import Session

from pipeline.api.deps import Caller, get_caller, get_session
from pipeline.api.routes.status import owned_job
from pipeline.api.schemas import CancelOut
from pipeline.db.repositories.jobs import CancelOutcome, request_cancel
from pipeline.domain.errors import ConflictError

router = APIRouter()


@router.post("/jobs/{job_id}/cancel", response_model=CancelOut)
def cancel_job(
    job_id: UUID,
    response: Response,
    caller: Annotated[Caller, Depends(get_caller)],
    session: Annotated[Session, Depends(get_session)],
) -> CancelOut:
    job = owned_job(session, caller, job_id)
    outcome = request_cancel(session, job.id)
    if outcome == CancelOutcome.TERMINAL:
        session.rollback()
        session.expire_all()
        current = owned_job(session, caller, job_id).status
        raise ConflictError(f"the job is {current} and cannot be cancelled", {"status": current})

    session.commit()
    if outcome == CancelOutcome.CANCELLED:
        return CancelOut(job_id=job.id, status="CANCELLED", cancel_requested=False)
    response.status_code = 202  # the worker stops it at its next check
    return CancelOut(job_id=job.id, status="PROCESSING", cancel_requested=True)
