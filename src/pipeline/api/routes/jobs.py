"""POST /jobs: accept a file and a pipeline, store them, and queue the job (202).

Order of checks:
  1. API key                     -> 401
  2. Idempotency-Key format      -> 422
  3. Pipeline definition         -> 422
  4. Declared size (fast path)   -> 413
  5. Stream to storage: size     -> 413
                        type     -> 415
                        chain    -> 422   (rejected uploads leave no file)
                        disk full -> 507
  6. Database: same key? same payload -> 200 (replay), different -> 409, else insert -> 202
"""

import hashlib
import json
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, File, Form, Header, Request, Response, UploadFile
from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from pipeline.api.deps import Caller, get_caller, get_session, get_settings, get_storage
from pipeline.api.schemas import JobAccepted
from pipeline.api.uploads import StoredUpload, store_upload
from pipeline.config import Settings
from pipeline.db.models import Job
from pipeline.db.repositories.files import create_file
from pipeline.db.repositories.jobs import StepDraft, create_job, find_by_idempotency_key
from pipeline.domain.enums import FileKind, FileType
from pipeline.domain.errors import (
    ConflictError,
    IncompatibleStepError,
    InsufficientStorageError,
    InvalidRequestError,
    PayloadTooLargeError,
    UnsupportedMediaTypeError,
)
from pipeline.domain.pipeline_spec import PipelineSpec
from pipeline.logging import get_logger
from pipeline.steps.chain import check_chain
from pipeline.steps.registry import runner_class
from pipeline.storage.local import LocalStorage, is_disk_full
from pipeline.storage.sniff import extension_matches, sniff_file_type

router = APIRouter()
log = get_logger(__name__)

MULTIPART_OVERHEAD_BYTES = 1024 * 1024  # allowance for boundaries and form fields
MAX_IDEMPOTENCY_KEY_LENGTH = 128


@router.post("/jobs", status_code=202, response_model=JobAccepted)
def create_job_endpoint(
    request: Request,
    response: Response,
    caller: Annotated[Caller, Depends(get_caller)],
    settings: Annotated[Settings, Depends(get_settings)],
    storage: Annotated[LocalStorage, Depends(get_storage)],
    session: Annotated[Session, Depends(get_session)],
    pipeline: Annotated[str, Form()],
    file: Annotated[UploadFile, File()],
    idempotency_key: Annotated[str | None, Header()] = None,
) -> JobAccepted:
    key = _check_idempotency_key(idempotency_key)
    spec = _parse_pipeline(pipeline, settings)
    _reject_declared_size(request, settings)

    job_id = uuid4()
    try:
        stored = store_upload(
            file.file,
            storage=storage,
            job_id=job_id,
            original_filename=file.filename,
            max_bytes=settings.max_upload_bytes,
            classify=lambda head: _classify(head, spec),
        )
    except OSError as e:
        if is_disk_full(e):  # the temporary file is already removed by AtomicWriter
            log.error("upload.disk_full", error=str(e))
            raise InsufficientStorageError("not enough storage to accept the file") from e
        raise
    if not extension_matches(stored.filename, stored.file_type):
        log.warning("upload.extension_mismatch", detected=stored.file_type.value)

    fingerprint = _fingerprint(spec, stored.written.sha256)
    try:
        existing = find_by_idempotency_key(session, caller.api_key_id, key) if key else None
        if existing is None:
            job = _persist(
                session,
                job_id=job_id,
                caller=caller,
                stored=stored,
                spec=spec,
                key=key,
                fingerprint=fingerprint,
                settings=settings,
            )
            session.commit()
            log.info("job.created", job_id=str(job.id), file_type=stored.file_type.value)
            return _accepted(job.id, job.status, created=True, response=response)
    except IntegrityError:
        # Another request with the same Idempotency-Key committed first.
        session.rollback()
        existing = find_by_idempotency_key(session, caller.api_key_id, key) if key else None
        if existing is None:
            _discard(storage, stored)
            raise
    except Exception:
        session.rollback()
        _discard(storage, stored)
        raise

    _discard(storage, stored)  # the replayed request's upload is not needed
    return _replay_or_conflict(existing, fingerprint, response)


def _check_idempotency_key(value: str | None) -> str | None:
    if value is None:
        return None
    if not value or len(value) > MAX_IDEMPOTENCY_KEY_LENGTH:
        raise InvalidRequestError(
            f"Idempotency-Key must be 1 to {MAX_IDEMPOTENCY_KEY_LENGTH} characters"
        )
    return value


def _parse_pipeline(raw: str, settings: Settings) -> PipelineSpec:
    try:
        return PipelineSpec.model_validate_json(
            raw, context={"max_steps": settings.max_pipeline_steps}
        )
    except ValidationError as e:
        raise InvalidRequestError(
            "invalid pipeline definition", {"errors": json.loads(e.json(include_url=False))}
        ) from e


def _reject_declared_size(request: Request, settings: Settings) -> None:
    """Early exit on Content-Length. It can be forged, so the streamed byte count still runs."""
    declared = request.headers.get("content-length")
    limit = settings.max_upload_bytes + MULTIPART_OVERHEAD_BYTES
    if declared is not None and declared.isdigit() and int(declared) > limit:
        raise PayloadTooLargeError(
            f"request is larger than the limit of {settings.max_upload_bytes} bytes",
            {"limit_bytes": settings.max_upload_bytes},
        )


def _classify(head: bytes, spec: PipelineSpec) -> FileType:
    """Detect the type from content and check the whole chain against it."""
    detected = sniff_file_type(head)
    if detected is None:
        raise UnsupportedMediaTypeError(
            "file type is not supported", {"accepted": ["csv", "json", "gzip", "zip"]}
        )
    try:
        check_chain(detected, spec.pipeline)
    except IncompatibleStepError as e:
        raise InvalidRequestError(e.message, {"step_index": e.step_index}) from e
    return detected


def _fingerprint(spec: PipelineSpec, file_sha256: str) -> str:
    """Identifies the request content: the same key with a different fingerprint is a conflict."""
    canonical = json.dumps(spec.to_storage(), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(f"{canonical}\n{file_sha256}".encode()).hexdigest()


def _persist(
    session: Session,
    *,
    job_id: UUID,
    caller: Caller,
    stored: StoredUpload,
    spec: PipelineSpec,
    key: str | None,
    fingerprint: str,
    settings: Settings,
) -> Job:
    file_row = create_file(
        session,
        kind=FileKind.INPUT,
        storage_path=stored.relative_path,
        original_filename=stored.filename,
        size=stored.written.size,
        content_type=stored.file_type.mime_type,
        sha256=stored.written.sha256,
    )
    drafts = [_draft(step, settings) for step in spec.to_storage()]
    return create_job(
        session,
        job_id=job_id,
        api_key_id=caller.api_key_id,
        input_file_id=file_row.id,
        steps=drafts,
        max_recoveries=settings.max_recoveries,
        idempotency_key=key,
        request_fingerprint=fingerprint,
    )


def _draft(step: dict, settings: Settings) -> StepDraft:
    """The per-step override if given, else the default the step declares for itself."""
    retry = step.get("retry")
    if retry:
        attempts = retry["max_attempts"]
    else:
        attempts = getattr(settings, runner_class(step["step"]).max_attempts_setting)
    return StepDraft(type=step["step"], params=step["params"], max_attempts=attempts)


def _replay_or_conflict(job: Job, fingerprint: str, response: Response) -> JobAccepted:
    if job.request_fingerprint != fingerprint:
        raise ConflictError(
            "this Idempotency-Key was already used with a different request",
            {"job_id": str(job.id)},
        )
    return _accepted(job.id, job.status, created=False, response=response)


def _accepted(job_id: UUID, status: str, *, created: bool, response: Response) -> JobAccepted:
    if not created:
        response.status_code = 200
    return JobAccepted(
        job_id=job_id,
        status=status,
        links={"self": f"/jobs/{job_id}", "result": f"/jobs/{job_id}/result"},
    )


def _discard(storage: LocalStorage, stored: StoredUpload) -> None:
    storage.delete(stored.relative_path)
