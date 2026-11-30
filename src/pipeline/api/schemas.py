"""Response bodies returned by the API."""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel


class JobAccepted(BaseModel):
    job_id: UUID
    status: str
    links: dict[str, str]


class ResultOut(BaseModel):
    file_id: UUID
    download_url: str
    size: int
    sha256: str
    content_type: str
    expires_at: datetime | None = None


class StepOut(BaseModel):
    index: int
    type: str
    status: str
    attempt: int
    max_attempts: int
    progress_percent: int
    error_type: str | None = None
    error_message: str | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    duration_ms: int | None = None
    result_meta: dict[str, Any] | None = None
    output_url: str | None = None


class ErrorOut(BaseModel):
    message: str
    step_index: int | None = None


class JobStatus(BaseModel):
    job_id: UUID
    status: str
    current_step_index: int
    current_step: str | None
    progress_percent: float
    created_at: datetime
    started_at: datetime | None
    completed_at: datetime | None
    error: ErrorOut | None
    cancel_requested: bool = False
    recovery_count: int = 0
    result: ResultOut | None
    steps: list[StepOut]


class CancelOut(BaseModel):
    job_id: UUID
    status: str
    cancel_requested: bool


class ResumeOut(BaseModel):
    job_id: UUID
    status: str
