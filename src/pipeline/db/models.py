"""ORM models. Enums are stored as VARCHAR with a CHECK constraint, never as native Postgres enums.

Every timestamp is `timestamptz` (UTC). The tables implement the data model described in the README.
"""

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    CHAR,
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from pipeline.db.base import Base
from pipeline.domain.enums import ErrorType, FileKind, JobStatus, StepStatus


def _in_check(column: str, values: list[str], name: str) -> CheckConstraint:
    allowed = ", ".join(f"'{value}'" for value in values)
    return CheckConstraint(f"{column} IN ({allowed})", name=name)


def _values(enum_cls: type) -> list[str]:
    return [member.value for member in enum_cls]


def _quoted(enum_cls: type) -> str:
    return ", ".join(f"'{value}'" for value in _values(enum_cls))


class FileReference(Base):
    __tablename__ = "file_references"
    __table_args__ = (
        _in_check("kind", _values(FileKind), "kind_valid"),
        Index(
            "ix_file_references_expiry_live",
            "expires_at",
            postgresql_where=text("deleted_at IS NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    kind: Mapped[str] = mapped_column(String(16))
    storage_path: Mapped[str] = mapped_column(String(512), unique=True)
    original_filename: Mapped[str] = mapped_column(String(255))
    size: Mapped[int] = mapped_column(BigInteger)
    content_type: Mapped[str] = mapped_column(String(100))
    sha256: Mapped[str] = mapped_column(CHAR(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class Job(Base):
    __tablename__ = "jobs"
    __table_args__ = (
        UniqueConstraint("api_key_id", "idempotency_key", name="uq_jobs_api_key_idempotency"),
        _in_check("status", _values(JobStatus), "status_valid"),
        Index(
            "ix_jobs_pending_claim",
            "available_at",
            "created_at",
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "ix_jobs_processing_heartbeat",
            "heartbeat_at",
            postgresql_where=text("status = 'PROCESSING'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    api_key_id: Mapped[str] = mapped_column(String(64), index=True)
    idempotency_key: Mapped[str | None] = mapped_column(String(128), default=None)
    request_fingerprint: Mapped[str | None] = mapped_column(CHAR(64), default=None)
    input_file_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("file_references.id"))
    output_file_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("file_references.id"), default=None
    )
    pipeline: Mapped[Any] = mapped_column(JSONB)
    status: Mapped[str] = mapped_column(String(16), server_default=JobStatus.PENDING.value)
    current_step_index: Mapped[int] = mapped_column(Integer, server_default="0")
    error_message: Mapped[str | None] = mapped_column(Text, default=None)
    lease_token: Mapped[int] = mapped_column(Integer, server_default="0")
    worker_id: Mapped[str | None] = mapped_column(String(64), default=None)
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    recovery_count: Mapped[int] = mapped_column(Integer, server_default="0")
    max_recoveries: Mapped[int] = mapped_column(Integer)
    cancel_requested: Mapped[bool] = mapped_column(Boolean, server_default="false")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class JobStep(Base):
    __tablename__ = "job_steps"
    __table_args__ = (
        _in_check("status", _values(StepStatus), "status_valid"),
        CheckConstraint(
            f"error_type IS NULL OR error_type IN ({_quoted(ErrorType)})",
            name="error_type_valid",
        ),
        CheckConstraint(
            "progress_percent BETWEEN 0 AND 100",
            name="progress_range",
        ),
    )

    job_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), primary_key=True
    )
    step_index: Mapped[int] = mapped_column(Integer, primary_key=True)
    type: Mapped[str] = mapped_column(String(32))
    params: Mapped[Any] = mapped_column(JSONB)
    status: Mapped[str] = mapped_column(String(16), server_default=StepStatus.PENDING.value)
    input_file_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("file_references.id"), default=None
    )
    output_file_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("file_references.id"), default=None
    )
    result_meta: Mapped[Any | None] = mapped_column(JSONB, default=None)
    error_message: Mapped[str | None] = mapped_column(Text, default=None)
    error_type: Mapped[str | None] = mapped_column(String(16), default=None)
    attempt: Mapped[int] = mapped_column(Integer, server_default="0")
    max_attempts: Mapped[int] = mapped_column(Integer)
    progress_percent: Mapped[int] = mapped_column(SmallInteger, server_default="0")
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    duration_ms: Mapped[int | None] = mapped_column(Integer, default=None)
