"""File references: metadata for every input, intermediate and output file."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import update
from sqlalchemy.orm import Session

from pipeline.db.models import FileReference
from pipeline.domain.enums import FileKind


def create_file(
    session: Session,
    *,
    kind: FileKind,
    storage_path: str,
    original_filename: str,
    size: int,
    content_type: str,
    sha256: str,
    expires_at: datetime | None = None,
) -> FileReference:
    row = FileReference(
        kind=kind.value,
        storage_path=storage_path,
        original_filename=original_filename,
        size=size,
        content_type=content_type,
        sha256=sha256,
        expires_at=expires_at,
    )
    session.add(row)
    session.flush()
    return row


def promote_to_output(session: Session, file_id: UUID) -> None:
    """Mark a finished intermediate as the job's output. Input files keep their kind."""
    session.execute(
        update(FileReference)
        .where(FileReference.id == file_id, FileReference.kind == FileKind.INTERMEDIATE.value)
        .values(kind=FileKind.OUTPUT.value)
        .execution_options(synchronize_session=False)
    )
