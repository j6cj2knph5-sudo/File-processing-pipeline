"""Enumerations shared by every layer. Stored as VARCHAR in the database."""

from enum import StrEnum


class JobStatus(StrEnum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class StepStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


class ErrorType(StrEnum):
    """Whether a failed step is worth retrying."""

    TRANSIENT = "TRANSIENT"
    PERMANENT = "PERMANENT"


class FileKind(StrEnum):
    INPUT = "INPUT"
    INTERMEDIATE = "INTERMEDIATE"
    OUTPUT = "OUTPUT"


class FileType(StrEnum):
    """File formats the pipeline understands (detected from content, never from the name)."""

    CSV = "csv"
    JSON = "json"
    GZIP = "gzip"
    ZIP = "zip"

    @property
    def mime_type(self) -> str:
        return _MIME_TYPES[self]

    @property
    def extension(self) -> str:
        return _EXTENSIONS[self]

    @classmethod
    def from_mime(cls, mime_type: str) -> "FileType":
        for file_type, mime in _MIME_TYPES.items():
            if mime == mime_type:
                return file_type
        raise ValueError(f"no file type for MIME type {mime_type!r}")


_MIME_TYPES = {
    FileType.CSV: "text/csv",
    FileType.JSON: "application/json",
    FileType.GZIP: "application/gzip",
    FileType.ZIP: "application/zip",
}

_EXTENSIONS = {
    FileType.CSV: "csv",
    FileType.JSON: "json",
    FileType.GZIP: "gz",
    FileType.ZIP: "zip",
}
