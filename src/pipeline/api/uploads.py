"""Streaming upload to storage.

The request body is copied to disk in 1 MiB chunks while counting bytes and computing SHA-256.
Memory use does not depend on the file size. The first SNIFF_BYTES are kept for type detection.
The file is written to a temporary name and only renamed into place after `classify` accepts it,
so a rejected upload never leaves a file behind.
"""

from collections.abc import Callable
from dataclasses import dataclass
from typing import BinaryIO
from uuid import UUID

from pipeline.domain.enums import FileType
from pipeline.domain.errors import PayloadTooLargeError
from pipeline.storage import paths
from pipeline.storage.atomic import AtomicWriter, WrittenFile
from pipeline.storage.local import CHUNK_SIZE, LocalStorage
from pipeline.storage.sniff import SNIFF_BYTES

Classify = Callable[[bytes], FileType]


@dataclass(frozen=True)
class StoredUpload:
    relative_path: str
    written: WrittenFile
    filename: str
    file_type: FileType


def store_upload(
    source: BinaryIO,
    *,
    storage: LocalStorage,
    job_id: UUID,
    original_filename: str | None,
    max_bytes: int,
    classify: Classify,
) -> StoredUpload:
    """Stream `source` to `input/<name>` under the job. Raises if the size or type is refused."""
    relative = paths.input_path(job_id, original_filename)
    final = storage.resolve(relative)
    head = bytearray()
    total = 0

    with AtomicWriter(final) as out:
        while chunk := source.read(CHUNK_SIZE):
            total += len(chunk)
            if total > max_bytes:
                raise PayloadTooLargeError(
                    f"file is larger than the limit of {max_bytes} bytes",
                    {"limit_bytes": max_bytes},
                )
            if len(head) < SNIFF_BYTES:
                head += chunk[: SNIFF_BYTES - len(head)]
            out.write(chunk)
        file_type = classify(bytes(head))  # raising here discards the temporary file

    assert out.result is not None
    return StoredUpload(
        relative_path=relative,
        written=out.result,
        filename=paths.sanitize_filename(original_filename),
        file_type=file_type,
    )
