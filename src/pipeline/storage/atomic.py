"""Crash-safe file writing.

A file is written to `<name>.<random>.tmp`, flushed and fsynced, then renamed over the final
name with `os.replace` (atomic on POSIX) and the directory is fsynced. Readers therefore see
either no file or a complete file, never a partial one. If anything fails, the temp file is
removed and the final path is untouched.

Size and SHA-256 are computed while writing, so no second pass over the data is needed.
"""

import hashlib
import io
import os
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from uuid import uuid4


@dataclass(frozen=True)
class WrittenFile:
    path: Path
    size: int
    sha256: str


class AtomicWriter(io.BufferedIOBase):
    """Binary file-like object. Use as a context manager:

        with AtomicWriter(final_path) as out:
            out.write(b"...")
        out.result.size, out.result.sha256

    It can be wrapped (`io.TextIOWrapper`, `gzip.GzipFile`), but the wrapper must be flushed or
    closed *inside* the `with` block. `close()` on this object deliberately does not finalize:
    committing happens only when the `with` block exits without an exception.
    """

    def __init__(self, final_path: Path) -> None:
        super().__init__()
        self._final = Path(final_path)
        self._tmp = self._final.with_name(f"{self._final.name}.{uuid4().hex}.tmp")
        self._file: io.BufferedWriter | None = None
        self._sha256 = hashlib.sha256()
        self._size = 0
        self._finished = False
        self.result: WrittenFile | None = None

    # --- context manager -------------------------------------------------------------------

    def __enter__(self) -> "AtomicWriter":
        self._final.parent.mkdir(parents=True, exist_ok=True)
        self._file = open(self._tmp, "wb")  # noqa: SIM115 - closed in _commit / _discard
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            self._discard()
            return
        try:
            self._commit()
        except BaseException:
            self._discard()
            raise

    # --- file-like interface ---------------------------------------------------------------

    def writable(self) -> bool:
        return True

    def write(self, data: bytes) -> int:  # type: ignore[override]
        if self._file is None or self._finished:
            raise ValueError("write to a file that is not open")
        view = memoryview(data)
        self._file.write(view)
        self._sha256.update(view)
        self._size += len(view)
        return len(view)

    def flush(self) -> None:
        if self._file is not None and not self._finished:
            self._file.flush()

    def close(self) -> None:
        self.flush()  # see class docstring: finalizing is done by __exit__

    @property
    def closed(self) -> bool:
        return self._finished

    # --- internals -------------------------------------------------------------------------

    def _commit(self) -> None:
        assert self._file is not None
        self._file.flush()
        os.fsync(self._file.fileno())
        self._file.close()
        os.replace(self._tmp, self._final)
        _fsync_directory(self._final.parent)
        self._finished = True
        self.result = WrittenFile(self._final, self._size, self._sha256.hexdigest())

    def _discard(self) -> None:
        if self._file is not None:
            try:
                self._file.close()
            except OSError:
                pass
        self._tmp.unlink(missing_ok=True)
        self._finished = True


def _fsync_directory(directory: Path) -> None:
    """Make the rename itself durable."""
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
