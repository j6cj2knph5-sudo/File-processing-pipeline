"""Operations on the storage root: safe path resolution, streaming reads, listing, deletion."""

import errno
import hashlib
import os
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

CHUNK_SIZE = 1024 * 1024  # 1 MiB: bounds memory for every streaming copy


@dataclass(frozen=True)
class StoredFile:
    relative_path: str
    size: int
    modified_at: float  # POSIX timestamp


class LocalStorage:
    def __init__(self, root: Path) -> None:
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def resolve(self, relative_path: str) -> Path:
        """Absolute path for a stored relative path. Refuses anything outside the root."""
        if not relative_path or Path(relative_path).is_absolute():
            raise ValueError(f"not a valid relative storage path: {relative_path!r}")
        candidate = (self.root / relative_path).resolve()
        if not candidate.is_relative_to(self.root) or candidate == self.root:
            raise ValueError(f"path escapes the storage root: {relative_path!r}")
        return candidate

    def relative(self, path: Path) -> str:
        return Path(path).resolve().relative_to(self.root).as_posix()

    def delete(self, relative_path: str) -> bool:
        """Delete a file. A file that is already gone is not an error. Returns True if removed."""
        try:
            self.resolve(relative_path).unlink()
            return True
        except FileNotFoundError:
            return False

    def walk_files(self) -> Iterator[StoredFile]:
        """Every file under the root (used by the cleaner to find orphans)."""
        for directory, _subdirs, filenames in os.walk(self.root):
            for filename in filenames:
                path = Path(directory) / filename
                try:
                    stat = path.stat()
                except FileNotFoundError:  # deleted while walking
                    continue
                yield StoredFile(self.relative(path), stat.st_size, stat.st_mtime)

    def remove_empty_dirs(self, min_age_seconds: float = 0, now: float | None = None) -> int:
        """Remove empty directories (never the root) older than `min_age_seconds`.

        The age check protects a directory that a writer has just created and not filled yet.
        Ages are read before anything is removed: deleting a child directory updates its
        parent's mtime, which must not make the parent look young.
        """
        current = time.time() if now is None else now
        candidates: list[tuple[Path, float]] = []
        for directory, _subdirs, _files in os.walk(self.root, topdown=False):  # children first
            path = Path(directory)
            if path != self.root:
                try:
                    candidates.append((path, path.stat().st_mtime))
                except FileNotFoundError:
                    continue

        removed = 0
        for path, modified_at in candidates:
            if current - modified_at < min_age_seconds:
                continue
            try:
                path.rmdir()  # fails if the directory is not empty
                removed += 1
            except OSError:
                continue
        return removed


def iter_chunks(path: Path, chunk_size: int = CHUNK_SIZE) -> Iterator[bytes]:
    """Stream a file in fixed-size chunks."""
    with open(path, "rb") as f:
        while chunk := f.read(chunk_size):
            yield chunk


def read_head(path: Path, size: int) -> bytes:
    with open(path, "rb") as f:
        return f.read(size)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    for chunk in iter_chunks(path):
        digest.update(chunk)
    return digest.hexdigest()


_DISK_FULL_ERRNOS = frozenset({errno.ENOSPC, errno.EDQUOT})


def is_disk_full(exc: BaseException) -> bool:
    """True when `exc` means there is no space left (device full or quota exceeded)."""
    return isinstance(exc, OSError) and exc.errno in _DISK_FULL_ERRNOS


def check_integrity(path: Path, size: int, sha256: str) -> str | None:
    """Compare a stored file with its recorded size and SHA-256.

    Returns None when they match, otherwise a short reason. The size is checked first, so a
    changed length is found without reading the file.
    """
    try:
        actual_size = path.stat().st_size
    except FileNotFoundError:
        return "input file is missing"
    if actual_size != size:
        return f"input file was modified (size {actual_size}, expected {size})"
    if sha256_file(path) != sha256:
        return "input file was modified (sha256 mismatch)"
    return None
