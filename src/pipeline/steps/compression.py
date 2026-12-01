"""Steps `compress` and `decompress`.

compress (gzip): streams the input through gzip into a new file. The gzip header is written with
mtime 0 and no filename, so the same input always produces the same bytes and the same sha256.

decompress: accepts gzip or zip, detected from the content. Limits protect the worker:
  - gzip: the decompressed size may not exceed `max_bytes`. A gzip of zeros shrinks about
    1000:1, so the absolute size limit is the real guard; there is no ratio check for gzip.
  - zip: exactly one regular file. Directories, encrypted members, absolute paths and `..`
    components are refused. The declared size must be within `max_bytes`, and the declared
    compression ratio must not exceed `max_ratio` once the file is larger than
    RATIO_CHECK_MIN_BYTES (small files compress oddly and would be false positives).
    Both limits are enforced again while extracting, because declared sizes can lie.

The type of the decompressed file is detected from its content (the next steps check it).
"""

import gzip
import re
import zipfile
import zlib
from collections.abc import Callable
from pathlib import PurePosixPath
from typing import BinaryIO, Self

from pipeline.config import Settings
from pipeline.domain.enums import FileType
from pipeline.domain.errors import IncompatibleStepError, PermanentStepError
from pipeline.domain.pipeline_spec import CompressParams, DecompressParams
from pipeline.steps.base import (
    ARCHIVE_TYPES,
    CHECKPOINT_EVERY_CHUNKS,
    StepContext,
    StepResult,
    StepRunner,
    require_input,
)
from pipeline.storage.atomic import AtomicWriter, WrittenFile
from pipeline.storage.local import CHUNK_SIZE
from pipeline.storage.sniff import SNIFF_BYTES, sniff_file_type

DEFAULT_MAX_DECOMPRESSED_BYTES = 500 * 1024 * 1024
DEFAULT_MAX_COMPRESSION_RATIO = 100
RATIO_CHECK_MIN_BYTES = 1024 * 1024

_ENCRYPTED_FLAG = 0x1
_WINDOWS_DRIVE = re.compile(r"^[A-Za-z]:")
_GZIP_READ_ERRORS: tuple[type[BaseException], ...] = (gzip.BadGzipFile, EOFError, zlib.error)
_ZIP_READ_ERRORS: tuple[type[BaseException], ...] = (
    zipfile.BadZipFile,
    zlib.error,
    EOFError,
    NotImplementedError,
    RuntimeError,  # zipfile raises RuntimeError for encrypted members
)

Guard = Callable[[int], None]  # called with the total bytes copied so far; may raise
Position = Callable[[int], int]  # maps bytes copied to input bytes consumed (for progress)


class CompressRunner(StepRunner[CompressParams]):
    name = "compress"

    @classmethod
    def output_type(
        cls, index: int, current: FileType | None, params: CompressParams
    ) -> FileType | None:
        return FileType.GZIP  # any input can be compressed

    def run(self, ctx: StepContext[CompressParams]) -> StepResult:
        size = ctx.input_path.stat().st_size
        with open(ctx.input_path, "rb") as src, AtomicWriter(ctx.output_path) as out:
            with gzip.GzipFile(fileobj=out, mode="wb", mtime=0) as gz:
                copied, _ = _copy(
                    src,
                    gz,
                    ctx,
                    position=lambda _: src.tell(),
                    guard=_no_guard,
                    read_errors=(),
                )
        assert out.result is not None
        ctx.progress.report(size)
        return StepResult(
            output=out.result,
            output_type=FileType.GZIP,
            meta={"input_bytes": copied},
        )


class DecompressRunner(StepRunner[DecompressParams]):
    name = "decompress"
    accepts = ARCHIVE_TYPES

    @classmethod
    def output_type(
        cls, index: int, current: FileType | None, params: DecompressParams
    ) -> FileType | None:
        require_input(index, cls.name, current, cls.accepts)
        if params.format is not None and current is not None and params.format != current:
            raise IncompatibleStepError(
                index, f"decompress format is {params.format} but the file is {current.value}"
            )
        return None  # known only after the archive is opened and its content sniffed

    @classmethod
    def from_settings(cls, settings: Settings) -> Self:
        return cls(
            max_bytes=settings.max_decompressed_bytes,
            max_ratio=settings.max_compression_ratio,
        )

    def __init__(
        self,
        max_bytes: int = DEFAULT_MAX_DECOMPRESSED_BYTES,
        max_ratio: int = DEFAULT_MAX_COMPRESSION_RATIO,
    ) -> None:
        self._max_bytes = max_bytes
        self._max_ratio = max_ratio

    def run(self, ctx: StepContext[DecompressParams]) -> StepResult:
        kind = _archive_kind(ctx.input_type)
        if ctx.params.format is not None and ctx.params.format != kind:
            raise PermanentStepError(
                f"decompress format is {ctx.params.format} but the file is {kind}"
            )

        if kind == "gzip":
            written, output_type = self._gunzip(ctx)
        else:
            written, output_type = self._unzip(ctx)

        ctx.progress.report(ctx.input_path.stat().st_size)
        return StepResult(
            output=written,
            output_type=output_type,
            meta={"format": kind, "output_bytes": written.size},
        )

    def _gunzip(self, ctx: StepContext[DecompressParams]) -> tuple[WrittenFile, FileType]:
        with open(ctx.input_path, "rb") as raw, AtomicWriter(ctx.output_path) as out:
            with gzip.GzipFile(fileobj=raw, mode="rb") as gz:
                _, head = _copy(
                    gz,
                    out,
                    ctx,
                    position=lambda _: raw.tell(),
                    guard=self._size_guard,
                    read_errors=_GZIP_READ_ERRORS,
                )
            output_type = _supported_type(head)  # raising here discards the output
        assert out.result is not None
        return out.result, output_type

    def _unzip(self, ctx: StepContext[DecompressParams]) -> tuple[WrittenFile, FileType]:
        try:
            archive = zipfile.ZipFile(ctx.input_path)
        except zipfile.BadZipFile as e:
            raise PermanentStepError("not a valid zip archive") from e

        with archive:
            info = _single_regular_member(archive.infolist())
            _check_declared_sizes(info, self._max_bytes, self._max_ratio)
            try:
                member = archive.open(info)
            except _ZIP_READ_ERRORS as e:
                raise PermanentStepError(f"cannot open the archive member: {e}") from e

            with member, AtomicWriter(ctx.output_path) as out:
                _, head = _copy(
                    member,
                    out,
                    ctx,
                    position=lambda copied: info.compress_size * copied // max(info.file_size, 1),
                    guard=_zip_guard(info, self._max_bytes, self._max_ratio),
                    read_errors=_ZIP_READ_ERRORS,
                )
                output_type = _supported_type(head)

        assert out.result is not None
        return out.result, output_type

    def _size_guard(self, copied: int) -> None:
        if copied > self._max_bytes:
            raise PermanentStepError(
                f"decompressed size exceeds the limit of {self._max_bytes} bytes"
            )


# --- helpers ----------------------------------------------------------------------------------


def _copy(
    src: BinaryIO,
    dst: BinaryIO,
    ctx: StepContext,
    position: Position,
    guard: Guard,
    read_errors: tuple[type[BaseException], ...],
) -> tuple[int, bytes]:
    """Stream `src` into `dst` in fixed chunks. Returns (bytes copied, first SNIFF_BYTES bytes).

    Only errors raised while *reading* are classified as corrupt data. Errors while writing
    (disk full, for example) are not caught here, so the executor can treat them as transient.
    """
    copied = 0
    chunks = 0
    head = bytearray()
    while True:
        try:
            chunk = src.read(CHUNK_SIZE)
        except read_errors as e:
            raise PermanentStepError(f"corrupt or truncated archive data: {e}") from e
        if not chunk:
            break
        copied += len(chunk)
        if len(head) < SNIFF_BYTES:
            head += chunk[: SNIFF_BYTES - len(head)]
        guard(copied)
        dst.write(chunk)
        chunks += 1
        if chunks % CHECKPOINT_EVERY_CHUNKS == 0:
            ctx.checkpoint(position(copied))
    return copied, bytes(head)


def _no_guard(_copied: int) -> None:
    return None


def _archive_kind(input_type: FileType) -> str:
    if input_type is FileType.GZIP:
        return "gzip"
    if input_type is FileType.ZIP:
        return "zip"
    raise PermanentStepError(f"cannot decompress a {input_type.value} file")


def _supported_type(head: bytes) -> FileType:
    detected = sniff_file_type(head)
    if detected is None:
        raise PermanentStepError(
            "decompressed content is not a supported type (csv, json, gzip or zip)"
        )
    return detected


def _single_regular_member(infos: list[zipfile.ZipInfo]) -> zipfile.ZipInfo:
    if len(infos) != 1:
        raise PermanentStepError(f"archive must contain exactly one file, found {len(infos)}")
    info = infos[0]
    if info.is_dir():
        raise PermanentStepError("archive contains a directory, not a file")
    check_member_name(info.filename)
    if info.flag_bits & _ENCRYPTED_FLAG:
        raise PermanentStepError("encrypted archive members are not supported")
    return info


def check_member_name(name: str) -> None:
    """Refuse names that could point outside the job's own directory."""
    path = PurePosixPath(name)
    unsafe = (
        not name
        or "\\" in name
        or "\x00" in name
        or name.startswith("/")
        or bool(_WINDOWS_DRIVE.match(name))
        or path.is_absolute()
        or ".." in path.parts
    )
    if unsafe:
        raise PermanentStepError(f"unsafe path in archive: {name!r}")


def _check_declared_sizes(info: zipfile.ZipInfo, max_bytes: int, max_ratio: int) -> None:
    if info.file_size > max_bytes:
        raise PermanentStepError(
            f"declared size {info.file_size} bytes exceeds the limit of {max_bytes}"
        )
    if info.file_size > RATIO_CHECK_MIN_BYTES:
        ratio = info.file_size // max(info.compress_size, 1)
        if ratio > max_ratio:
            raise PermanentStepError(f"declared compression ratio {ratio}:1 exceeds {max_ratio}:1")


def _zip_guard(info: zipfile.ZipInfo, max_bytes: int, max_ratio: int) -> Guard:
    """Enforce the limits on the bytes actually extracted (declared sizes can lie)."""

    def guard(copied: int) -> None:
        if copied > max_bytes:
            raise PermanentStepError(f"extracted size exceeds the limit of {max_bytes} bytes")
        if copied > RATIO_CHECK_MIN_BYTES and copied > max_ratio * max(info.compress_size, 1):
            raise PermanentStepError(f"extracted data exceeds {max_ratio}:1 compression ratio")

    return guard
