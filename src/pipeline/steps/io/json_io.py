"""Streaming JSON reading and writing for a top-level array of objects.

Reading uses `ijson`, which yields one array item at a time, so memory is bounded by the
largest single item rather than the file size. Floats are read as Python floats (a number with
more precision than a double loses it); that is a documented simplification.
"""

import codecs
import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Any, BinaryIO, TextIO

import ijson

from pipeline.domain.errors import PermanentStepError

_WHITESPACE = b" \t\r\n"
_PEEK_BYTES = 64 * 1024


@dataclass(frozen=True)
class JsonItem:
    index: int  # 1-based position in the top-level array
    value: Any


class JsonSource:
    """Context manager that streams the items of a top-level JSON array.

    with JsonSource(path) as src:
        for item in src.items():
            item.index, item.value
    """

    def __init__(self, path: Path) -> None:
        self._path = Path(path)
        self._file: BinaryIO | None = None

    def __enter__(self) -> "JsonSource":
        self._file = open(self._path, "rb")  # noqa: SIM115 - closed in __exit__
        try:
            self._skip_bom_and_require_array()
        except BaseException:
            self._file.close()
            raise
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._file is not None:
            self._file.close()

    def items(self) -> Iterator[JsonItem]:
        assert self._file is not None
        count = 0
        try:
            for value in ijson.items(self._file, "item", use_float=True):
                count += 1
                yield JsonItem(count, value)
        except ijson.JSONError as e:
            raise PermanentStepError(f"invalid JSON after item {count}: {_first_line(e)}") from e

    def bytes_read(self) -> int:
        return self._file.tell() if self._file is not None else 0

    def _skip_bom_and_require_array(self) -> None:
        """ijson rejects a BOM, and silently yields nothing for a top-level object."""
        assert self._file is not None
        if self._file.read(3) != codecs.BOM_UTF8:
            self._file.seek(0)
        start = self._file.tell()

        head = self._file.read(_PEEK_BYTES)
        first = head.lstrip(_WHITESPACE)[:1]
        if not head.strip(_WHITESPACE):
            raise PermanentStepError("file is empty: expected a JSON array")
        if first != b"[":
            raise PermanentStepError("top-level JSON value must be an array")
        self._file.seek(start)


class JsonArrayWriter:
    """Writes `[ {...}, {...} ]` one object per line, streaming.

    with JsonArrayWriter(text_stream) as out:
        out.write(obj)
    """

    def __init__(self, text: TextIO) -> None:
        self._text = text
        self._count = 0

    def __enter__(self) -> "JsonArrayWriter":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is None:
            self.close()

    def write(self, obj: Any) -> None:
        try:
            encoded = json.dumps(obj, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        except ValueError as e:  # NaN / Infinity are not valid JSON
            raise PermanentStepError(f"item {self._count + 1}: {e}") from e
        self._text.write(("[\n" if self._count == 0 else ",\n") + encoded)
        self._count += 1

    def close(self) -> None:
        self._text.write("[]\n" if self._count == 0 else "\n]\n")


def _first_line(error: Exception) -> str:
    text = str(error)
    if isinstance(error, ijson.JSONError) and text.startswith("b'"):
        text = text[2:]
    return text.strip().splitlines()[0] if text.strip() else type(error).__name__
