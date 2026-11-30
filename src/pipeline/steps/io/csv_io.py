"""Streaming CSV reading and writing.

Reading is strict: malformed quoting is an error, not silently accepted, and a single field is
limited to `MAX_FIELD_BYTES` so an unclosed quote cannot swallow the rest of a 100 MB file into
one giant cell. Errors carry the line number.
"""

import csv
import io
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Any, BinaryIO, TextIO

from pipeline.domain.errors import PermanentStepError
from pipeline.storage.local import read_head
from pipeline.storage.sniff import SNIFF_BYTES, detect_csv_delimiter

MAX_FIELD_BYTES = 10 * 1024 * 1024
DEFAULT_DELIMITER = ","

# csv.field_size_limit is process-wide; this module is the only user of the csv reader.
csv.field_size_limit(MAX_FIELD_BYTES)


@dataclass(frozen=True)
class CsvRow:
    line: int  # physical line where the row ends (matches what an editor shows)
    values: list[str]


class CsvSource:
    """Context manager that streams a CSV file row by row.

    with CsvSource(path) as src:
        src.header            # list[str]
        for row in src.rows():  # blank lines are skipped
            row.line, row.values
    """

    def __init__(self, path: Path) -> None:
        self._path = Path(path)
        self.delimiter = detect_csv_delimiter(read_head(self._path, SNIFF_BYTES)) or (
            DEFAULT_DELIMITER  # e.g. a single-column file we wrote ourselves
        )
        self.header: list[str] = []
        self._raw: BinaryIO | None = None
        self._text: io.TextIOWrapper | None = None
        self._reader: Any = None

    def __enter__(self) -> "CsvSource":
        self._raw = open(self._path, "rb")  # noqa: SIM115 - closed in __exit__
        self._text = io.TextIOWrapper(self._raw, encoding="utf-8-sig", newline="")
        self._reader = csv.reader(self._text, delimiter=self.delimiter, strict=True)
        try:
            self.header = self._read_header()
        except BaseException:
            self._text.close()
            raise
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._text is not None:
            self._text.close()  # also closes the underlying binary file

    def rows(self) -> Iterator[CsvRow]:
        while (values := self._next_row()) is not None:
            if values:  # an empty list is a blank line
                yield CsvRow(self._reader.line_num, values)

    def bytes_read(self) -> int:
        """Approximate input bytes consumed so far (the text layer reads ahead a little)."""
        return self._raw.tell() if self._raw is not None else 0

    def _read_header(self) -> list[str]:
        while (values := self._next_row()) is not None:
            if values:
                return values
        raise PermanentStepError("file is empty: no header row")

    def _next_row(self) -> list[str] | None:
        try:
            return next(self._reader)
        except StopIteration:
            return None
        except csv.Error as e:
            raise PermanentStepError(f"line {self._reader.line_num}: invalid CSV: {e}") from e
        except UnicodeDecodeError as e:
            raise PermanentStepError(
                f"line {self._reader.line_num + 1}: file is not valid UTF-8"
            ) from e


def check_header(header: list[str]) -> None:
    """A usable header has no blank and no duplicate column names."""
    if any(not name.strip() for name in header):
        raise PermanentStepError("header row contains an empty column name")
    seen: set[str] = set()
    for name in header:
        if name in seen:
            raise PermanentStepError(f"header row contains a duplicate column name: {name!r}")
        seen.add(name)


def utf8_text_writer(binary: BinaryIO) -> io.TextIOWrapper:
    """Text layer over a binary output. Flush or close it before leaving the AtomicWriter."""
    return io.TextIOWrapper(binary, encoding="utf-8", newline="")


def csv_writer(text: TextIO) -> Any:
    """Standard comma-separated writer with `\\n` line endings."""
    return csv.writer(text, lineterminator="\n")
