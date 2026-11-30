"""Detect a file's type from its first bytes. The filename is never trusted.

Supported: gzip, zip, json (top-level array), csv. Anything else returns None (HTTP 415).
"""

import codecs
import csv
from pathlib import PurePath

from pipeline.domain.enums import FileType

SNIFF_BYTES = 8 * 1024
CSV_DELIMITERS = ",;\t|"

_GZIP_MAGIC = b"\x1f\x8b"
_ZIP_MAGIC = b"PK\x03\x04"
_JSON_WHITESPACE = b" \t\r\n"
_UTF8_BOM = codecs.BOM_UTF8

_EXPECTED_EXTENSIONS = {
    FileType.CSV: {".csv", ".tsv", ".txt"},
    FileType.JSON: {".json"},
    FileType.GZIP: {".gz", ".gzip"},
    FileType.ZIP: {".zip"},
}


def sniff_file_type(head: bytes) -> FileType | None:
    """Classify a file from its first `SNIFF_BYTES` bytes (shorter files: the whole file)."""
    if head.startswith(_GZIP_MAGIC):
        return FileType.GZIP
    if head.startswith(_ZIP_MAGIC):
        return FileType.ZIP
    if _starts_like_json(head):
        # Anything that opens with `[` or `{` is treated as JSON or rejected, never as CSV:
        # `[1, 2, 3]` and `{"a": 1, "b": 2}` would otherwise sniff as CSV and fail confusingly.
        return FileType.JSON if _looks_like_json_array(head) else None
    if detect_csv_delimiter(head) is not None:
        return FileType.CSV
    return None


def detect_csv_delimiter(head: bytes) -> str | None:
    """Return the CSV delimiter if `head` looks like CSV text with a header row, else None.

    Requirements: valid UTF-8 (a BOM is allowed, a multi-byte character cut off at the end of
    the sample is fine), no control characters, a delimiter that `csv.Sniffer` can determine,
    and a first line with at least two fields.
    """
    text = _decode_sample(head)
    if text is None:
        return None

    if len(head) >= SNIFF_BYTES and "\n" in text:
        text = text[: text.rindex("\n") + 1]  # drop the last, probably cut-off, line

    lines = text.splitlines()
    first_line = lines[0] if lines else ""
    delimiter = _sniff_delimiter(text) or _header_delimiter(first_line)
    if delimiter is None:
        return None

    header_fields = next(csv.reader([first_line], delimiter=delimiter), [])
    return delimiter if len(header_fields) >= 2 else None


def _sniff_delimiter(text: str) -> str | None:
    try:
        return csv.Sniffer().sniff(text, delimiters=CSV_DELIMITERS).delimiter
    except csv.Error:
        return None


def _header_delimiter(first_line: str) -> str | None:
    """Fallback for ragged files: the candidate delimiter that splits the header line the most.

    Rows with the wrong number of fields are a validation problem, not a type problem, so the
    file must still be recognised as CSV here; the validate step then reports the line.
    """
    counts = {d: first_line.count(d) for d in CSV_DELIMITERS}
    best = max(counts, key=lambda d: counts[d])
    return best if counts[best] > 0 else None


def extension_matches(filename: str, file_type: FileType) -> bool:
    """False only when the name has a *known* extension that contradicts the detected type.

    Used to log a warning; the detected type always wins.
    """
    suffix = PurePath(filename).suffix.lower()
    known = set().union(*_EXPECTED_EXTENSIONS.values())
    return suffix not in known or suffix in _EXPECTED_EXTENSIONS[file_type]


def _starts_like_json(head: bytes) -> bool:
    data = head.removeprefix(_UTF8_BOM).lstrip(_JSON_WHITESPACE)
    return data[:1] in (b"[", b"{")


def _looks_like_json_array(head: bytes) -> bool:
    data = head.removeprefix(_UTF8_BOM).lstrip(_JSON_WHITESPACE)
    if not data.startswith(b"["):
        return False
    rest = data[1:].lstrip(_JSON_WHITESPACE)
    # A JSON array of objects starts `[{` or is empty `[]`. (An all-whitespace rest means the
    # sample ended early; treat it as JSON and let the validate step decide.)
    return rest == b"" or rest[:1] in (b"{", b"]")


def _decode_sample(head: bytes) -> str | None:
    if not head:
        return None
    decoder = codecs.getincrementaldecoder("utf-8-sig")()
    try:
        text = decoder.decode(head, final=False)  # tolerates a truncated last character
    except UnicodeDecodeError:
        return None
    if any(ch < " " and ch not in "\r\n\t" for ch in text):
        return None  # binary data
    return text
