"""Builders for sample input files used across unit and integration tests."""

import csv
import io
import json
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any


def make_csv(
    path: Path,
    rows: Iterable[Sequence[Any]],
    header: Sequence[str] = ("name", "email", "age"),
    delimiter: str = ",",
    bom: bool = False,
) -> Path:
    """Write a well-formed CSV. Returns `path`."""
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, delimiter=delimiter, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    path.write_bytes((b"\xef\xbb\xbf" if bom else b"") + buffer.getvalue().encode("utf-8"))
    return path


def make_json(path: Path, items: Iterable[Any]) -> Path:
    """Write a top-level JSON array. Returns `path`."""
    path.write_text(json.dumps(list(items), ensure_ascii=False), encoding="utf-8")
    return path


def sample_rows(count: int) -> list[list[Any]]:
    return [[f"user{i}", f"user{i}@example.com", 20 + i % 50] for i in range(count)]


def write_bytes(path: Path, data: bytes) -> Path:
    path.write_bytes(data)
    return path
