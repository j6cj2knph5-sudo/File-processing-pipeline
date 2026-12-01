"""Step `convert`: CSV -> JSON or JSON -> CSV, streamed.

CSV -> JSON: one pass. Every value stays a string (CSV has no types), so "007" stays "007".

JSON -> CSV: two passes over the input.
  1. Collect the ordered union of keys across all objects (first-seen order), capped at
     `max_columns`. Memory is bounded by the number of distinct keys, not by the file size.
  2. Write one row per object. Missing keys become empty cells; null becomes an empty cell;
     booleans become true/false; nested lists and objects become JSON text in the cell.

An empty JSON array (or objects with no keys) is refused: a CSV without a header row cannot be
read back, so producing one would create a file the pipeline itself rejects.
"""

from collections.abc import Callable
from typing import Self

from pipeline.config import Settings
from pipeline.domain.enums import FileType
from pipeline.domain.errors import IncompatibleStepError, PermanentStepError
from pipeline.domain.pipeline_spec import ConvertParams
from pipeline.steps.base import (
    CHECKPOINT_EVERY_ROWS,
    StepContext,
    StepResult,
    StepRunner,
    require_input,
)
from pipeline.steps.io.csv_io import CsvSource, check_header, csv_writer, utf8_text_writer
from pipeline.steps.io.json_io import JsonArrayWriter, JsonItem, JsonSource
from pipeline.steps.transform.operators import to_text
from pipeline.storage.atomic import AtomicWriter, WrittenFile

DEFAULT_MAX_COLUMNS = 1000


class ConvertRunner(StepRunner[ConvertParams]):
    """Converts between the formats listed in CONVERTERS. A new pair is one function + one entry."""

    name = "convert"

    def __init__(self, max_columns: int = DEFAULT_MAX_COLUMNS) -> None:
        self._max_columns = max_columns

    @classmethod
    def from_settings(cls, settings: Settings) -> Self:
        return cls(max_columns=settings.max_json_columns)

    @classmethod
    def output_type(
        cls, index: int, current: FileType | None, params: ConvertParams
    ) -> FileType | None:
        require_input(index, cls.name, current, frozenset(src for src, _ in CONVERTERS))
        target = FileType(params.output_format)
        if current == target:
            raise IncompatibleStepError(index, f"file is already {target.value}")
        if current is not None and (current, target) not in CONVERTERS:
            raise IncompatibleStepError(
                index, f"cannot convert a {current.value} file to {target.value}"
            )
        return target

    def run(self, ctx: StepContext[ConvertParams]) -> StepResult:
        target = FileType(ctx.params.output_format)
        converter = CONVERTERS.get((ctx.input_type, target))
        if converter is None:
            raise PermanentStepError(
                f"cannot convert a {ctx.input_type.value} file to {target.value}"
            )
        rows, written = converter(ctx, self._max_columns)

        ctx.progress.report(ctx.input_path.stat().st_size)
        return StepResult(output=written, output_type=target, meta={"rows": rows})


def _csv_to_json(ctx: StepContext[ConvertParams], _max_columns: int) -> tuple[int, WrittenFile]:
    rows = 0
    with CsvSource(ctx.input_path) as source, AtomicWriter(ctx.output_path) as out:
        header = source.header
        check_header(header)

        text = utf8_text_writer(out)
        with JsonArrayWriter(text) as writer:
            for row in source.rows():
                if len(row.values) != len(header):
                    raise PermanentStepError(
                        f"line {row.line}: expected {len(header)} fields, found {len(row.values)}"
                    )
                writer.write(dict(zip(header, row.values, strict=True)))
                rows += 1
                if rows % CHECKPOINT_EVERY_ROWS == 0:
                    ctx.checkpoint(source.bytes_read())
        text.flush()

    assert out.result is not None
    return rows, out.result


def _json_to_csv(ctx: StepContext[ConvertParams], max_columns: int) -> tuple[int, WrittenFile]:
    size = ctx.input_path.stat().st_size
    columns = _collect_columns(ctx, max_columns, size)

    rows = 0
    with JsonSource(ctx.input_path) as source, AtomicWriter(ctx.output_path) as out:
        text = utf8_text_writer(out)
        writer = csv_writer(text)
        writer.writerow(columns)
        for item in source.items():
            _require_object(item)
            writer.writerow([to_text(item.value.get(column)) for column in columns])
            rows += 1
            if rows % CHECKPOINT_EVERY_ROWS == 0:
                ctx.checkpoint(size // 2 + source.bytes_read() // 2)
        text.flush()

    assert out.result is not None
    return rows, out.result


def _collect_columns(ctx: StepContext[ConvertParams], max_columns: int, size: int) -> list[str]:
    """Pass 1 of JSON -> CSV: the ordered union of all keys."""
    columns: dict[str, None] = {}  # an ordered set
    objects = 0
    with JsonSource(ctx.input_path) as source:
        for item in source.items():
            _require_object(item)
            for key in item.value:
                if key not in columns:
                    if len(columns) >= max_columns:
                        raise PermanentStepError(
                            f"item {item.index}: more than {max_columns} distinct keys; "
                            "refusing to build a CSV with that many columns"
                        )
                    columns[key] = None
            objects += 1
            if objects % CHECKPOINT_EVERY_ROWS == 0:
                ctx.checkpoint(source.bytes_read() // 2)

    if objects == 0:
        raise PermanentStepError("nothing to convert: the JSON array is empty (CSV needs a header)")
    if not columns:
        raise PermanentStepError("nothing to convert: the JSON objects have no keys")
    return list(columns)


def _require_object(item: JsonItem) -> None:
    if not isinstance(item.value, dict):
        raise PermanentStepError(
            f"item {item.index}: expected an object, found {type(item.value).__name__}"
        )


Converter = Callable[[StepContext[ConvertParams], int], tuple[int, WrittenFile]]

# (input type, output type) -> function. The type rules above are derived from these keys.
CONVERTERS: dict[tuple[FileType, FileType], Converter] = {
    (FileType.CSV, FileType.JSON): _csv_to_json,
    (FileType.JSON, FileType.CSV): _json_to_csv,
}
