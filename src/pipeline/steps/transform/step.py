"""Step `transform`: filter rows, apply simple text transforms, select columns.

Per row the order is: filter (sees the original values) -> transforms -> select. Rows are
streamed one at a time from input to output, so memory does not depend on file size.
The output has the same format as the input (CSV stays CSV, JSON stays JSON). CSV output is
always comma-separated with `\\n` line endings, whatever delimiter the input used.
"""

from dataclasses import dataclass
from typing import Any

from pipeline.domain.enums import FileType
from pipeline.domain.errors import PermanentStepError
from pipeline.domain.pipeline_spec import TransformParams
from pipeline.steps.base import (
    CHECKPOINT_EVERY_ROWS,
    DATA_TYPES,
    StepContext,
    StepResult,
    StepRunner,
)
from pipeline.steps.io.csv_io import CsvSource, check_header, csv_writer, utf8_text_writer
from pipeline.steps.io.json_io import JsonArrayWriter, JsonSource
from pipeline.steps.transform.operators import CellError, apply_transform, matches
from pipeline.storage.atomic import AtomicWriter, WrittenFile


@dataclass(frozen=True)
class _Outcome:
    rows_in: int
    rows_out: int
    written: WrittenFile


class RowProcessor:
    """Applies the configured filter / transforms / select to one row (a dict)."""

    def __init__(self, params: TransformParams) -> None:
        self._filters = params.filter
        self._transforms = params.transforms
        self.select = params.select_columns

    def referenced_columns(self) -> list[str]:
        """Every column the params mention, without duplicates, in first-mention order."""
        names = [c.column for c in self._filters]
        names += [t.column for t in self._transforms]
        names += self.select or []
        return list(dict.fromkeys(names))

    def process(self, row: dict[str, Any], label: str, position: int) -> dict[str, Any] | None:
        """Return the output row, or None if the row is filtered out.

        `label` and `position` ("line", 12) are only used to build error messages.
        """
        for condition in self._filters:
            cell = _get(row, condition.column, label, position)
            try:
                keep = matches(condition.op, cell, condition.value)
            except CellError as e:
                raise PermanentStepError(
                    f"{label} {position}: column {condition.column!r}: {e}"
                ) from e
            if not keep:
                return None

        for transform in self._transforms:
            cell = _get(row, transform.column, label, position)
            row[transform.column] = apply_transform(transform.op, cell)

        if self.select is not None:
            return {column: _get(row, column, label, position) for column in self.select}
        return row


class TransformRunner(StepRunner[TransformParams]):
    name = "transform"
    accepts = DATA_TYPES  # the output keeps the input's type (the default rule)

    def run(self, ctx: StepContext[TransformParams]) -> StepResult:
        if ctx.input_type is FileType.CSV:
            outcome = _transform_csv(ctx)
        elif ctx.input_type is FileType.JSON:
            outcome = _transform_json(ctx)
        else:
            raise PermanentStepError(f"transform cannot process a {ctx.input_type.value} file")

        ctx.progress.report(ctx.input_path.stat().st_size)
        return StepResult(
            output=outcome.written,
            output_type=ctx.input_type,
            meta={"rows_in": outcome.rows_in, "rows_out": outcome.rows_out},
        )


def _transform_csv(ctx: StepContext[TransformParams]) -> _Outcome:
    processor = RowProcessor(ctx.params)
    rows_in = rows_out = 0

    with CsvSource(ctx.input_path) as source:
        header = source.header
        check_header(header)
        _require_columns(processor.referenced_columns(), header)
        out_columns = processor.select or header

        with AtomicWriter(ctx.output_path) as out:
            text = utf8_text_writer(out)
            writer = csv_writer(text)
            writer.writerow(out_columns)

            for row in source.rows():
                if len(row.values) != len(header):
                    raise PermanentStepError(
                        f"line {row.line}: expected {len(header)} fields, found {len(row.values)}"
                    )
                rows_in += 1
                kept = processor.process(
                    dict(zip(header, row.values, strict=True)), "line", row.line
                )
                if kept is not None:
                    writer.writerow([kept[column] for column in out_columns])
                    rows_out += 1
                if rows_in % CHECKPOINT_EVERY_ROWS == 0:
                    ctx.checkpoint(source.bytes_read())

            text.flush()

    assert out.result is not None
    return _Outcome(rows_in, rows_out, out.result)


def _transform_json(ctx: StepContext[TransformParams]) -> _Outcome:
    processor = RowProcessor(ctx.params)
    rows_in = rows_out = 0

    with JsonSource(ctx.input_path) as source, AtomicWriter(ctx.output_path) as out:
        text = utf8_text_writer(out)
        with JsonArrayWriter(text) as writer:
            for item in source.items():
                if not isinstance(item.value, dict):
                    raise PermanentStepError(
                        f"item {item.index}: expected an object, found {type(item.value).__name__}"
                    )
                rows_in += 1
                kept = processor.process(item.value, "item", item.index)
                if kept is not None:
                    writer.write(kept)
                    rows_out += 1
                if rows_in % CHECKPOINT_EVERY_ROWS == 0:
                    ctx.checkpoint(source.bytes_read())
        text.flush()

    assert out.result is not None
    return _Outcome(rows_in, rows_out, out.result)


def _get(row: dict[str, Any], column: str, label: str, position: int) -> Any:
    try:
        return row[column]
    except KeyError:
        raise PermanentStepError(f"{label} {position}: column {column!r} not found") from None


def _require_columns(referenced: list[str], header: list[str]) -> None:
    missing = [name for name in referenced if name not in header]
    if missing:
        raise PermanentStepError(
            f"column {missing[0]!r} not found in the header (available: {', '.join(header)})"
        )
