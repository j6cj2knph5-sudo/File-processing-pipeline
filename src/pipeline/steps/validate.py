"""Step `validate`: check the file really is the expected type and is not corrupted.

Reads the whole file once as a stream (O(1) memory) and fails with the line / item number of the
first problem. Produces metadata but no new file (passthrough: output == input).
"""

from typing import Any

from pipeline.domain.enums import FileType
from pipeline.domain.errors import IncompatibleStepError, PermanentStepError
from pipeline.domain.pipeline_spec import ValidateParams
from pipeline.steps.base import (
    CHECKPOINT_EVERY_ROWS,
    DATA_TYPES,
    StepContext,
    StepResult,
    StepRunner,
    require_input,
)
from pipeline.steps.io.csv_io import CsvSource, check_header
from pipeline.steps.io.json_io import JsonSource
from pipeline.storage.local import read_head, sha256_file

MAX_REPORTED_COLUMNS = 200
_UTF8_BOM = b"\xef\xbb\xbf"


class ValidateRunner(StepRunner[ValidateParams]):
    name = "validate"
    accepts = DATA_TYPES

    @classmethod
    def output_type(
        cls, index: int, current: FileType | None, params: ValidateParams
    ) -> FileType | None:
        require_input(index, cls.name, current, cls.accepts)
        expected = FileType(params.expected_type)
        if current is not None and current != expected:
            raise IncompatibleStepError(
                index, f"validate expects {expected.value} but the file is {current.value}"
            )
        return expected

    def run(self, ctx: StepContext[ValidateParams]) -> StepResult:
        expected = FileType(ctx.params.expected_type)
        if ctx.input_type != expected:
            raise PermanentStepError(
                f"expected a {expected.value} file but the file is {ctx.input_type.value}"
            )

        scan = _scan_csv if expected is FileType.CSV else _scan_json
        meta = scan(ctx)

        size = ctx.input_path.stat().st_size
        ctx.progress.report(size)
        meta.update(
            size_bytes=size,
            type=expected.value,
            encoding="utf-8-sig" if read_head(ctx.input_path, 3) == _UTF8_BOM else "utf-8",
            sha256=sha256_file(ctx.input_path),
        )
        return StepResult(meta=meta)


def _scan_csv(ctx: StepContext[ValidateParams]) -> dict[str, Any]:
    with CsvSource(ctx.input_path) as source:
        header = source.header
        check_header(header)

        row_count = 0
        for row in source.rows():
            if len(row.values) != len(header):
                raise PermanentStepError(
                    f"line {row.line}: expected {len(header)} fields, found {len(row.values)}"
                )
            row_count += 1
            if row_count % CHECKPOINT_EVERY_ROWS == 0:
                ctx.checkpoint(source.bytes_read())

    return {
        "row_count": row_count,
        "columns": header[:MAX_REPORTED_COLUMNS],
        "columns_truncated": len(header) > MAX_REPORTED_COLUMNS,
    }


def _scan_json(ctx: StepContext[ValidateParams]) -> dict[str, Any]:
    columns: dict[str, None] = {}  # ordered set of keys, in order of first appearance
    with JsonSource(ctx.input_path) as source:
        row_count = 0
        for item in source.items():
            if not isinstance(item.value, dict):
                raise PermanentStepError(
                    f"item {item.index}: expected an object, found {type(item.value).__name__}"
                )
            for key in item.value:
                if len(columns) < MAX_REPORTED_COLUMNS:
                    columns.setdefault(key)
            row_count += 1
            if row_count % CHECKPOINT_EVERY_ROWS == 0:
                ctx.checkpoint(source.bytes_read())

    return {
        "row_count": row_count,
        "columns": list(columns),
        "columns_truncated": len(columns) >= MAX_REPORTED_COLUMNS,
    }
