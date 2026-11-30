import hashlib
import json
from pathlib import Path

import pytest

from factories import make_csv, make_json, sample_rows, write_bytes
from pipeline.domain.enums import FileType
from pipeline.domain.errors import PermanentStepError, StepInterruptedError
from pipeline.domain.pipeline_spec import ConvertParams
from pipeline.steps.convert import ConvertRunner
from pipeline.steps.io.csv_io import CsvSource
from pipeline.steps.registry import get_runner

CSV, JSON = FileType.CSV, FileType.JSON


def run(make_ctx, path: Path, input_type: FileType, target: str, runner=None):
    ctx = make_ctx(ConvertParams.model_validate({"output_format": target}), path, input_type)
    return (runner or ConvertRunner()).run(ctx)


def read_csv(path: Path) -> tuple[list[str], list[list[str]]]:
    with CsvSource(path) as src:
        return src.header, [r.values for r in src.rows()]


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def leftover_files(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir())


class TestCsvToJson:
    def test_rows_become_objects_with_string_values(self, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", [["bob", "b@x.com", 30], ["ann", "a@x.com", 25]])
        result = run(make_ctx, path, CSV, "json")

        assert read_json(result.output.path) == [
            {"name": "bob", "email": "b@x.com", "age": "30"},
            {"name": "ann", "email": "a@x.com", "age": "25"},
        ]
        assert result.output_type is JSON
        assert result.meta == {"rows": 2}

    def test_no_type_inference(self, make_ctx, tmp_path) -> None:
        path = make_csv(
            tmp_path / "in.csv", [["007", "true", "1.50", ""]], header=["a", "b", "c", "d"]
        )
        (item,) = read_json(run(make_ctx, path, CSV, "json").output.path)
        assert item == {"a": "007", "b": "true", "c": "1.50", "d": ""}

    def test_header_only_file_gives_an_empty_array(self, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", [])
        result = run(make_ctx, path, CSV, "json")
        assert read_json(result.output.path) == []
        assert result.meta == {"rows": 0}

    def test_bom_and_other_delimiter(self, make_ctx, tmp_path) -> None:
        path = make_csv(
            tmp_path / "in.csv", [["x", "1"]], header=["k", "v"], delimiter=";", bom=True
        )
        assert read_json(run(make_ctx, path, CSV, "json").output.path) == [{"k": "x", "v": "1"}]

    def test_blank_lines_are_skipped(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b"a,b\n\n1,2\n\n3,4\n")
        assert len(read_json(run(make_ctx, path, CSV, "json").output.path)) == 2

    def test_special_characters_survive(self, make_ctx, tmp_path) -> None:
        values = [["a,b", 'say "hi"'], ["line1\nline2", "דני ü"]]
        path = make_csv(tmp_path / "in.csv", values, header=["x", "y"])
        items = read_json(run(make_ctx, path, CSV, "json").output.path)
        assert items == [
            {"x": "a,b", "y": 'say "hi"'},
            {"x": "line1\nline2", "y": "דני ü"},
        ]

    def test_wrong_field_count_reports_the_line(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b"a,b,c\n1,2,3\n4,5\n")
        with pytest.raises(PermanentStepError, match="line 3: expected 3 fields, found 2"):
            run(make_ctx, path, CSV, "json")

    def test_duplicate_header_is_rejected(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b"a,a\n1,2\n")
        with pytest.raises(PermanentStepError, match="duplicate column name"):
            run(make_ctx, path, CSV, "json")

    def test_empty_file_is_rejected(self, make_ctx, tmp_path) -> None:
        with pytest.raises(PermanentStepError, match="empty"):
            run(make_ctx, write_bytes(tmp_path / "in.csv", b""), CSV, "json")

    def test_failure_leaves_no_output(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b"a,b\n" + b"1,2\n" * 2000 + b"3\n")
        with pytest.raises(PermanentStepError):
            run(make_ctx, path, CSV, "json")
        assert leftover_files(tmp_path) == ["in.csv"]


class TestJsonToCsv:
    def test_header_is_the_ordered_union_of_keys(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": 1, "b": 2}, {"c": 3, "a": 4}])
        result = run(make_ctx, path, JSON, "csv")

        header, rows = read_csv(result.output.path)
        assert header == ["a", "b", "c"]
        assert rows == [["1", "2", ""], ["4", "", "3"]]
        assert result.output_type is CSV

    def test_null_bool_and_numbers(self, make_ctx, tmp_path) -> None:
        path = make_json(
            tmp_path / "in.json", [{"n": None, "t": True, "f": False, "i": 0, "x": 2.5}]
        )
        _, rows = read_csv(run(make_ctx, path, JSON, "csv").output.path)
        assert rows == [["", "true", "false", "0", "2.5"]]

    def test_nested_values_become_json_text(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"tags": ["x", "ü"], "meta": {"k": 1}}])
        _, rows = read_csv(run(make_ctx, path, JSON, "csv").output.path)
        assert json.loads(rows[0][0]) == ["x", "ü"]
        assert json.loads(rows[0][1]) == {"k": 1}

    def test_strings_with_commas_quotes_and_newlines(self, make_ctx, tmp_path) -> None:
        items = [{"s": 'a,"b"\nc'}]
        path = make_json(tmp_path / "in.json", items)
        _, rows = read_csv(run(make_ctx, path, JSON, "csv").output.path)
        assert rows == [['a,"b"\nc']]

    def test_empty_array_is_refused_with_a_reason(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [])
        with pytest.raises(PermanentStepError, match="JSON array is empty"):
            run(make_ctx, path, JSON, "csv")

    def test_objects_without_keys_are_refused(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{}, {}])
        with pytest.raises(PermanentStepError, match="no keys"):
            run(make_ctx, path, JSON, "csv")

    def test_non_object_item_reports_its_index(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": 1}, "oops"])
        with pytest.raises(PermanentStepError, match="item 2: expected an object, found str"):
            run(make_ctx, path, JSON, "csv")

    def test_column_limit_is_enforced(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": 1, "b": 2}, {"c": 3}])
        with pytest.raises(PermanentStepError, match="item 2: more than 2 distinct keys"):
            run(make_ctx, path, JSON, "csv", runner=ConvertRunner(max_columns=2))

    def test_column_limit_boundary_is_allowed(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": 1, "b": 2, "c": 3}])
        header, _ = read_csv(
            run(make_ctx, path, JSON, "csv", runner=ConvertRunner(max_columns=3)).output.path
        )
        assert header == ["a", "b", "c"]

    def test_failure_leaves_no_output(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": 1}, 5])
        with pytest.raises(PermanentStepError):
            run(make_ctx, path, JSON, "csv")
        assert leftover_files(tmp_path) == ["in.json"]

    def test_wide_and_sparse_objects(self, make_ctx, tmp_path) -> None:
        items = [{f"k{i}": i} for i in range(300)]
        header, rows = read_csv(
            run(make_ctx, make_json(tmp_path / "in.json", items), JSON, "csv").output.path
        )
        assert len(header) == 300
        assert rows[0][0] == "0" and rows[0][1] == "" and rows[299][299] == "299"


class TestRoundTrip:
    def test_csv_json_csv_keeps_every_cell(self, make_ctx, tmp_path) -> None:
        values = [["a,b", 'say "hi"', ""], ["line1\nline2", "דני", "  padded  "]]
        original = make_csv(tmp_path / "in.csv", values, header=["x", "y", "z"])

        as_json = run(make_ctx, original, CSV, "json").output.path
        back = run(make_ctx, as_json, JSON, "csv").output.path

        assert read_csv(back) == (["x", "y", "z"], [[str(c) for c in row] for row in values])

    def test_json_csv_json_turns_values_into_strings(self, make_ctx, tmp_path) -> None:
        items = [{"name": "bob", "age": 30, "ok": True, "note": None}]
        as_csv = run(make_ctx, make_json(tmp_path / "in.json", items), JSON, "csv").output.path
        as_json = run(make_ctx, as_csv, CSV, "json").output.path
        assert read_json(as_json) == [{"name": "bob", "age": "30", "ok": "true", "note": ""}]


class TestGeneral:
    def test_same_format_is_refused_at_runtime(self, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", sample_rows(1))
        with pytest.raises(PermanentStepError, match="cannot convert a csv file to csv"):
            run(make_ctx, path, CSV, "csv")

    def test_other_input_types_are_refused(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.gz", b"\x1f\x8b" + b"\x00" * 20)
        with pytest.raises(PermanentStepError, match="cannot convert a gzip file"):
            run(make_ctx, path, FileType.GZIP, "json")

    def test_output_size_and_hash_are_correct(self, make_ctx, tmp_path) -> None:
        result = run(make_ctx, make_csv(tmp_path / "in.csv", sample_rows(10)), CSV, "json")
        data = result.output.path.read_bytes()
        assert result.output.size == len(data)
        assert result.output.sha256 == hashlib.sha256(data).hexdigest()

    def test_progress_is_monotonic_and_ends_at_input_size(
        self, make_ctx, tmp_path, progress
    ) -> None:
        path = make_json(tmp_path / "in.json", [{"a": i, "b": "x"} for i in range(5000)])
        run(make_ctx, path, JSON, "csv")
        assert len(progress.reports) >= 3
        assert progress.reports == sorted(progress.reports)
        assert progress.reports[-1] == path.stat().st_size

    def test_stop_request_interrupts_and_leaves_nothing(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": i} for i in range(3000)])
        ctx = make_ctx(ConvertParams.model_validate({"output_format": "csv"}), path, JSON)
        ctx.should_stop = lambda: True
        with pytest.raises(StepInterruptedError):
            ConvertRunner().run(ctx)
        assert leftover_files(tmp_path) == ["in.json"]

    def test_registered(self) -> None:
        assert isinstance(get_runner("convert"), ConvertRunner)
