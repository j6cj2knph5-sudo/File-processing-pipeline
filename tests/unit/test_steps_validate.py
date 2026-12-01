import hashlib

import pytest

from factories import make_csv, make_json, sample_rows, write_bytes
from pipeline.domain.enums import FileType
from pipeline.domain.errors import PermanentStepError, StepInterruptedError
from pipeline.domain.pipeline_spec import ValidateParams
from pipeline.steps.registry import RUNNER_CLASSES, get_runner
from pipeline.steps.validate import MAX_REPORTED_COLUMNS, ValidateRunner

CSV_PARAMS = ValidateParams(expected_type="csv")
JSON_PARAMS = ValidateParams(expected_type="json")


@pytest.fixture
def runner() -> ValidateRunner:
    return ValidateRunner()


class TestCsv:
    def test_valid_file_returns_metadata_and_no_output(self, runner, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", sample_rows(50))
        result = runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV))

        assert result.output is None  # passthrough
        assert result.output_type is None
        assert result.meta == {
            "row_count": 50,
            "columns": ["name", "email", "age"],
            "columns_truncated": False,
            "size_bytes": path.stat().st_size,
            "type": "csv",
            "encoding": "utf-8",
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }

    def test_header_only_file_is_valid_with_zero_rows(self, runner, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", [])
        assert runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV)).meta["row_count"] == 0

    def test_bom_is_reported_as_encoding(self, runner, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", sample_rows(2), bom=True)
        meta = runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV)).meta
        assert meta["encoding"] == "utf-8-sig"
        assert meta["columns"][0] == "name"

    def test_blank_lines_are_not_counted_as_rows(self, runner, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b"a,b\n1,2\n\n3,4\n\n")
        assert runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV)).meta["row_count"] == 2

    def test_inconsistent_column_count_reports_the_line(self, runner, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b"a,b,c\n1,2,3\n4,5\n6,7,8\n")
        with pytest.raises(PermanentStepError, match=r"line 3: expected 3 fields, found 2"):
            runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV))

    def test_too_many_fields_is_also_an_error(self, runner, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b"a,b\n1,2,3\n")
        with pytest.raises(PermanentStepError, match="line 2"):
            runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV))

    def test_error_deep_in_the_file_is_found(self, runner, make_ctx, tmp_path) -> None:
        rows = sample_rows(5000) + [["short"]] + sample_rows(10)
        path = make_csv(tmp_path / "in.csv", rows)
        with pytest.raises(PermanentStepError, match="line 5002"):
            runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV))

    @pytest.mark.parametrize(
        ("content", "message"),
        [
            (b"a,,c\n1,2,3\n", "empty column name"),
            (b"a, ,c\n1,2,3\n", "empty column name"),
            (b"a,b,a\n1,2,3\n", "duplicate column name: 'a'"),
            (b"", "empty"),
            (b'a,b\n1,"open\n', "invalid CSV"),
            (b"a,b\n1,2\n\xff,3\n", "UTF-8"),
        ],
    )
    def test_corrupt_files(self, runner, make_ctx, tmp_path, content, message) -> None:
        path = write_bytes(tmp_path / "in.csv", content)
        with pytest.raises(PermanentStepError, match=message):
            runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV))

    def test_quoted_multiline_field_counts_as_one_row(self, runner, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b'a,b\n"x\ny",1\n2,3\n')
        assert runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV)).meta["row_count"] == 2

    def test_wide_header_is_capped_in_metadata(self, runner, make_ctx, tmp_path) -> None:
        header = [f"c{i}" for i in range(MAX_REPORTED_COLUMNS + 50)]
        path = make_csv(tmp_path / "in.csv", [], header=header)
        meta = runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV)).meta
        assert len(meta["columns"]) == MAX_REPORTED_COLUMNS
        assert meta["columns_truncated"] is True


class TestJson:
    def test_valid_file_returns_metadata(self, runner, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": 1}, {"a": 2, "b": "x"}, {"c": None}])
        meta = runner.run(make_ctx(JSON_PARAMS, path, FileType.JSON)).meta

        assert meta["row_count"] == 3
        assert meta["columns"] == ["a", "b", "c"]  # union of keys, first-seen order
        assert meta["type"] == "json"
        assert meta["size_bytes"] == path.stat().st_size

    def test_empty_array_is_valid(self, runner, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [])
        assert runner.run(make_ctx(JSON_PARAMS, path, FileType.JSON)).meta["row_count"] == 0

    def test_bom_is_reported(self, runner, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.json", b'\xef\xbb\xbf[{"a": 1}]')
        assert (
            runner.run(make_ctx(JSON_PARAMS, path, FileType.JSON)).meta["encoding"] == "utf-8-sig"
        )

    def test_item_that_is_not_an_object_reports_its_index(self, runner, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": 1}, {"a": 2}, 3, {"a": 4}])
        with pytest.raises(PermanentStepError, match="item 3: expected an object, found int"):
            runner.run(make_ctx(JSON_PARAMS, path, FileType.JSON))

    def test_nested_array_item_is_rejected(self, runner, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [[1, 2]])
        with pytest.raises(PermanentStepError, match="found list"):
            runner.run(make_ctx(JSON_PARAMS, path, FileType.JSON))

    @pytest.mark.parametrize(
        ("content", "message"),
        [
            (b'{"a": 1}', "must be an array"),
            (b"", "empty"),
            (b'[{"a": 1}, {"a"', "invalid JSON after item 1"),
            (b'[{"a": 1}] garbage', "invalid JSON"),
            (b'[{"a": "\xff"}]', "invalid JSON"),
        ],
    )
    def test_corrupt_files(self, runner, make_ctx, tmp_path, content, message) -> None:
        path = write_bytes(tmp_path / "in.json", content)
        with pytest.raises(PermanentStepError, match=message):
            runner.run(make_ctx(JSON_PARAMS, path, FileType.JSON))

    def test_many_distinct_keys_are_capped(self, runner, make_ctx, tmp_path) -> None:
        items = [{f"k{i}": i for i in range(MAX_REPORTED_COLUMNS + 50)}]
        path = make_json(tmp_path / "in.json", items)
        meta = runner.run(make_ctx(JSON_PARAMS, path, FileType.JSON)).meta
        assert len(meta["columns"]) == MAX_REPORTED_COLUMNS
        assert meta["columns_truncated"] is True


class TestTypeMismatch:
    def test_expected_csv_but_input_is_json(self, runner, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": 1}])
        with pytest.raises(PermanentStepError, match="expected a csv file but the file is json"):
            runner.run(make_ctx(CSV_PARAMS, path, FileType.JSON))


class TestProgressAndStop:
    def test_reports_progress_during_the_scan_and_finishes_at_the_file_size(
        self, runner, make_ctx, tmp_path, progress
    ) -> None:
        path = make_csv(tmp_path / "in.csv", sample_rows(5500))
        runner.run(make_ctx(CSV_PARAMS, path, FileType.CSV))

        assert len(progress.reports) >= 5  # one per 1000 rows, plus the final report
        assert progress.reports == sorted(progress.reports)
        assert progress.reports[-1] == path.stat().st_size

    def test_stop_request_interrupts_a_long_scan(self, runner, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", sample_rows(5000))
        ctx = make_ctx(CSV_PARAMS, path, FileType.CSV, should_stop=lambda: True)
        with pytest.raises(StepInterruptedError):
            runner.run(ctx)

    def test_stop_request_interrupts_json_too(self, runner, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": i} for i in range(3000)])
        ctx = make_ctx(JSON_PARAMS, path, FileType.JSON, should_stop=lambda: True)
        with pytest.raises(StepInterruptedError):
            runner.run(ctx)


class TestRegistry:
    def test_validate_is_registered(self) -> None:
        assert isinstance(get_runner("validate"), ValidateRunner)
        assert "validate" in RUNNER_CLASSES

    def test_unknown_step_is_a_clear_error(self) -> None:
        with pytest.raises(KeyError, match="no implementation registered for step 'nope'"):
            get_runner("nope")
