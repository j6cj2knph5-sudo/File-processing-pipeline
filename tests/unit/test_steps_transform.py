import json
from pathlib import Path

import pytest

from factories import make_csv, make_json, sample_rows, write_bytes
from pipeline.domain.enums import FileType
from pipeline.domain.errors import PermanentStepError, StepInterruptedError
from pipeline.domain.pipeline_spec import TransformParams
from pipeline.steps.io.csv_io import CsvSource
from pipeline.steps.registry import get_runner
from pipeline.steps.transform.step import RowProcessor, TransformRunner

CSV, JSON = FileType.CSV, FileType.JSON

PEOPLE = [
    ["bob", "  Bob@X.com ", 30],
    ["ann", "ann@x.com", 17],
    ["cat", "", 45],
    ["dan", "DAN@X.COM", 22],
]


def params(**kwargs) -> TransformParams:
    return TransformParams.model_validate(kwargs)


def run(make_ctx, input_path: Path, input_type: FileType, **kwargs):
    return TransformRunner().run(make_ctx(params(**kwargs), input_path, input_type))


def read_csv(path: Path) -> tuple[list[str], list[list[str]]]:
    with CsvSource(path) as src:
        return src.header, [r.values for r in src.rows()]


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def leftover_files(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir())


class TestCsv:
    @pytest.fixture
    def people(self, tmp_path: Path) -> Path:
        return make_csv(tmp_path / "in.csv", PEOPLE)

    def test_select_columns_keeps_requested_order(self, make_ctx, people) -> None:
        result = run(make_ctx, people, CSV, select_columns=["age", "name"])

        header, rows = read_csv(result.output.path)
        assert header == ["age", "name"]
        assert rows[0] == ["30", "bob"]
        assert result.output_type is CSV
        assert result.meta == {"rows_in": 4, "rows_out": 4}

    def test_filter_numeric(self, make_ctx, people) -> None:
        result = run(make_ctx, people, CSV, filter=[{"column": "age", "op": "gte", "value": 22}])
        _, rows = read_csv(result.output.path)
        assert [r[0] for r in rows] == ["bob", "cat", "dan"]
        assert result.meta == {"rows_in": 4, "rows_out": 3}

    def test_multiple_conditions_are_and_combined(self, make_ctx, people) -> None:
        result = run(
            make_ctx,
            people,
            CSV,
            filter=[
                {"column": "age", "op": "gt", "value": 20},
                {"column": "email", "op": "not_empty"},
            ],
        )
        _, rows = read_csv(result.output.path)
        assert [r[0] for r in rows] == ["bob", "dan"]

    def test_filter_runs_before_select_so_it_can_use_unselected_columns(
        self, make_ctx, people
    ) -> None:
        result = run(
            make_ctx,
            people,
            CSV,
            filter=[{"column": "age", "op": "lt", "value": 20}],
            select_columns=["name"],
        )
        header, rows = read_csv(result.output.path)
        assert header == ["name"]
        assert rows == [["ann"]]

    def test_transforms_upper_lower_trim(self, make_ctx, people) -> None:
        result = run(
            make_ctx,
            people,
            CSV,
            transforms=[
                {"column": "name", "op": "upper"},
                {"column": "email", "op": "trim"},
                {"column": "email", "op": "lower"},
            ],
        )
        header, rows = read_csv(result.output.path)
        assert header == ["name", "email", "age"]
        assert rows[0] == ["BOB", "bob@x.com", "30"]
        assert rows[3] == ["DAN", "dan@x.com", "22"]

    def test_filter_sees_original_values_not_transformed_ones(self, make_ctx, people) -> None:
        result = run(
            make_ctx,
            people,
            CSV,
            filter=[{"column": "name", "op": "eq", "value": "bob"}],
            transforms=[{"column": "name", "op": "upper"}],
        )
        _, rows = read_csv(result.output.path)
        assert rows == [["BOB", "  Bob@X.com ", "30"]]  # only `name` was transformed

    def test_transforming_an_unselected_column_is_harmless(self, make_ctx, people) -> None:
        result = run(
            make_ctx,
            people,
            CSV,
            transforms=[{"column": "email", "op": "upper"}],
            select_columns=["name"],
        )
        header, _ = read_csv(result.output.path)
        assert header == ["name"]

    def test_no_row_matches_gives_header_only_file(self, make_ctx, people) -> None:
        result = run(make_ctx, people, CSV, filter=[{"column": "age", "op": "gt", "value": 99}])
        header, rows = read_csv(result.output.path)
        assert header == ["name", "email", "age"]
        assert rows == []
        assert result.meta["rows_out"] == 0

    def test_empty_cells_do_not_break_numeric_filters(self, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", [["a", 5], ["b", ""], ["c", 50]], header=["n", "v"])
        result = run(make_ctx, path, CSV, filter=[{"column": "v", "op": "gt", "value": 1}])
        _, rows = read_csv(result.output.path)
        assert [r[0] for r in rows] == ["a", "c"]

    def test_special_characters_survive(self, make_ctx, tmp_path) -> None:
        rows = [["a,b", 'say "hi"'], ["line1\nline2", "דני"]]
        path = make_csv(tmp_path / "in.csv", rows, header=["x", "y"])
        result = run(make_ctx, path, CSV, select_columns=["y", "x"])
        _, out = read_csv(result.output.path)
        assert out == [['say "hi"', "a,b"], ["דני", "line1\nline2"]]

    def test_bom_input_and_other_delimiter(self, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", PEOPLE, delimiter=";", bom=True)
        result = run(make_ctx, path, CSV, select_columns=["name"])
        assert read_csv(result.output.path) == (["name"], [["bob"], ["ann"], ["cat"], ["dan"]])
        assert not result.output.path.read_bytes().startswith(b"\xef\xbb\xbf")

    def test_single_column_output_can_be_read_back(self, make_ctx, people) -> None:
        result = run(make_ctx, people, CSV, select_columns=["name"])
        assert read_csv(result.output.path)[0] == ["name"]

    def test_output_file_has_correct_size_and_hash(self, make_ctx, people) -> None:
        import hashlib

        result = run(make_ctx, people, CSV, select_columns=["name"])
        data = result.output.path.read_bytes()
        assert result.output.size == len(data)
        assert result.output.sha256 == hashlib.sha256(data).hexdigest()


class TestCsvErrors:
    def test_unknown_column_is_reported_before_any_output_is_written(
        self, make_ctx, tmp_path
    ) -> None:
        path = make_csv(tmp_path / "in.csv", PEOPLE)
        ctx = make_ctx(params(select_columns=["name", "nope"]), path, CSV)
        with pytest.raises(PermanentStepError, match=r"column 'nope' not found.*name, email, age"):
            TransformRunner().run(ctx)
        assert not ctx.output_path.exists()

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"filter": [{"column": "zzz", "op": "not_empty"}]},
            {"transforms": [{"column": "zzz", "op": "upper"}]},
        ],
    )
    def test_unknown_column_in_filter_or_transform(self, make_ctx, tmp_path, kwargs) -> None:
        path = make_csv(tmp_path / "in.csv", PEOPLE)
        with pytest.raises(PermanentStepError, match="'zzz' not found"):
            run(make_ctx, path, CSV, **kwargs)

    def test_non_numeric_cell_reports_line_and_column(self, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", [["a", 1], ["b", "oops"], ["c", 3]], header=["n", "v"])
        with pytest.raises(PermanentStepError, match=r"line 3: column 'v': cannot read 'oops'"):
            run(make_ctx, path, CSV, filter=[{"column": "v", "op": "gt", "value": 0}])

    def test_row_with_wrong_field_count(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b"a,b\n1,2\n3\n")
        with pytest.raises(PermanentStepError, match="line 3: expected 2 fields, found 1"):
            run(make_ctx, path, CSV, select_columns=["a"])

    def test_duplicate_header_names_are_rejected(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b"a,a\n1,2\n")
        with pytest.raises(PermanentStepError, match="duplicate column name"):
            run(make_ctx, path, CSV, select_columns=["a"])

    def test_failure_leaves_no_output_and_no_temp_files(self, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", sample_rows(2000) + [["x", "y", "bad"]])
        ctx = make_ctx(params(filter=[{"column": "age", "op": "gt", "value": 0}]), path, CSV)
        with pytest.raises(PermanentStepError, match="line 2002"):
            TransformRunner().run(ctx)
        assert leftover_files(tmp_path) == ["in.csv"]

    def test_malformed_csv_is_a_permanent_error(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.csv", b'a,b\n1,"open\n')
        with pytest.raises(PermanentStepError, match="invalid CSV"):
            run(make_ctx, path, CSV, select_columns=["a"])


class TestJson:
    ITEMS = [
        {"name": "bob", "email": "  Bob@X.com ", "age": 30, "tags": ["a"]},
        {"name": "ann", "email": "ann@x.com", "age": 17, "tags": []},
        {"name": "cat", "email": None, "age": 45, "tags": ["b", "c"]},
    ]

    @pytest.fixture
    def people(self, tmp_path: Path) -> Path:
        return make_json(tmp_path / "in.json", self.ITEMS)

    def test_select_columns(self, make_ctx, people) -> None:
        result = run(make_ctx, people, JSON, select_columns=["name", "age"])
        assert read_json(result.output.path) == [
            {"name": "bob", "age": 30},
            {"name": "ann", "age": 17},
            {"name": "cat", "age": 45},
        ]
        assert result.output_type is JSON

    def test_filter_on_typed_values(self, make_ctx, people) -> None:
        result = run(make_ctx, people, JSON, filter=[{"column": "age", "op": "gt", "value": 20}])
        assert [i["name"] for i in read_json(result.output.path)] == ["bob", "cat"]

    def test_filter_on_empty_list_and_null(self, make_ctx, people) -> None:
        result = run(
            make_ctx,
            people,
            JSON,
            filter=[
                {"column": "tags", "op": "not_empty"},
                {"column": "email", "op": "not_empty"},
            ],
        )
        assert [i["name"] for i in read_json(result.output.path)] == ["bob"]

    def test_transforms_only_touch_strings(self, make_ctx, people) -> None:
        result = run(
            make_ctx,
            people,
            JSON,
            transforms=[{"column": "email", "op": "upper"}, {"column": "age", "op": "upper"}],
        )
        items = read_json(result.output.path)
        assert items[0]["email"] == "  BOB@X.COM "
        assert items[2]["email"] is None  # null stays null
        assert items[0]["age"] == 30  # number untouched
        assert items[0]["tags"] == ["a"]  # other columns pass through whole

    def test_no_selection_keeps_all_keys_including_extra_ones(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": " x ", "extra": {"k": 1}}])
        result = run(make_ctx, path, JSON, transforms=[{"column": "a", "op": "trim"}])
        assert read_json(result.output.path) == [{"a": "x", "extra": {"k": 1}}]

    def test_empty_result_is_an_empty_array(self, make_ctx, people) -> None:
        result = run(make_ctx, people, JSON, filter=[{"column": "age", "op": "gt", "value": 99}])
        assert read_json(result.output.path) == []

    def test_unicode_is_preserved(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"שם": "דני"}])
        result = run(make_ctx, path, JSON, select_columns=["שם"])
        assert "דני" in result.output.path.read_text(encoding="utf-8")

    def test_bom_input(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.json", b'\xef\xbb\xbf[{"a": 1}]')
        result = run(make_ctx, path, JSON, select_columns=["a"])
        assert read_json(result.output.path) == [{"a": 1}]

    def test_missing_key_in_an_item_reports_the_item(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": 1, "b": 2}, {"a": 3}, {"a": 4, "b": 5}])
        with pytest.raises(PermanentStepError, match="item 2: column 'b' not found"):
            run(make_ctx, path, JSON, select_columns=["a", "b"])

    def test_non_numeric_value_reports_the_item(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"n": 1}, {"n": "x"}])
        with pytest.raises(PermanentStepError, match=r"item 2: column 'n': cannot read 'x'"):
            run(make_ctx, path, JSON, filter=[{"column": "n", "op": "gt", "value": 0}])

    def test_item_that_is_not_an_object(self, make_ctx, tmp_path) -> None:
        path = make_json(tmp_path / "in.json", [{"a": 1}, 5])
        with pytest.raises(PermanentStepError, match="item 2: expected an object"):
            run(make_ctx, path, JSON, select_columns=["a"])

    def test_malformed_json_leaves_no_files(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.json", b'[{"a": 1}, {"a"')
        with pytest.raises(PermanentStepError, match="invalid JSON"):
            run(make_ctx, path, JSON, select_columns=["a"])
        assert leftover_files(tmp_path) == ["in.json"]


class TestGeneral:
    def test_other_input_types_are_refused(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.gz", b"\x1f\x8b" + b"\x00" * 20)
        with pytest.raises(PermanentStepError, match="cannot process a gzip file"):
            run(make_ctx, path, FileType.GZIP, select_columns=["a"])

    def test_progress_is_reported_and_ends_at_the_file_size(
        self, make_ctx, tmp_path, progress
    ) -> None:
        path = make_csv(tmp_path / "in.csv", sample_rows(5500))
        run(make_ctx, path, CSV, select_columns=["name"])
        assert len(progress.reports) >= 5
        assert progress.reports == sorted(progress.reports)
        assert progress.reports[-1] == path.stat().st_size

    @pytest.mark.parametrize("kind", ["csv", "json"])
    def test_stop_request_interrupts_and_leaves_no_output(self, make_ctx, tmp_path, kind) -> None:
        if kind == "csv":
            path, ftype = make_csv(tmp_path / "in.csv", sample_rows(3000)), CSV
        else:
            path, ftype = make_json(tmp_path / "in.json", [{"a": i} for i in range(3000)]), JSON
        ctx = make_ctx(params(select_columns=["a" if kind == "json" else "name"]), path, ftype)
        ctx.should_stop = lambda: True
        with pytest.raises(StepInterruptedError):
            TransformRunner().run(ctx)
        assert not ctx.output_path.exists()
        assert leftover_files(tmp_path) == [path.name]

    def test_large_file_filter_count_is_exact(self, make_ctx, tmp_path) -> None:
        rows = sample_rows(20_000)  # age = 20 + i % 50
        path = make_csv(tmp_path / "in.csv", rows)
        result = run(make_ctx, path, CSV, filter=[{"column": "age", "op": "lt", "value": 25}])
        assert result.meta == {"rows_in": 20_000, "rows_out": 20_000 // 50 * 5}

    def test_registered(self) -> None:
        assert isinstance(get_runner("transform"), TransformRunner)


class TestRowProcessor:
    def test_referenced_columns_are_unique_and_ordered(self) -> None:
        processor = RowProcessor(
            params(
                filter=[{"column": "b", "op": "not_empty"}, {"column": "a", "op": "not_empty"}],
                transforms=[{"column": "b", "op": "trim"}],
                select_columns=["c", "a"],
            )
        )
        assert processor.referenced_columns() == ["b", "a", "c"]
