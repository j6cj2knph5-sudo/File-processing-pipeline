import csv
import io
from pathlib import Path

import pytest

from factories import make_csv, make_json, write_bytes
from pipeline.domain.errors import PermanentStepError
from pipeline.steps.io import csv_io
from pipeline.steps.io.csv_io import CsvSource, csv_writer, utf8_text_writer
from pipeline.steps.io.json_io import JsonArrayWriter, JsonSource
from pipeline.storage.atomic import AtomicWriter


class TestCsvSource:
    def test_reads_header_and_rows_with_line_numbers(self, tmp_path: Path) -> None:
        path = make_csv(tmp_path / "a.csv", [["bob", "b@x.com", 30], ["ann", "a@x.com", 25]])
        with CsvSource(path) as src:
            assert src.header == ["name", "email", "age"]
            rows = list(src.rows())
        assert [r.values for r in rows] == [["bob", "b@x.com", "30"], ["ann", "a@x.com", "25"]]
        assert [r.line for r in rows] == [2, 3]

    def test_bom_is_stripped_from_the_header(self, tmp_path: Path) -> None:
        path = make_csv(tmp_path / "a.csv", [["x", "y", 1]], bom=True)
        with CsvSource(path) as src:
            assert src.header[0] == "name"

    def test_detects_semicolon_delimiter(self, tmp_path: Path) -> None:
        path = make_csv(tmp_path / "a.csv", [["x", "y", 1], ["z", "w", 2]], delimiter=";")
        with CsvSource(path) as src:
            assert src.delimiter == ";"
            assert next(iter(src.rows())).values == ["x", "y", "1"]

    def test_single_column_file_falls_back_to_comma(self, tmp_path: Path) -> None:
        path = write_bytes(tmp_path / "a.csv", b"name\nbob\nann\n")
        with CsvSource(path) as src:
            assert src.header == ["name"]
            assert [r.values for r in src.rows()] == [["bob"], ["ann"]]

    def test_blank_lines_are_skipped_even_before_the_header(self, tmp_path: Path) -> None:
        path = write_bytes(tmp_path / "a.csv", b"\n\na,b\n1,2\n\n3,4\n\n")
        with CsvSource(path) as src:
            assert src.header == ["a", "b"]
            assert [r.values for r in src.rows()] == [["1", "2"], ["3", "4"]]

    def test_quoted_field_spanning_lines_is_one_row(self, tmp_path: Path) -> None:
        path = write_bytes(tmp_path / "a.csv", b'a,b\n"line1\nline2",x\n3,4\n')
        with CsvSource(path) as src:
            rows = list(src.rows())
        assert rows[0].values == ["line1\nline2", "x"]
        assert rows[0].line == 3  # ends on physical line 3
        assert rows[1].line == 4

    def test_empty_file_is_an_error(self, tmp_path: Path) -> None:
        with (
            pytest.raises(PermanentStepError, match="empty"),
            CsvSource(write_bytes(tmp_path / "a.csv", b"")),
        ):
            pass

    def test_unclosed_quote_is_an_error_with_a_line_number(self, tmp_path: Path) -> None:
        path = write_bytes(tmp_path / "a.csv", b'a,b\n1,"never closed\n3,4\n')
        with pytest.raises(PermanentStepError, match=r"line \d+"), CsvSource(path) as src:
            list(src.rows())

    def test_field_larger_than_the_limit_is_an_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = write_bytes(tmp_path / "a.csv", b"a,b\n" + b"x" * 500 + b",y\n")
        try:
            csv.field_size_limit(100)
            with pytest.raises(PermanentStepError, match="field larger"), CsvSource(path) as src:
                list(src.rows())
        finally:
            csv.field_size_limit(csv_io.MAX_FIELD_BYTES)

    def test_invalid_utf8_is_an_error(self, tmp_path: Path) -> None:
        path = write_bytes(tmp_path / "a.csv", b"a,b\n1,2\n\xff\xfe,3\n")
        with pytest.raises(PermanentStepError, match="UTF-8"), CsvSource(path) as src:
            list(src.rows())

    def test_file_is_closed_after_the_block(self, tmp_path: Path) -> None:
        path = make_csv(tmp_path / "a.csv", [["x", "y", 1]])
        with CsvSource(path) as src:
            pass
        assert src._raw is not None and src._raw.closed

    def test_bytes_read_grows_while_reading(self, tmp_path: Path) -> None:
        path = make_csv(tmp_path / "a.csv", [[f"n{i}", "e", i] for i in range(5000)])
        with CsvSource(path) as src:
            seen = []
            for i, _row in enumerate(src.rows()):
                if i % 1000 == 0:
                    seen.append(src.bytes_read())
        assert seen == sorted(seen) and seen[-1] > seen[0]
        assert seen[-1] <= path.stat().st_size


class TestCsvWriter:
    def test_round_trip_with_special_characters(self, tmp_path: Path) -> None:
        values = [["a,b", 'say "hi"', "line1\nline2"], ["דני", "", " padded "]]
        final = tmp_path / "out.csv"
        with AtomicWriter(final) as out:
            text = utf8_text_writer(out)
            writer = csv_writer(text)
            writer.writerow(["c1", "c2", "c3"])
            writer.writerows(values)
            text.flush()

        with CsvSource(final) as src:
            assert [r.values for r in src.rows()] == values

    def test_uses_unix_line_endings(self) -> None:
        buffer = io.StringIO(newline="")
        csv_writer(buffer).writerow(["a", "b"])
        assert buffer.getvalue() == "a,b\n"


class TestJsonSource:
    def test_streams_items_with_indexes(self, tmp_path: Path) -> None:
        path = make_json(tmp_path / "a.json", [{"a": 1}, {"a": 2.5, "b": "ü"}])
        with JsonSource(path) as src:
            items = list(src.items())
        assert [(i.index, i.value) for i in items] == [(1, {"a": 1}), (2, {"a": 2.5, "b": "ü"})]

    def test_bom_is_skipped(self, tmp_path: Path) -> None:
        path = write_bytes(tmp_path / "a.json", b'\xef\xbb\xbf[{"a": 1}]')
        with JsonSource(path) as src:
            assert [i.value for i in src.items()] == [{"a": 1}]

    def test_leading_whitespace_is_fine(self, tmp_path: Path) -> None:
        path = write_bytes(tmp_path / "a.json", b'  \n\t[{"a": 1}]')
        with JsonSource(path) as src:
            assert len(list(src.items())) == 1

    def test_empty_array(self, tmp_path: Path) -> None:
        with JsonSource(write_bytes(tmp_path / "a.json", b"[]")) as src:
            assert list(src.items()) == []

    @pytest.mark.parametrize("content", [b"", b"   \n"])
    def test_empty_file_is_an_error(self, tmp_path: Path, content: bytes) -> None:
        with (
            pytest.raises(PermanentStepError, match="empty"),
            JsonSource(write_bytes(tmp_path / "a.json", content)),
        ):
            pass

    def test_top_level_object_is_an_error_not_silently_empty(self, tmp_path: Path) -> None:
        path = write_bytes(tmp_path / "a.json", b'{"a": [1, 2]}')
        with pytest.raises(PermanentStepError, match="must be an array"), JsonSource(path):
            pass

    @pytest.mark.parametrize(
        "content",
        [b'[{"a": 1}, {"a"', b'[{"a": 1}] trailing', b"[{a: 1}]", b'[{"a": NaN}]'],
    )
    def test_malformed_json_is_an_error(self, tmp_path: Path, content: bytes) -> None:
        with (
            pytest.raises(PermanentStepError, match="invalid JSON"),
            JsonSource(write_bytes(tmp_path / "a.json", content)) as src,
        ):
            list(src.items())

    def test_error_reports_how_many_items_were_fine(self, tmp_path: Path) -> None:
        path = write_bytes(tmp_path / "a.json", b'[{"a": 1}, {"a": 2}, {"a": ')
        with pytest.raises(PermanentStepError, match="after item 2"), JsonSource(path) as src:
            list(src.items())

    def test_invalid_utf8_is_an_error(self, tmp_path: Path) -> None:
        path = write_bytes(tmp_path / "a.json", b'[{"a": "\xff\xfe"}]')
        with pytest.raises(PermanentStepError, match="invalid JSON"), JsonSource(path) as src:
            list(src.items())


class TestJsonArrayWriter:
    def write_all(self, items: list) -> str:
        buffer = io.StringIO()
        with JsonArrayWriter(buffer) as out:
            for item in items:
                out.write(item)
        return buffer.getvalue()

    def test_empty_array(self) -> None:
        assert self.write_all([]) == "[]\n"

    def test_one_object_per_line(self) -> None:
        assert self.write_all([{"a": 1}, {"a": 2}]) == '[\n{"a":1},\n{"a":2}\n]\n'

    def test_unicode_is_not_escaped(self) -> None:
        assert "דני" in self.write_all([{"name": "דני"}])

    def test_nan_is_rejected_because_it_is_not_valid_json(self) -> None:
        with pytest.raises(PermanentStepError, match="item 1"):
            self.write_all([{"a": float("nan")}])

    def test_output_is_readable_by_json_source(self, tmp_path: Path) -> None:
        items = [{"a": 1, "b": "x"}, {"a": None, "b": [1, 2]}, {"nested": {"k": "v"}}]
        final = tmp_path / "out.json"
        with AtomicWriter(final) as out:
            text = utf8_text_writer(out)
            with JsonArrayWriter(text) as writer:
                for item in items:
                    writer.write(item)
            text.flush()

        with JsonSource(final) as src:
            assert [i.value for i in src.items()] == items
