import gzip
import io
import os
import zipfile

import pytest

from pipeline.domain.enums import FileType
from pipeline.storage.sniff import (
    SNIFF_BYTES,
    detect_csv_delimiter,
    extension_matches,
    sniff_file_type,
)

CSV_TEXT = "name,email,age\nbob,bob@x.com,30\nann,ann@x.com,25\n"


def _is_valid_utf8(data: bytes) -> bool:
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def make_zip() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr("a.csv", CSV_TEXT)
    return buffer.getvalue()


class TestCsv:
    def test_plain_csv(self) -> None:
        assert sniff_file_type(CSV_TEXT.encode()) is FileType.CSV

    def test_utf8_bom_is_allowed(self) -> None:
        assert sniff_file_type(b"\xef\xbb\xbf" + CSV_TEXT.encode()) is FileType.CSV

    @pytest.mark.parametrize("delimiter", [";", "\t", "|"])
    def test_other_delimiters(self, delimiter: str) -> None:
        text = CSV_TEXT.replace(",", delimiter)
        assert detect_csv_delimiter(text.encode()) == delimiter

    def test_windows_line_endings(self) -> None:
        assert sniff_file_type(CSV_TEXT.replace("\n", "\r\n").encode()) is FileType.CSV

    def test_unicode_content(self) -> None:
        text = "שם,עיר\nדני,תל אביב\nרות,חיפה\n"
        assert sniff_file_type(text.encode()) is FileType.CSV

    def test_multibyte_character_cut_at_the_sample_boundary(self) -> None:
        row = "דני,תל אביב\n"
        data = ("שם,עיר\n" + row * 2000).encode()
        cut = next(n for n in range(SNIFF_BYTES, SNIFF_BYTES + 4) if not _is_valid_utf8(data[:n]))
        assert sniff_file_type(data[:cut]) is FileType.CSV  # the cut is inside a character

    def test_ragged_rows_are_still_csv_so_validate_can_report_the_line(self) -> None:
        assert sniff_file_type(b"name,email\nbob,b@x.com\nann\n") is FileType.CSV

    def test_single_column_text_is_not_csv(self) -> None:
        assert sniff_file_type(b"name\nbob\nann\n") is None

    def test_prose_is_not_csv(self) -> None:
        assert sniff_file_type(b"Hello there\nthis is a plain text file\nnothing more\n") is None

    def test_invalid_utf8_is_not_csv(self) -> None:
        assert sniff_file_type(b"a,b\n\xff\xfe,\x80\n") is None

    def test_binary_with_control_characters_is_not_csv(self) -> None:
        assert sniff_file_type(b"a,b\x00\x01\x02,c\n1,2,3\n") is None


class TestJson:
    def test_array_of_objects(self) -> None:
        assert sniff_file_type(b'[{"a": 1}, {"a": 2}]') is FileType.JSON

    def test_leading_whitespace_and_bom(self) -> None:
        assert sniff_file_type(b'\xef\xbb\xbf \n\t[ {"a": 1}]') is FileType.JSON

    def test_empty_array(self) -> None:
        assert sniff_file_type(b"[]") is FileType.JSON

    def test_top_level_object_is_not_supported(self) -> None:
        assert sniff_file_type(b'{"a": 1}') is None

    def test_array_of_scalars_is_not_supported(self) -> None:
        assert sniff_file_type(b"[1, 2, 3]") is None

    def test_object_with_several_keys_is_not_mistaken_for_csv(self) -> None:
        assert sniff_file_type(b'{"a": 1, "b": 2, "c": 3}') is None

    def test_anything_opening_with_a_bracket_is_never_csv(self) -> None:
        """Documented limitation: a CSV whose very first character is `[` is rejected."""
        assert sniff_file_type(b"[id],name\n1,bob\n2,ann\n") is None

    def test_sample_that_ends_right_after_the_bracket(self) -> None:
        assert sniff_file_type(b"[" + b" " * 100) is FileType.JSON


class TestArchives:
    def test_gzip(self) -> None:
        assert sniff_file_type(gzip.compress(CSV_TEXT.encode())) is FileType.GZIP

    def test_zip(self) -> None:
        assert sniff_file_type(make_zip()) is FileType.ZIP

    def test_archive_wins_over_content_inside(self) -> None:
        """A gzip of CSV is gzip, not csv: only the outer bytes matter."""
        assert sniff_file_type(gzip.compress(b"a,b\n1,2\n")[:SNIFF_BYTES]) is FileType.GZIP


class TestRejected:
    def test_empty(self) -> None:
        assert sniff_file_type(b"") is None

    def test_random_bytes(self) -> None:
        assert sniff_file_type(os.urandom(4096)) is None

    @pytest.mark.parametrize("magic", [b"%PDF-1.7\n", b"\x89PNG\r\n\x1a\n", b"MZ\x90\x00"])
    def test_other_formats(self, magic: bytes) -> None:
        assert sniff_file_type(magic + b"\x00" * 100) is None


class TestExtensionCheck:
    def test_matching_extension(self) -> None:
        assert extension_matches("data.csv", FileType.CSV)
        assert extension_matches("DATA.JSON", FileType.JSON)
        assert extension_matches("x.gz", FileType.GZIP)

    def test_lying_extension_is_detected(self) -> None:
        assert not extension_matches("data.csv", FileType.JSON)
        assert not extension_matches("photo.zip", FileType.CSV)

    def test_unknown_or_missing_extension_never_warns(self) -> None:
        assert extension_matches("data", FileType.CSV)
        assert extension_matches("data.dat", FileType.JSON)
