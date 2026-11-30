import gzip
import hashlib
import io
import zipfile
from pathlib import Path

import pytest

from factories import make_csv, sample_rows, write_bytes
from pipeline.domain.enums import FileType
from pipeline.domain.errors import PermanentStepError, StepInterruptedError
from pipeline.domain.pipeline_spec import CompressParams, DecompressParams
from pipeline.steps.compression import (
    RATIO_CHECK_MIN_BYTES,
    CompressRunner,
    DecompressRunner,
    _check_declared_sizes,
    _single_regular_member,
    _zip_guard,
    check_member_name,
)
from pipeline.steps.registry import get_runner

CSV, JSON, GZIP, ZIP = FileType.CSV, FileType.JSON, FileType.GZIP, FileType.ZIP
CSV_TEXT = b"name,age\nbob,30\nann,25\n"


def zip_bytes(members: dict[str, bytes], stored: bool = False) -> bytes:
    buffer = io.BytesIO()
    method = zipfile.ZIP_STORED if stored else zipfile.ZIP_DEFLATED
    with zipfile.ZipFile(buffer, "w", compression=method) as z:
        for name, data in members.items():
            z.writestr(name, data)
    return buffer.getvalue()


def write_zip(path: Path, members: dict[str, bytes], stored: bool = False) -> Path:
    return write_bytes(path, zip_bytes(members, stored))


def leftover_files(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir())


def compress(make_ctx, path: Path):
    ctx = make_ctx(CompressParams(algorithm="gzip"), path, CSV)
    return CompressRunner().run(ctx)


def decompress(make_ctx, path: Path, input_type: FileType, runner=None, fmt=None):
    ctx = make_ctx(DecompressParams(format=fmt), path, input_type)
    return (runner or DecompressRunner()).run(ctx)


class TestCompress:
    def test_output_is_valid_gzip_of_the_input(self, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", sample_rows(100))
        result = compress(make_ctx, path)

        assert gzip.decompress(result.output.path.read_bytes()) == path.read_bytes()
        assert result.output_type is GZIP
        assert result.meta == {"input_bytes": path.stat().st_size}

    def test_same_input_gives_the_same_bytes(self, make_ctx, tmp_path) -> None:
        path = make_csv(tmp_path / "in.csv", sample_rows(50))
        first = compress(make_ctx, path).output.sha256
        ctx = make_ctx(CompressParams(algorithm="gzip"), path, CSV)
        ctx.output_path = tmp_path / "other.bin"
        assert CompressRunner().run(ctx).output.sha256 == first  # mtime is fixed at 0

    def test_empty_input(self, make_ctx, tmp_path) -> None:
        result = compress(make_ctx, write_bytes(tmp_path / "in.csv", b""))
        assert gzip.decompress(result.output.path.read_bytes()) == b""

    def test_output_size_and_hash_match_the_file(self, make_ctx, tmp_path) -> None:
        result = compress(make_ctx, make_csv(tmp_path / "in.csv", sample_rows(20)))
        data = result.output.path.read_bytes()
        assert result.output.size == len(data)
        assert result.output.sha256 == hashlib.sha256(data).hexdigest()

    def test_already_compressed_input_is_compressed_again(self, make_ctx, tmp_path) -> None:
        once = gzip.compress(CSV_TEXT)
        path = write_bytes(tmp_path / "in.gz", once)
        result = compress(make_ctx, path)
        assert gzip.decompress(gzip.decompress(result.output.path.read_bytes())) == CSV_TEXT

    def test_progress_ends_at_input_size(self, make_ctx, tmp_path, progress) -> None:
        path = make_csv(tmp_path / "in.csv", sample_rows(30_000))
        compress(make_ctx, path)
        assert progress.reports[-1] == path.stat().st_size
        assert progress.reports == sorted(progress.reports)

    def test_stop_request_leaves_nothing(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.bin", b"x" * (40 * 1024 * 1024))
        ctx = make_ctx(CompressParams(algorithm="gzip"), path, CSV)
        ctx.should_stop = lambda: True
        with pytest.raises(StepInterruptedError):
            CompressRunner().run(ctx)
        assert leftover_files(tmp_path) == ["in.bin"]


class TestGzipDecompress:
    def test_round_trip_csv(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.gz", gzip.compress(CSV_TEXT))
        result = decompress(make_ctx, path, GZIP)
        assert result.output.path.read_bytes() == CSV_TEXT
        assert result.output_type is CSV
        assert result.meta["format"] == "gzip"

    def test_gzip_of_json_is_detected_as_json(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.gz", gzip.compress(b'[{"a": 1}]'))
        assert decompress(make_ctx, path, GZIP).output_type is JSON

    def test_gzip_of_gzip_is_detected_as_gzip(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.gz", gzip.compress(gzip.compress(CSV_TEXT)))
        assert decompress(make_ctx, path, GZIP).output_type is GZIP

    def test_large_round_trip(self, make_ctx, tmp_path) -> None:
        original = make_csv(tmp_path / "orig.csv", sample_rows(60_000))
        path = write_bytes(tmp_path / "in.gz", gzip.compress(original.read_bytes()))
        result = decompress(make_ctx, path, GZIP)
        assert result.output.path.read_bytes() == original.read_bytes()

    def test_unsupported_content_is_refused(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.gz", gzip.compress(b"\x00\x01binary\xff" * 50))
        with pytest.raises(PermanentStepError, match="not a supported type"):
            decompress(make_ctx, path, GZIP)
        assert leftover_files(tmp_path) == ["in.gz"]

    def test_truncated_gzip_is_permanent(self, make_ctx, tmp_path) -> None:
        full = gzip.compress(sample_rows_as_bytes(5000))
        path = write_bytes(tmp_path / "in.gz", full[: len(full) // 2])
        with pytest.raises(PermanentStepError, match="corrupt or truncated"):
            decompress(make_ctx, path, GZIP)
        assert leftover_files(tmp_path) == ["in.gz"]

    def test_bad_checksum_is_permanent(self, make_ctx, tmp_path) -> None:
        data = bytearray(gzip.compress(CSV_TEXT))
        data[-8] ^= 0xFF  # CRC32 in the trailer
        path = write_bytes(tmp_path / "in.gz", bytes(data))
        with pytest.raises(PermanentStepError, match="corrupt or truncated"):
            decompress(make_ctx, path, GZIP)

    def test_damaged_deflate_stream_is_permanent(self, make_ctx, tmp_path) -> None:
        data = bytearray(gzip.compress(sample_rows_as_bytes(2000)))
        for i in range(12, 40):
            data[i] = 0xAA
        path = write_bytes(tmp_path / "in.gz", bytes(data))
        with pytest.raises(PermanentStepError):
            decompress(make_ctx, path, GZIP)

    def test_not_really_gzip_is_permanent(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.gz", b"\x1f\x8b" + b"not a real stream" * 10)
        with pytest.raises(PermanentStepError):
            decompress(make_ctx, path, GZIP)

    def test_size_limit_stops_a_gzip_bomb(self, make_ctx, tmp_path) -> None:
        bomb = gzip.compress(b"\x00" * (20 * 1024 * 1024))  # ~20 KB on disk
        path = write_bytes(tmp_path / "bomb.gz", bomb)
        runner = DecompressRunner(max_bytes=1024 * 1024)
        with pytest.raises(PermanentStepError, match="decompressed size exceeds"):
            decompress(make_ctx, path, GZIP, runner=runner)
        assert leftover_files(tmp_path) == ["bomb.gz"]

    def test_format_mismatch_is_refused(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.gz", gzip.compress(CSV_TEXT))
        with pytest.raises(PermanentStepError, match="format is zip but the file is gzip"):
            decompress(make_ctx, path, GZIP, fmt="zip")

    def test_other_input_types_are_refused(self, make_ctx, tmp_path) -> None:
        with pytest.raises(PermanentStepError, match="cannot decompress a csv file"):
            decompress(make_ctx, make_csv(tmp_path / "in.csv", sample_rows(2)), CSV)


def sample_rows_as_bytes(count: int) -> bytes:
    return "".join(f"u{i},{i}\n" for i in range(count)).encode()


class TestZipDecompress:
    def test_single_csv_member(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"data.csv": CSV_TEXT})
        result = decompress(make_ctx, path, ZIP)
        assert result.output.path.read_bytes() == CSV_TEXT
        assert result.output_type is CSV
        assert result.meta["format"] == "zip"

    def test_single_json_member(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"x.json": b'[{"a": 1}]'})
        assert decompress(make_ctx, path, ZIP).output_type is JSON

    def test_member_in_a_folder_is_fine(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"reports/2026/data.csv": CSV_TEXT})
        assert decompress(make_ctx, path, ZIP).output.path.read_bytes() == CSV_TEXT

    def test_output_name_comes_from_us_not_the_archive(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"sneaky.csv": CSV_TEXT})
        result = decompress(make_ctx, path, ZIP)
        assert result.output.path.parent == tmp_path

    def test_two_files_are_refused(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"a.csv": CSV_TEXT, "b.csv": CSV_TEXT})
        with pytest.raises(PermanentStepError, match="exactly one file, found 2"):
            decompress(make_ctx, path, ZIP)

    def test_empty_archive_is_refused(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {})
        with pytest.raises(PermanentStepError, match="found 0"):
            decompress(make_ctx, path, ZIP)

    def test_directory_only_archive_is_refused(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"folder/": b""})
        with pytest.raises(PermanentStepError, match="directory, not a file"):
            decompress(make_ctx, path, ZIP)

    @pytest.mark.parametrize(
        "name",
        ["../evil.csv", "/etc/passwd.csv", "a/../../evil.csv", "C:\\x.csv", "dir\\..\\x.csv"],
    )
    def test_path_traversal_is_refused(self, make_ctx, tmp_path, name) -> None:
        path = write_zip(tmp_path / "in.zip", {name: CSV_TEXT})
        with pytest.raises(PermanentStepError, match="unsafe path in archive"):
            decompress(make_ctx, path, ZIP)
        assert leftover_files(tmp_path) == ["in.zip"]

    def test_not_a_zip_is_permanent(self, make_ctx, tmp_path) -> None:
        path = write_bytes(tmp_path / "in.zip", b"PK\x03\x04" + b"garbage" * 20)
        with pytest.raises(PermanentStepError, match="not a valid zip archive"):
            decompress(make_ctx, path, ZIP)

    def test_corrupted_member_is_caught_by_crc(self, make_ctx, tmp_path) -> None:
        data = bytearray(zip_bytes({"d.csv": b"a,b\n1,2\n3,4\n"}, stored=True))
        index = data.index(b"3,4")
        data[index] = ord("9")  # change content, keep headers: CRC no longer matches
        path = write_bytes(tmp_path / "in.zip", bytes(data))
        with pytest.raises(PermanentStepError, match="corrupt or truncated"):
            decompress(make_ctx, path, ZIP)
        assert leftover_files(tmp_path) == ["in.zip"]

    def test_member_with_unsupported_content(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"x.bin": b"\x00\x01\x02" * 100})
        with pytest.raises(PermanentStepError, match="not a supported type"):
            decompress(make_ctx, path, ZIP)

    def test_nested_gzip_inside_zip(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"d.csv.gz": gzip.compress(CSV_TEXT)})
        assert decompress(make_ctx, path, ZIP).output_type is GZIP

    def test_zip_bomb_is_refused_before_extraction(self, make_ctx, tmp_path) -> None:
        bomb = zip_bytes({"zeros.csv": b"\x00" * (8 * 1024 * 1024)})
        path = write_bytes(tmp_path / "bomb.zip", bomb)
        assert path.stat().st_size < 100_000
        with pytest.raises(PermanentStepError, match="compression ratio"):
            decompress(make_ctx, path, ZIP)
        assert leftover_files(tmp_path) == ["bomb.zip"]

    def test_declared_size_over_the_limit_is_refused(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"d.csv": CSV_TEXT})
        runner = DecompressRunner(max_bytes=10)
        with pytest.raises(PermanentStepError, match="declared size"):
            decompress(make_ctx, path, ZIP, runner=runner)

    def test_format_mismatch_is_refused(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"d.csv": CSV_TEXT})
        with pytest.raises(PermanentStepError, match="format is gzip but the file is zip"):
            decompress(make_ctx, path, ZIP, fmt="gzip")

    def test_output_size_and_hash_match(self, make_ctx, tmp_path) -> None:
        path = write_zip(tmp_path / "in.zip", {"d.csv": sample_rows_as_bytes(3000)})
        result = decompress(make_ctx, path, ZIP)
        data = result.output.path.read_bytes()
        assert result.output.size == len(data)
        assert result.output.sha256 == hashlib.sha256(data).hexdigest()


class TestArchiveHelpers:
    @pytest.mark.parametrize(
        "name",
        ["ok.csv", "dir/ok.csv", "a.b.c.csv", "ünïcode.csv", ".hidden"],
    )
    def test_safe_names_are_accepted(self, name: str) -> None:
        check_member_name(name)

    @pytest.mark.parametrize(
        "name",
        ["", "../x", "a/../b", "/abs", "C:/x", "c:x", "a\\b", "nul\x00x", ".."],
    )
    def test_unsafe_names_are_refused(self, name: str) -> None:
        with pytest.raises(PermanentStepError):
            check_member_name(name)

    def test_encrypted_flag_is_refused(self) -> None:
        info = zipfile.ZipInfo("secret.csv")
        info.flag_bits = 0x1
        with pytest.raises(PermanentStepError, match="encrypted"):
            _single_regular_member([info])

    def test_declared_size_and_ratio_checks(self) -> None:
        big = zipfile.ZipInfo("big.csv")
        big.file_size = RATIO_CHECK_MIN_BYTES * 4
        big.compress_size = 1000
        with pytest.raises(PermanentStepError, match="compression ratio"):
            _check_declared_sizes(big, max_bytes=10**12, max_ratio=100)

        ok = zipfile.ZipInfo("ok.csv")
        ok.file_size = RATIO_CHECK_MIN_BYTES * 4
        ok.compress_size = RATIO_CHECK_MIN_BYTES * 2
        _check_declared_sizes(ok, max_bytes=10**12, max_ratio=100)

    def test_small_files_skip_the_ratio_check(self) -> None:
        small = zipfile.ZipInfo("tiny.csv")
        small.file_size = 100_000
        small.compress_size = 10
        _check_declared_sizes(small, max_bytes=10**12, max_ratio=100)

    def test_runtime_guard_stops_extraction_that_exceeds_the_ratio(self) -> None:
        info = zipfile.ZipInfo("x.csv")
        info.compress_size = 1000
        guard = _zip_guard(info, max_bytes=10**12, max_ratio=100)
        guard(RATIO_CHECK_MIN_BYTES)  # at the floor: still allowed
        with pytest.raises(PermanentStepError, match="compression ratio"):
            guard(RATIO_CHECK_MIN_BYTES + 1)

    def test_runtime_guard_stops_extraction_over_the_byte_limit(self) -> None:
        info = zipfile.ZipInfo("x.csv")
        info.compress_size = 10**9
        guard = _zip_guard(info, max_bytes=100, max_ratio=100)
        guard(100)
        with pytest.raises(PermanentStepError, match="exceeds the limit of 100"):
            guard(101)


def test_registered() -> None:
    assert isinstance(get_runner("compress"), CompressRunner)
    assert isinstance(get_runner("decompress"), DecompressRunner)
