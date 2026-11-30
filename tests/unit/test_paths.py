from uuid import UUID

import pytest

from pipeline.storage.paths import (
    DEFAULT_FILENAME,
    MAX_FILENAME_BYTES,
    input_path,
    sanitize_filename,
    step_output_path,
)

JOB = UUID("12345678-1234-5678-1234-567812345678")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("data.csv", "data.csv"),
        ("../../etc/passwd", "passwd"),
        ("/abs/path/report.csv", "report.csv"),
        ("C:\\Users\\bob\\report.csv", "report.csv"),
        ("..\\..\\boot.ini", "boot.ini"),
        ("my report (final).csv", "my_report_final.csv"),
        ("a\x00b.csv", "ab.csv"),
        (".bashrc", "bashrc"),
        ("...hidden.csv", "hidden.csv"),
        ("דוח שנתי.csv", "דוח_שנתי.csv"),  # unicode letters are kept
        ("name;rm -rf.csv", "name_rm_-rf.csv"),
    ],
)
def test_sanitize(raw: str, expected: str) -> None:
    assert sanitize_filename(raw) == expected


@pytest.mark.parametrize("raw", [None, "", "..", ".", "/", "...", "___", "\x00", "../"])
def test_degenerate_names_fall_back_to_default(raw: str | None) -> None:
    assert sanitize_filename(raw) == DEFAULT_FILENAME


def test_result_is_always_a_single_safe_component() -> None:
    nasty = ["a/b", "a\\b", "..", "a/../b", "\n", "a b\tc", "%2e%2e/x", "con:ads"]
    for name in nasty:
        result = sanitize_filename(name)
        assert "/" not in result and "\\" not in result
        assert result not in ("", ".", "..")
        assert not result.startswith(".")


def test_long_names_are_truncated_but_keep_the_extension() -> None:
    result = sanitize_filename("x" * 1000 + ".csv")
    assert result.endswith(".csv")
    assert len(result.encode()) <= MAX_FILENAME_BYTES


def test_long_multibyte_names_are_not_cut_mid_character() -> None:
    result = sanitize_filename("ש" * 500 + ".csv")  # 2 bytes per character
    assert len(result.encode()) <= MAX_FILENAME_BYTES
    result.encode().decode("utf-8")  # raises if a character was split


def test_long_name_with_giant_extension_is_still_bounded() -> None:
    result = sanitize_filename("a." + "b" * 1000)
    assert len(result.encode()) <= MAX_FILENAME_BYTES


def test_input_path_layout() -> None:
    assert input_path(JOB, "../evil.csv") == f"jobs/{JOB}/input/evil.csv"


def test_step_output_path_includes_the_lease_token() -> None:
    assert step_output_path(JOB, 3, 1, "transform", "csv") == f"jobs/{JOB}/l3/step1_transform.csv"
    assert step_output_path(JOB, 4, 1, "transform", "csv") != step_output_path(
        JOB, 3, 1, "transform", "csv"
    )
