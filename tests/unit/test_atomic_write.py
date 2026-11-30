import csv
import gzip
import hashlib
import io
import os
from pathlib import Path

import pytest

from pipeline.storage import atomic
from pipeline.storage.atomic import AtomicWriter


def files_in(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir())


def test_success_creates_final_file_with_correct_size_and_hash(tmp_path: Path) -> None:
    final = tmp_path / "out.bin"
    with AtomicWriter(final) as out:
        out.write(b"hello ")
        out.write(b"world")

    assert final.read_bytes() == b"hello world"
    assert out.result is not None
    assert out.result.size == 11
    assert out.result.sha256 == hashlib.sha256(b"hello world").hexdigest()
    assert files_in(tmp_path) == ["out.bin"]  # no temp file left


def test_final_file_does_not_exist_while_writing(tmp_path: Path) -> None:
    final = tmp_path / "out.bin"
    with AtomicWriter(final) as out:
        out.write(b"partial")
        out.flush()
        assert not final.exists()
        assert any(name.endswith(".tmp") for name in files_in(tmp_path))


def test_exception_leaves_no_final_file_and_no_temp_file(tmp_path: Path) -> None:
    final = tmp_path / "out.bin"
    with pytest.raises(RuntimeError), AtomicWriter(final) as out:
        out.write(b"half a file")
        raise RuntimeError("step crashed")

    assert files_in(tmp_path) == []


def test_exception_keeps_a_previously_existing_file_intact(tmp_path: Path) -> None:
    final = tmp_path / "out.bin"
    final.write_bytes(b"old complete content")
    with pytest.raises(RuntimeError), AtomicWriter(final) as out:
        out.write(b"new partial")
        raise RuntimeError("boom")

    assert final.read_bytes() == b"old complete content"
    assert files_in(tmp_path) == ["out.bin"]


def test_success_replaces_an_existing_file(tmp_path: Path) -> None:
    final = tmp_path / "out.bin"
    final.write_bytes(b"old")
    with AtomicWriter(final) as out:
        out.write(b"new")
    assert final.read_bytes() == b"new"


def test_failure_during_rename_cleans_up_the_temp_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def failing_replace(*_args: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(atomic.os, "replace", failing_replace)
    with pytest.raises(OSError, match="No space"), AtomicWriter(tmp_path / "out.bin") as out:
        out.write(b"data")

    assert files_in(tmp_path) == []


def test_parent_directories_are_created(tmp_path: Path) -> None:
    final = tmp_path / "jobs" / "abc" / "l1" / "out.bin"
    with AtomicWriter(final) as out:
        out.write(b"x")
    assert final.exists()


def test_empty_file_is_valid(tmp_path: Path) -> None:
    with AtomicWriter(tmp_path / "empty") as out:
        pass
    assert out.result is not None
    assert out.result.size == 0
    assert out.result.sha256 == hashlib.sha256(b"").hexdigest()


def test_works_under_a_text_wrapper_with_csv_writer(tmp_path: Path) -> None:
    final = tmp_path / "out.csv"
    with AtomicWriter(final) as out:
        text = io.TextIOWrapper(out, encoding="utf-8", newline="")
        writer = csv.writer(text)
        writer.writerow(["name", "city"])
        writer.writerow(["דני", "תל אביב"])
        text.flush()  # the wrapper must be flushed inside the with block

    assert out.result is not None
    assert out.result.sha256 == hashlib.sha256(final.read_bytes()).hexdigest()
    assert final.read_text(encoding="utf-8").splitlines() == ["name,city", "דני,תל אביב"]


def test_closing_a_text_wrapper_does_not_break_the_commit(tmp_path: Path) -> None:
    final = tmp_path / "out.txt"
    with AtomicWriter(final) as out:
        text = io.TextIOWrapper(out, encoding="utf-8")
        text.write("abc")
        text.close()  # closes the wrapper, flushes through to us, must not finalize early
    assert final.read_text() == "abc"


def test_works_under_gzip(tmp_path: Path) -> None:
    final = tmp_path / "out.gz"
    with AtomicWriter(final) as out:
        with gzip.GzipFile(fileobj=out, mode="wb") as gz:
            gz.write(b"compress me " * 1000)

    assert gzip.decompress(final.read_bytes()) == b"compress me " * 1000


def test_writing_after_commit_is_refused(tmp_path: Path) -> None:
    with AtomicWriter(tmp_path / "out") as out:
        out.write(b"x")
    with pytest.raises(ValueError):
        out.write(b"y")


def test_no_leftover_temp_files_after_many_failures(tmp_path: Path) -> None:
    for _ in range(20):
        with pytest.raises(RuntimeError), AtomicWriter(tmp_path / "out") as out:
            out.write(os.urandom(1000))
            raise RuntimeError
    assert files_in(tmp_path) == []
