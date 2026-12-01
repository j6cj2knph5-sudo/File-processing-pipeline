import errno
import hashlib
import os
from pathlib import Path

import pytest

from pipeline.storage.local import (
    LocalStorage,
    check_integrity,
    is_disk_full,
    iter_chunks,
    read_head,
    sha256_file,
)


@pytest.fixture
def storage(tmp_path: Path) -> LocalStorage:
    return LocalStorage(tmp_path / "root")


def write(storage: LocalStorage, relative: str, data: bytes = b"x") -> Path:
    path = storage.resolve(relative)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


class TestResolve:
    def test_resolves_inside_the_root(self, storage: LocalStorage) -> None:
        assert storage.resolve("jobs/a/input/x.csv") == storage.root / "jobs/a/input/x.csv"

    @pytest.mark.parametrize(
        "bad", ["../outside", "jobs/../../outside", "/etc/passwd", "", "jobs/../..", "."]
    )
    def test_refuses_paths_outside_the_root(self, storage: LocalStorage, bad: str) -> None:
        with pytest.raises(ValueError):
            storage.resolve(bad)

    def test_refuses_symlink_escape(self, storage: LocalStorage, tmp_path: Path) -> None:
        outside = tmp_path / "outside"
        outside.mkdir()
        (storage.root / "link").symlink_to(outside)
        with pytest.raises(ValueError):
            storage.resolve("link/secret.txt")

    def test_relative_is_the_inverse_of_resolve(self, storage: LocalStorage) -> None:
        assert storage.relative(storage.resolve("jobs/a/b.csv")) == "jobs/a/b.csv"


class TestDelete:
    def test_deletes_an_existing_file(self, storage: LocalStorage) -> None:
        path = write(storage, "jobs/a/f")
        assert storage.delete("jobs/a/f") is True
        assert not path.exists()

    def test_missing_file_is_not_an_error(self, storage: LocalStorage) -> None:
        assert storage.delete("jobs/a/never-existed") is False

    def test_delete_twice_is_safe(self, storage: LocalStorage) -> None:
        write(storage, "f")
        assert storage.delete("f") is True
        assert storage.delete("f") is False


class TestWalk:
    def test_lists_all_files_with_size_and_mtime(self, storage: LocalStorage) -> None:
        write(storage, "jobs/a/input/x.csv", b"12345")
        write(storage, "jobs/b/l1/y.json", b"1")

        found = {f.relative_path: f for f in storage.walk_files()}

        assert set(found) == {"jobs/a/input/x.csv", "jobs/b/l1/y.json"}
        assert found["jobs/a/input/x.csv"].size == 5
        assert found["jobs/a/input/x.csv"].modified_at > 0

    def test_empty_storage(self, storage: LocalStorage) -> None:
        assert list(storage.walk_files()) == []


class TestRemoveEmptyDirs:
    def test_removes_empty_directories_but_not_the_root_or_full_ones(
        self, storage: LocalStorage
    ) -> None:
        write(storage, "jobs/full/f")
        (storage.root / "jobs/empty/l1").mkdir(parents=True)

        removed = storage.remove_empty_dirs()

        assert removed == 2  # empty/l1 and empty
        assert (storage.root / "jobs/full").exists()
        assert not (storage.root / "jobs/empty").exists()
        assert storage.root.exists()

    def test_young_directories_are_kept(self, storage: LocalStorage) -> None:
        (storage.root / "jobs/fresh").mkdir(parents=True)
        assert storage.remove_empty_dirs(min_age_seconds=3600) == 0
        assert (storage.root / "jobs/fresh").exists()

    def test_old_directories_are_removed(self, storage: LocalStorage) -> None:
        old = storage.root / "jobs/old"
        old.mkdir(parents=True)
        long_ago = old.stat().st_mtime - 10_000
        os.utime(old, (long_ago, long_ago))
        os.utime(old.parent, (long_ago, long_ago))

        assert storage.remove_empty_dirs(min_age_seconds=3600) == 2


class TestStreaming:
    def test_iter_chunks_yields_bounded_chunks(self, tmp_path: Path) -> None:
        path = tmp_path / "f"
        path.write_bytes(b"a" * 2500)
        chunks = list(iter_chunks(path, chunk_size=1000))
        assert [len(c) for c in chunks] == [1000, 1000, 500]

    def test_sha256_file(self, tmp_path: Path) -> None:
        path = tmp_path / "f"
        data = os.urandom(3_000_000)  # spans several 1 MiB chunks
        path.write_bytes(data)
        assert sha256_file(path) == hashlib.sha256(data).hexdigest()

    def test_read_head_reads_at_most_n_bytes(self, tmp_path: Path) -> None:
        path = tmp_path / "f"
        path.write_bytes(b"0123456789")
        assert read_head(path, 4) == b"0123"
        assert read_head(path, 100) == b"0123456789"


class TestIsDiskFull:
    @pytest.mark.parametrize("code", [errno.ENOSPC, errno.EDQUOT])
    def test_no_space_and_quota_errors_are_disk_full(self, code: int) -> None:
        assert is_disk_full(OSError(code, os.strerror(code)))

    @pytest.mark.parametrize(
        "exc",
        [
            OSError(errno.EACCES, "permission denied"),
            FileNotFoundError(errno.ENOENT, "missing"),
            OSError("no errno"),
            RuntimeError("not an OSError"),
        ],
    )
    def test_other_errors_are_not(self, exc: BaseException) -> None:
        assert not is_disk_full(exc)


class TestCheckIntegrity:
    DATA = b"name,email\nann,a@x.com\n"

    def recorded(self, storage: LocalStorage) -> tuple[Path, int, str]:
        path = write(storage, "jobs/a/input/x.csv", self.DATA)
        return path, len(self.DATA), hashlib.sha256(self.DATA).hexdigest()

    def test_unchanged_file_passes(self, storage: LocalStorage) -> None:
        assert check_integrity(*self.recorded(storage)) is None

    def test_missing_file(self, storage: LocalStorage) -> None:
        path, size, digest = self.recorded(storage)
        path.unlink()
        assert check_integrity(path, size, digest) == "input file is missing"

    def test_changed_size_is_found_without_hashing(
        self, storage: LocalStorage, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path, size, digest = self.recorded(storage)
        path.write_bytes(self.DATA + b"bob,b@x.com\n")
        monkeypatch.setattr(
            "pipeline.storage.local.sha256_file", lambda _p: pytest.fail("hashed the file")
        )
        assert check_integrity(path, size, digest) == (
            f"input file was modified (size {size + 12}, expected {size})"
        )

    def test_same_size_different_bytes(self, storage: LocalStorage) -> None:
        path, size, digest = self.recorded(storage)
        path.write_bytes(self.DATA.replace(b"ann", b"bob"))
        assert check_integrity(path, size, digest) == "input file was modified (sha256 mismatch)"
