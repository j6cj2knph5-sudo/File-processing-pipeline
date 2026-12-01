"""T14: retention, expiry, deletion, orphans. Deleting is the riskiest operation in the system,
so these tests check first what must NOT be deleted."""

import os
import time
from datetime import timedelta
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.orm import Session

from factories import make_csv
from pipeline.maintenance import cleaner
from pipeline_system import System

VALIDATE = {"step": "validate", "params": {"expected_type": "csv"}}
TRANSFORM = {"step": "transform", "params": {"select_columns": ["name"]}}
CONVERT = {"step": "convert", "params": {"output_format": "json"}}
PEOPLE = [["bob", "b@x.com", 30], ["ann", "a@x.com", 25]]


def csv_bytes(tmp_path: Path) -> bytes:
    return make_csv(tmp_path / "source.csv", PEOPLE).read_bytes()


def clean(system: System, *, retention: int = 24, grace: int = 2, now: float | None = None):
    return cleaner.run_once(
        system.sessions,
        system.storage,
        retention_hours=retention,
        orphan_grace_hours=grace,
        now_epoch=now,
    )


def job_files(db_session: Session, job_id: str) -> list:
    db_session.expire_all()
    return db_session.execute(
        text(
            "SELECT f.id, f.storage_path, f.expires_at, f.deleted_at, "
            "f.expires_at - j.completed_at AS retention FROM file_references f "
            "JOIN jobs j ON j.id = :id WHERE f.deleted_at IS NULL "
            "AND (f.id = j.input_file_id OR f.id IN (SELECT output_file_id FROM job_steps "
            "WHERE job_id = :id AND output_file_id IS NOT NULL)) ORDER BY f.storage_path"
        ),
        {"id": job_id},
    ).all()


def all_files_of(db_session: Session, job_id: str) -> list:
    db_session.expire_all()
    return db_session.execute(
        text(
            "SELECT f.storage_path, f.expires_at, f.deleted_at FROM file_references f "
            "WHERE f.id = (SELECT input_file_id FROM jobs WHERE id = :id) OR f.id IN "
            "(SELECT output_file_id FROM job_steps WHERE job_id = :id)"
        ),
        {"id": job_id},
    ).all()


def expire_now(db_session: Session, job_id: str) -> None:
    db_session.execute(
        text(
            "UPDATE file_references SET expires_at = now() - interval '1 hour' WHERE "
            "id = (SELECT input_file_id FROM jobs WHERE id = :id) OR id IN "
            "(SELECT output_file_id FROM job_steps WHERE job_id = :id)"
        ),
        {"id": job_id},
    )
    db_session.commit()


class TestRetention:
    def test_a_finished_job_gets_a_deadline_of_completed_at_plus_retention(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM, CONVERT])
        system.drain()

        report = clean(system, retention=24)

        assert report.stamped == 3  # input, intermediate, output
        for row in job_files(db_session, job_id):
            assert row.retention == timedelta(days=1)

    def test_an_active_job_has_no_deadline(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        clean(system)
        assert all(row.expires_at is None for row in all_files_of(db_session, job_id))

    def test_a_failed_and_a_cancelled_job_are_stamped_too(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        failing = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM])
        cancelled = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.client.post(f"/jobs/{cancelled}/cancel", headers={"X-API-Key": "key-a"})
        db_session.execute(
            text("UPDATE jobs SET status = 'FAILED', completed_at = now() WHERE id = :id"),
            {"id": failing},
        )
        db_session.commit()

        clean(system)

        assert all(row.expires_at is not None for row in all_files_of(db_session, failing))
        assert all(row.expires_at is not None for row in all_files_of(db_session, cancelled))

    def test_nothing_is_deleted_before_the_deadline(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.drain()
        report = clean(system, retention=24)
        assert report.deleted == 0
        assert all(row.deleted_at is None for row in all_files_of(db_session, job_id))


class TestDeletion:
    def test_expired_files_are_removed_and_marked_and_the_job_stays(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM, CONVERT])
        system.drain()
        clean(system)
        paths = [row.storage_path for row in all_files_of(db_session, job_id)]
        assert all((system.store / p).exists() for p in paths)

        expire_now(db_session, job_id)  # time passes past the deadline
        report = clean(system)

        assert report.deleted == 3
        assert not any((system.store / p).exists() for p in paths)
        assert all(row.deleted_at is not None for row in all_files_of(db_session, job_id))
        job = system.job(job_id)
        assert job["status"] == "COMPLETED"  # the job record is kept
        download = system.client.get(f"/jobs/{job_id}/result", headers={"X-API-Key": "key-a"})
        assert download.status_code == 410

    def test_a_second_run_changes_nothing(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.drain()
        clean(system)
        expire_now(db_session, job_id)
        clean(system)
        again = clean(system)
        assert (again.stamped, again.deleted) == (0, 0)

    def test_a_file_already_missing_from_disk_is_marked_deleted(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        """Crash repair: the file went first, the crash came before the database write."""
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.drain()
        clean(system)
        path = all_files_of(db_session, job_id)[0].storage_path
        (system.store / path).unlink()
        expire_now(db_session, job_id)

        report = clean(system)

        assert report.deleted == 1
        assert all_files_of(db_session, job_id)[0].deleted_at is not None


class TestWhatMustNotBeDeleted:
    def test_a_running_job_keeps_its_files_even_if_they_look_expired(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        with system.sessions() as s:
            from pipeline.db.repositories.jobs import claim_next

            claim_next(s, worker_id="w")
            s.commit()
        expire_now(db_session, job_id)  # looks expired, but the job is PROCESSING

        clean(system)

        row = all_files_of(db_session, job_id)[0]
        assert row.deleted_at is None
        assert (system.store / row.storage_path).exists()

    def test_a_resumed_job_is_not_deleted_after_its_deadline_was_cleared(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        """Regression for the plan's section 5.5 bug, end to end: stamp, resume, then the old
        deadline passes. The job runs again, so its files must stay."""
        from test_resume import fail_transform_until

        fail_transform_until(monkeypatch, [1] * 10)
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM])
        for _ in range(3):
            system.work()
            db_session.execute(
                text("UPDATE jobs SET available_at = now() - interval '1 second' WHERE id = :id"),
                {"id": job_id},
            )
            db_session.commit()
        clean(system)  # the FAILED job's files get a deadline
        assert (
            system.client.post(f"/jobs/{job_id}/resume", headers={"X-API-Key": "key-a"}).status_code
            == 202
        )
        expire_now(db_session, job_id)  # the old deadline is now in the past

        clean(system)

        assert all(row.deleted_at is None for row in all_files_of(db_session, job_id))
        assert all(
            (system.store / row.storage_path).exists() for row in all_files_of(db_session, job_id)
        )

    def test_a_job_held_by_another_transaction_is_skipped_then_cleaned(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.drain()
        clean(system)
        expire_now(db_session, job_id)

        holder = system.sessions()
        holder.execute(text("SELECT 1 FROM jobs WHERE id = :id FOR UPDATE"), {"id": job_id})
        try:
            report = clean(system)
            assert job_id in [str(j) for j in report.skipped_locked]
            assert all(row.deleted_at is None for row in all_files_of(db_session, job_id))
        finally:
            holder.rollback()
            holder.close()

        clean(system)
        assert all(row.deleted_at is not None for row in all_files_of(db_session, job_id))


class TestOrphans:
    def _write(self, path: Path, age_hours: float) -> Path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x")
        stamp = time.time() - age_hours * 3600
        os.utime(path, (stamp, stamp))
        return path

    def test_old_files_without_a_row_are_removed_and_young_ones_are_kept(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        old = self._write(system.store / "jobs/dead/l1/step0_x.bin.tmp", age_hours=5)
        young = self._write(system.store / "jobs/new/l1/step0_x.bin.tmp", age_hours=0.1)

        report = clean(system, grace=2)

        assert report.orphans_removed == 1
        assert not old.exists()
        assert young.exists()

    def test_an_old_file_that_a_row_refers_to_is_never_an_orphan(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.drain()
        path = system.store / all_files_of(db_session, job_id)[0].storage_path
        stamp = time.time() - 99 * 3600
        os.utime(path, (stamp, stamp))

        clean(system, grace=2)

        assert path.exists()  # old, but a live row points at it: not an orphan

    def test_empty_directories_left_behind_are_removed(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        empty = system.store / "jobs/gone/l3"
        empty.mkdir(parents=True)
        stamp = time.time() - 10 * 3600
        os.utime(empty, (stamp, stamp))
        os.utime(empty.parent, (stamp, stamp))

        clean(system, grace=2)
        assert not (system.store / "jobs/gone").exists()
