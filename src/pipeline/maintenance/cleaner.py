"""Deletes expired files and orphans. The only component that deletes files.

Two rules protect files from being deleted by mistake:

1. Work is done per job, under that job's row lock (SKIP LOCKED). Only a job in a final state
   (COMPLETED, FAILED, CANCELLED) is touched. Resume takes the same lock, so a job cannot be
   reopened while its files are being removed. A job that is running, or waiting, keeps every
   file it needs, whatever their expiry says.
2. Files are deleted from disk first and marked deleted in the same transaction. A crash in
   between is repaired by the next run (a missing file is not an error).

The retention deadline is set here, once the job is final: `completed_at + RETENTION_HOURS`
(the plan said "on the terminal transition"; setting it from the cleaner gives the same result
and keeps every terminal path simpler).

Orphans are files on disk that no database row refers to (for example a temporary file left by
a crashed worker, or an upload whose transaction failed). They are removed once older than
ORPHAN_GRACE_HOURS, which must be longer than the longest job.
"""

import time
from dataclasses import dataclass, field
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from pipeline.config import Settings
from pipeline.db.session import make_engine, make_session_factory
from pipeline.logging import configure_logging, get_logger
from pipeline.storage.local import LocalStorage

log = get_logger(__name__)
FINAL_STATUSES = ("COMPLETED", "FAILED", "CANCELLED")


@dataclass
class CleanReport:
    stamped: int = 0  # files given a retention deadline
    deleted: int = 0  # files removed from disk and marked deleted
    orphans_removed: int = 0
    dirs_removed: int = 0
    skipped_locked: list[UUID] = field(default_factory=list)


def run_once(
    session_factory: sessionmaker[Session],
    storage: LocalStorage,
    *,
    retention_hours: int,
    orphan_grace_hours: int,
    now_epoch: float | None = None,
) -> CleanReport:
    report = CleanReport()
    with session_factory() as session:
        candidates = (
            session.execute(
                text(
                    "SELECT j.id FROM jobs j WHERE j.status = ANY(:statuses) AND EXISTS ("
                    "  SELECT 1 FROM file_references f WHERE f.deleted_at IS NULL AND ("
                    "    f.id = j.input_file_id OR f.id IN ("
                    "      SELECT s.output_file_id FROM job_steps s WHERE s.job_id = j.id)))"
                ),
                {"statuses": list(FINAL_STATUSES)},
            )
            .scalars()
            .all()
        )

    for job_id in candidates:
        _process_job(session_factory, storage, job_id, retention_hours, report)

    _remove_orphans(session_factory, storage, orphan_grace_hours, report, now_epoch)
    if report.stamped or report.deleted or report.orphans_removed:
        log.info(
            "cleaner.pass",
            stamped=report.stamped,
            deleted=report.deleted,
            orphans_removed=report.orphans_removed,
        )
    return report


def _process_job(
    session_factory: sessionmaker[Session],
    storage: LocalStorage,
    job_id: UUID,
    retention_hours: int,
    report: CleanReport,
) -> None:
    with session_factory() as session:
        job = session.execute(
            text(
                "SELECT id FROM jobs WHERE id = :id AND status = ANY(:statuses) "
                "FOR UPDATE SKIP LOCKED"
            ),
            {"id": job_id, "statuses": list(FINAL_STATUSES)},
        ).first()
        if job is None:
            session.rollback()
            report.skipped_locked.append(job_id)  # being changed right now: try next time
            return

        files = session.execute(
            text(
                "SELECT f.id, f.storage_path, f.expires_at IS NULL AS unstamped, "
                "       f.expires_at <= now() AS due "
                "FROM file_references f WHERE f.deleted_at IS NULL AND ("
                "  f.id = (SELECT input_file_id FROM jobs WHERE id = :id) OR f.id IN ("
                "  SELECT output_file_id FROM job_steps WHERE job_id = :id))"
            ),
            {"id": job_id},
        ).all()

        stamp = [f.id for f in files if f.unstamped]
        if stamp:
            session.execute(
                text(
                    "UPDATE file_references SET expires_at = "
                    "(SELECT coalesce(completed_at, now()) FROM jobs WHERE id = :id) "
                    "+ make_interval(hours => :hours) WHERE id = ANY(:ids)"
                ),
                {"id": job_id, "hours": retention_hours, "ids": stamp},
            )
            report.stamped += len(stamp)

        for f in files:
            if f.due:
                storage.delete(f.storage_path)  # disk first; a missing file is fine
                session.execute(
                    text("UPDATE file_references SET deleted_at = now() WHERE id = :id"),
                    {"id": f.id},
                )
                report.deleted += 1
        session.commit()


def _remove_orphans(
    session_factory: sessionmaker[Session],
    storage: LocalStorage,
    grace_hours: int,
    report: CleanReport,
    now_epoch: float | None,
) -> None:
    now = time.time() if now_epoch is None else now_epoch
    grace_seconds = grace_hours * 3600
    with session_factory() as session:
        for stored in list(storage.walk_files()):
            if now - stored.modified_at < grace_seconds:
                continue  # young: may belong to a write that has not committed yet
            referenced = session.execute(
                text("SELECT 1 FROM file_references WHERE storage_path = :p"),
                {"p": stored.relative_path},
            ).first()
            if referenced is None and storage.delete(stored.relative_path):
                report.orphans_removed += 1
        session.rollback()
    report.dirs_removed += storage.remove_empty_dirs(min_age_seconds=grace_seconds, now=now)


def run_forever(settings: Settings, stop_requested) -> None:
    configure_logging(settings.log_level, service="cleaner")
    engine = make_engine(settings.database_url, pool_size=2, max_overflow=2)
    sessions = make_session_factory(engine)
    storage = LocalStorage(settings.storage_root)
    log.info("cleaner.started")
    try:
        while not stop_requested():
            run_once(
                sessions,
                storage,
                retention_hours=settings.retention_hours,
                orphan_grace_hours=settings.orphan_grace_hours,
            )
            time.sleep(settings.cleaner_interval_seconds)
    finally:
        engine.dispose()
        log.info("cleaner.stopped")


def main() -> None:
    import signal
    import threading

    from pipeline.config import get_settings

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    run_forever(get_settings(), stop.is_set)


if __name__ == "__main__":
    main()
