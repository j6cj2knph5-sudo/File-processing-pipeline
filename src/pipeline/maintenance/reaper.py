"""Recovers jobs whose worker stopped heart-beating (crashed, killed, or stalled).

It only writes job and step status. It never deletes files: that is the cleaner's job (T14).

For each stale PROCESSING job, in its own transaction:
  - recoveries left: the job goes back to PENDING (any worker may claim it), its RUNNING step goes
    back to PENDING, and `recovery_count` goes up. Completed steps are kept.
  - no recoveries left (`max_recoveries`): the job FAILED with "worker lost too many times".

Safe to run from several reapers at once: each job is locked (SKIP LOCKED) and every update
repeats the stale-heartbeat condition, so a job is recovered once.
"""

import time
from dataclasses import dataclass, field
from uuid import UUID

from sqlalchemy import text, update
from sqlalchemy.orm import Session, sessionmaker

from pipeline.config import Settings
from pipeline.db.models import Job, JobStep
from pipeline.db.session import make_engine, make_session_factory
from pipeline.domain.enums import ErrorType, JobStatus, StepStatus
from pipeline.logging import configure_logging, get_logger

log = get_logger(__name__)
LOST_MESSAGE = "worker lost; the job was requeued"
GAVE_UP_MESSAGE = "worker lost too many times"


@dataclass
class RecoveryReport:
    requeued: list[UUID] = field(default_factory=list)
    failed: list[UUID] = field(default_factory=list)


def run_once(
    session_factory: sessionmaker[Session], *, timeout_seconds: float, max_recoveries: int
) -> RecoveryReport:
    report = RecoveryReport()
    with session_factory() as session:
        stale = (
            session.execute(
                text(
                    "SELECT id FROM jobs WHERE status = 'PROCESSING' "
                    "AND heartbeat_at < now() - make_interval(secs => :timeout)"
                ),
                {"timeout": timeout_seconds},
            )
            .scalars()
            .all()
        )

    for job_id in stale:
        outcome = _recover(session_factory, job_id, timeout_seconds, max_recoveries)
        if outcome == "requeued":
            report.requeued.append(job_id)
        elif outcome == "failed":
            report.failed.append(job_id)
    return report


def _recover(
    session_factory: sessionmaker[Session],
    job_id: UUID,
    timeout_seconds: float,
    max_recoveries: int,
) -> str | None:
    with session_factory() as session:
        locked = session.execute(
            text(
                "SELECT recovery_count FROM jobs WHERE id = :id AND status = 'PROCESSING' "
                "AND heartbeat_at < now() - make_interval(secs => :timeout) "
                "FOR UPDATE SKIP LOCKED"
            ),
            {"id": job_id, "timeout": timeout_seconds},
        ).first()
        if locked is None:
            session.rollback()
            return None  # another reaper got it, or the worker beat just in time

        if locked.recovery_count < max_recoveries:
            _requeue(session, job_id)
            session.commit()
            log.info("job.recovered", job_id=str(job_id), recovery=locked.recovery_count + 1)
            return "requeued"

        _give_up(session, job_id)
        session.commit()
        log.warning("job.failed", job_id=str(job_id), reason=GAVE_UP_MESSAGE)
        return "failed"


def _requeue(session: Session, job_id: UUID) -> None:
    session.execute(
        update(Job)
        .where(Job.id == job_id)
        .values(
            status=JobStatus.PENDING.value,
            worker_id=None,
            heartbeat_at=None,
            recovery_count=Job.recovery_count + 1,
            available_at=text("now()"),
            error_message=LOST_MESSAGE,
        )
        .execution_options(synchronize_session=False)
    )
    session.execute(
        update(JobStep)
        .where(JobStep.job_id == job_id, JobStep.status == StepStatus.RUNNING.value)
        .values(status=StepStatus.PENDING.value, error_type=ErrorType.TRANSIENT.value)
        .execution_options(synchronize_session=False)
    )


def _give_up(session: Session, job_id: UUID) -> None:
    session.execute(
        update(Job)
        .where(Job.id == job_id)
        .values(
            status=JobStatus.FAILED.value,
            worker_id=None,
            heartbeat_at=None,
            error_message=GAVE_UP_MESSAGE,
            completed_at=text("now()"),
        )
        .execution_options(synchronize_session=False)
    )
    session.execute(
        update(JobStep)
        .where(JobStep.job_id == job_id, JobStep.status == StepStatus.RUNNING.value)
        .values(
            status=StepStatus.FAILED.value,
            error_type=ErrorType.TRANSIENT.value,
            error_message=LOST_MESSAGE,
        )
        .execution_options(synchronize_session=False)
    )
    session.execute(
        update(JobStep)
        .where(JobStep.job_id == job_id, JobStep.status == StepStatus.PENDING.value)
        .values(status=StepStatus.SKIPPED.value)
        .execution_options(synchronize_session=False)
    )


def run_forever(settings: Settings, stop_requested) -> None:
    configure_logging(settings.log_level, service="reaper")
    engine = make_engine(settings.database_url, pool_size=2, max_overflow=2)
    sessions = make_session_factory(engine)
    log.info("reaper.started")
    try:
        while not stop_requested():
            report = run_once(
                sessions,
                timeout_seconds=float(settings.heartbeat_timeout_seconds),
                max_recoveries=settings.max_recoveries,
            )
            if report.requeued or report.failed:
                log.info("reaper.pass", requeued=len(report.requeued), failed=len(report.failed))
            time.sleep(settings.reaper_interval_seconds)
    finally:
        engine.dispose()
        log.info("reaper.stopped")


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
