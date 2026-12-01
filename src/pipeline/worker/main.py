"""The worker loop: claim a job, run it, repeat. Stops after the current job on a stop request.

An error escaping a job (for example Postgres is down) does not end the process: the loop logs it
and waits with a growing delay, then tries again. A job that was running is recovered by the
reaper once its heartbeat stops; its completed steps are kept.
"""

import os
import socket
import threading
from collections.abc import Callable
from uuid import uuid4

from sqlalchemy.orm import Session, sessionmaker

from pipeline.config import Settings
from pipeline.db.repositories.jobs import claim_next
from pipeline.db.session import make_engine, make_session_factory
from pipeline.logging import configure_logging, get_logger
from pipeline.storage.local import LocalStorage
from pipeline.worker.backoff import RetryPolicy
from pipeline.worker.executor import execute_job

log = get_logger(__name__)

LOOP_BACKOFF_BASE_SECONDS = 1.0
LOOP_BACKOFF_CAP_SECONDS = 30.0


def new_worker_id() -> str:
    """Unique per process; at most 64 characters (the column limit)."""
    host = socket.gethostname()[:40]
    return f"{host}-{os.getpid()}-{uuid4().hex[:8]}"


def run_once(
    session_factory: sessionmaker[Session],
    storage: LocalStorage,
    worker_id: str,
    policy: RetryPolicy | None = None,
    heartbeat_interval: float = 10.0,
    stall_timeout: float = 120.0,
    progress_interval: float = 2.0,
    step_timeout: float = 900.0,
) -> bool:
    """Claim and run one job. Returns False when the queue was empty."""
    with session_factory() as session:
        claimed = claim_next(session, worker_id=worker_id)
        session.commit()
    if claimed is None:
        return False
    log.info("job.claimed", job_id=str(claimed.id), lease_token=claimed.lease_token)
    execute_job(
        claimed.id,
        claimed.lease_token,
        session_factory,
        storage,
        policy=policy,
        heartbeat_interval=heartbeat_interval,
        stall_timeout=stall_timeout,
        progress_interval=progress_interval,
        step_timeout=step_timeout,
    )
    return True


def run_forever(settings: Settings, stop: threading.Event) -> None:
    configure_logging(settings.log_level, service="worker")
    engine = make_engine(settings.database_url, pool_size=2, max_overflow=2)
    session_factory = make_session_factory(engine)
    storage = LocalStorage(settings.storage_root)
    worker_id = new_worker_id()
    policy = RetryPolicy.from_settings(settings)
    timing = {
        "heartbeat_interval": float(settings.heartbeat_interval_seconds),
        "stall_timeout": float(settings.stall_timeout_seconds),
        "progress_interval": float(settings.progress_min_interval_seconds),
        "step_timeout": float(settings.step_timeout_seconds),
    }
    log.info("worker.started", worker_id=worker_id)
    try:
        serve(
            lambda: run_once(session_factory, storage, worker_id, policy, **timing),
            stop,
            poll_interval=settings.worker_poll_interval_seconds,
        )
    finally:
        engine.dispose()
        log.info("worker.stopped", worker_id=worker_id)


def loop_backoff(failures: int) -> float:
    """Wait after `failures` consecutive loop errors: 1 s, 2 s, 4 s ... up to 30 s."""
    return min(LOOP_BACKOFF_BASE_SECONDS * 2 ** (failures - 1), LOOP_BACKOFF_CAP_SECONDS)


def serve(run: Callable[[], bool], stop: threading.Event, poll_interval: float) -> None:
    """Call `run` until `stop` is set. `run` returns False when there was nothing to do."""
    failures = 0
    while not stop.is_set():
        try:
            worked = run()
        except Exception as e:  # BaseException (KeyboardInterrupt, SystemExit) still ends it
            failures += 1
            delay = loop_backoff(failures)
            log.error(
                "worker.loop_error",
                error_type=type(e).__name__,
                failures=failures,
                retry_in_seconds=delay,
                exc_info=e,
            )
            stop.wait(delay)
            continue
        if failures:
            log.info("worker.loop_recovered", after_failures=failures)
            failures = 0
        if not worked:
            stop.wait(poll_interval)
