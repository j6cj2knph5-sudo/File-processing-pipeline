"""The worker loop: claim a job, run it, repeat. Stops after the current job on a stop request."""

import os
import socket
import threading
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
        while not stop.is_set():
            if not run_once(session_factory, storage, worker_id, policy, **timing):
                stop.wait(settings.worker_poll_interval_seconds)
    finally:
        engine.dispose()
        log.info("worker.stopped", worker_id=worker_id)
