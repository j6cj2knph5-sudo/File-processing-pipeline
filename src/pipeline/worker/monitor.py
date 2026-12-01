"""Lease monitor: heartbeat, cancel detection, stall detection, lost-lease detection.

One monitor runs per job, in its own thread with its own database connections. Every
`interval` seconds it renews the lease (`heartbeat_at = now()`), but only if the running step
has reported progress recently. A step that stops making progress stops beating, so the reaper
recovers the job. The same write reads the cancel flag, and a lost lease is detected here too,
so a step never keeps running for long after another worker took the job over.

The monitor is also the step's ProgressReporter: a step's checkpoint calls `report`, which records
the time of progress.
"""

import threading
import time
from collections.abc import Callable
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from pipeline.logging import get_logger

log = get_logger(__name__)
REASON_CANCEL = "cancel"
REASON_LEASE = "lease"
REASON_TIMEOUT = "timeout"


class LeaseMonitor:
    def __init__(
        self,
        session_factory: sessionmaker[Session],
        job_id: UUID,
        lease_token: int,
        interval: float,
        stall_timeout: float,
        clock: Callable[[], float] = time.monotonic,
        step_timeout: float | None = None,
    ) -> None:
        self._sessions = session_factory
        self._job_id = job_id
        self._token = lease_token
        self._interval = interval
        self._stall_timeout = stall_timeout
        self._clock = clock
        self._step_timeout = step_timeout
        self._step_started = clock()
        self._last_progress = clock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.reason: str | None = None

    # ProgressReporter (see steps/base.py)
    def report(self, bytes_processed: int) -> None:
        self._last_progress = self._clock()

    def begin_step(self) -> None:
        """A new step starts: its stall and timeout clocks start now."""
        self._step_started = self._clock()
        self._last_progress = self._step_started
        if self.reason == REASON_TIMEOUT:
            self.reason = None  # a timeout belongs to the step that timed out, not to the job

    def should_stop(self) -> bool:
        if self.reason is None and self._step_timeout is not None:
            if self._clock() - self._step_started > self._step_timeout:
                self.reason = REASON_TIMEOUT
        return self.reason is not None

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._loop, name=f"lease-{self._job_id}", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=max(self._interval * 2, 1.0))

    def _loop(self) -> None:
        while not self._stop.wait(self._interval):
            try:
                self.beat()
            except Exception:  # a failed beat must not kill the thread; the next one retries
                log.exception("heartbeat.failed")

    def beat(self) -> bool:
        """One heartbeat. Returns False if the lease is gone or the job should stop."""
        if self.reason is not None:
            return False
        if self._clock() - self._last_progress > self._stall_timeout:
            log.warning("heartbeat.stalled")  # stop beating; the reaper will recover the job
            return True
        with self._sessions() as session:
            row = session.execute(
                text(
                    "UPDATE jobs SET heartbeat_at = now() "
                    "WHERE id = :id AND lease_token = :token AND status = 'PROCESSING' "
                    "RETURNING cancel_requested"
                ),
                {"id": self._job_id, "token": self._token},
            ).first()
            session.commit()
        if row is None:
            self.reason = REASON_LEASE
            return False
        if row.cancel_requested:
            self.reason = REASON_CANCEL
            return False
        return True
