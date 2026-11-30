"""Stop signal for a running step: a cancel request, or a lost lease.

The step reads it through `ctx.should_stop` at its checkpoints (every few thousand rows or chunks).
The database is read at most once per `interval` seconds, so checking costs almost nothing.
"""

import time
from collections.abc import Callable
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from pipeline.domain.enums import JobStatus

REASON_CANCEL = "cancel"
REASON_LEASE = "lease"


class StopWatch:
    def __init__(
        self,
        session_factory: sessionmaker[Session],
        job_id: UUID,
        lease_token: int,
        interval: float = 1.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._sessions = session_factory
        self._job_id = job_id
        self._token = lease_token
        self._interval = interval
        self._clock = clock
        self._last_check: float | None = None
        self.reason: str | None = None

    def should_stop(self) -> bool:
        if self.reason is not None:
            return True
        now = self._clock()
        if self._last_check is not None and now - self._last_check < self._interval:
            return False
        self._last_check = now
        with self._sessions() as session:
            row = session.execute(
                text("SELECT status, lease_token, cancel_requested FROM jobs WHERE id = :id"),
                {"id": self._job_id},
            ).first()
        if (
            row is None
            or row.lease_token != self._token
            or row.status != JobStatus.PROCESSING.value
        ):
            self.reason = REASON_LEASE
        elif row.cancel_requested:
            self.reason = REASON_CANCEL
        return self.reason is not None
