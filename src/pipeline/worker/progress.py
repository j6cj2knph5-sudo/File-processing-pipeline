"""Step progress: the percentage of input consumed, written to the database while the step runs.

Progress is ephemeral telemetry. It is written at most once per `interval` seconds, and only
when the value changes, so a running step costs about one small write per interval. A write is
a single-row update by primary key, fenced by the lease token: a worker that lost its lease
cannot change another worker's progress. A write lost in a crash only means the client sees an
older percentage until the job is recovered.

Steps call `ctx.progress.report(bytes_consumed)` from their checkpoints; the composite reporter
hands the value to the lease monitor (stall detection) and to this writer.
"""

import time
from collections.abc import Callable
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from pipeline.logging import get_logger

log = get_logger(__name__)
MAX_RUNNING_PERCENT = 99  # 100 is written only when the step has completed


def percent_of(bytes_consumed: int, input_size: int) -> int:
    """Share of the input consumed, as a whole number that never claims the step is finished."""
    if input_size <= 0:
        return 0
    return min(MAX_RUNNING_PERCENT, max(0, bytes_consumed * 100 // input_size))


class ProgressThrottle:
    """Decides whether a new value should be written now."""

    def __init__(self, interval: float, clock: Callable[[], float] = time.monotonic) -> None:
        self._interval = interval
        self._clock = clock
        self._last_value: int | None = None
        self._last_written_at: float | None = None

    def should_write(self, value: int) -> bool:
        if value == self._last_value:
            return False
        now = self._clock()
        if self._last_written_at is not None and now - self._last_written_at < self._interval:
            return False
        self._last_value = value
        self._last_written_at = now
        return True


class StepProgress:
    """ProgressReporter for one step of one job, written with the job's lease token."""

    def __init__(
        self,
        session_factory: sessionmaker[Session],
        job_id: UUID,
        lease_token: int,
        step_index: int,
        input_size: int,
        interval: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._sessions = session_factory
        self._job_id = job_id
        self._token = lease_token
        self._index = step_index
        self._input_size = input_size
        self._throttle = ProgressThrottle(interval, clock)
        self.writes = 0

    def report(self, bytes_processed: int) -> None:
        value = percent_of(bytes_processed, self._input_size)
        if not self._throttle.should_write(value):
            return
        self._write(value)

    def _write(self, value: int) -> None:
        with self._sessions() as session:
            session.execute(
                text(
                    "UPDATE job_steps SET progress_percent = :value "
                    "WHERE job_id = :job AND step_index = :index AND status = 'RUNNING' "
                    "AND EXISTS (SELECT 1 FROM jobs WHERE id = :job AND lease_token = :token "
                    "AND status = 'PROCESSING')"
                ),
                {"value": value, "job": self._job_id, "index": self._index, "token": self._token},
            )
            session.commit()
        self.writes += 1


class CompositeProgress:
    """Passes each report to every reporter (the lease monitor and the progress writer)."""

    def __init__(self, *reporters) -> None:
        self._reporters = reporters

    def report(self, bytes_processed: int) -> None:
        for reporter in self._reporters:
            reporter.report(bytes_processed)
