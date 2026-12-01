"""The worker loop keeps running when a job raises (for example while Postgres is down)."""

import threading

import pytest
from sqlalchemy.exc import OperationalError

from pipeline.worker.main import loop_backoff, serve


def db_down() -> OperationalError:
    return OperationalError("SELECT 1", {}, Exception("connection refused"))


class RecordingStop(threading.Event):
    """A stop event that records each wait instead of sleeping."""

    def __init__(self) -> None:
        super().__init__()
        self.waits: list[float] = []

    def wait(self, timeout: float | None = None) -> bool:
        self.waits.append(timeout)  # type: ignore[arg-type]
        return self.is_set()


def scripted(stop: RecordingStop, outcomes: list) -> callable:
    """A fake `run_once`: each call takes the next outcome (raise it or return it)."""

    def run() -> bool:
        outcome = outcomes.pop(0)
        if not outcomes:
            stop.set()
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    return run


def test_backoff_doubles_and_is_capped() -> None:
    assert [loop_backoff(n) for n in range(1, 8)] == [1, 2, 4, 8, 16, 30, 30]


def test_database_errors_do_not_end_the_loop() -> None:
    stop = RecordingStop()
    serve(scripted(stop, [db_down(), db_down(), True, False]), stop, poll_interval=0.5)
    # two failures back off 1 s then 2 s; a job ran; then the queue was empty (poll wait)
    assert stop.waits == [1, 2, 0.5]


def test_the_failure_count_resets_after_a_success() -> None:
    stop = RecordingStop()
    serve(scripted(stop, [db_down(), True, db_down(), True]), stop, poll_interval=0.5)
    assert stop.waits == [1, 1]


def test_any_exception_is_survived() -> None:
    stop = RecordingStop()
    serve(scripted(stop, [RuntimeError("bug"), False]), stop, poll_interval=0.5)
    assert stop.waits == [1, 0.5]


def test_keyboard_interrupt_still_stops_the_worker() -> None:
    stop = RecordingStop()
    with pytest.raises(KeyboardInterrupt):
        serve(scripted(stop, [KeyboardInterrupt(), True]), stop, poll_interval=0.5)
