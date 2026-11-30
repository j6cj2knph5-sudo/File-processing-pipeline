"""T11: retries with backoff, attempt limits, cancellation, and skipping after failures."""

import time
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from factories import make_csv
from pipeline.domain.errors import PermanentStepError, TransientStepError
from pipeline.worker import executor
from pipeline.worker.main import run_once
from pipeline_system import System

VALIDATE = {"step": "validate", "params": {"expected_type": "csv"}}
TRANSFORM = {"step": "transform", "params": {"select_columns": ["name"]}}
PEOPLE = [["bob", "b@x.com", 30], ["ann", "a@x.com", 25]]


def csv_bytes(tmp_path: Path, rows=PEOPLE) -> bytes:
    return make_csv(tmp_path / "source.csv", rows).read_bytes()


def steps_of(db_session: Session, job_id: str) -> list[tuple]:
    db_session.expire_all()
    return db_session.execute(
        text(
            "SELECT step_index, status, attempt, max_attempts, error_type, error_message "
            "FROM job_steps WHERE job_id = :id ORDER BY step_index"
        ),
        {"id": job_id},
    ).all()


def job_state(db_session: Session, job_id: str):
    db_session.expire_all()
    return db_session.execute(
        text(
            "SELECT status, available_at > now() AS in_future, lease_token FROM jobs WHERE id = :id"
        ),
        {"id": job_id},
    ).one()


def make_due(db_session: Session, job_id: str) -> None:
    """Skip the wait: the backoff is real time, tests make the retry due immediately."""
    db_session.execute(
        text("UPDATE jobs SET available_at = now() - interval '1 second' WHERE id = :id"),
        {"id": job_id},
    )
    db_session.commit()


def runner_that_fails(
    monkeypatch: pytest.MonkeyPatch,
    step_name: str,
    errors: list[Exception],
    counter: list | None = None,
) -> None:
    """Make `step_name` raise the given errors, in order, before running for real."""
    real = executor.get_runner

    class Flaky:
        name = step_name

        def run(self, ctx):
            if counter is not None:
                counter.append(1)
            if errors:
                raise errors.pop(0)
            return real(step_name).run(ctx)

    def patched(name: str):
        return Flaky() if name == step_name else real(name)

    monkeypatch.setattr(executor, "get_runner", patched)


class TestRetries:
    def test_transient_error_is_retried_and_then_succeeds(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        runner_that_fails(monkeypatch, "transform", [TransientStepError("network down")])
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM])

        assert system.work() is True
        status, in_future, _ = job_state(db_session, job_id)
        assert status == "PENDING"
        assert in_future is True  # waiting out the backoff
        step = steps_of(db_session, job_id)[1]
        assert (step.status, step.attempt, step.error_type) == ("PENDING", 1, "TRANSIENT")
        assert step.error_message == "network down"

        assert system.work() is False  # not due yet, nothing to claim
        make_due(db_session, job_id)
        system.drain()

        assert job_state(db_session, job_id).status == "COMPLETED"
        assert steps_of(db_session, job_id)[1].attempt == 2

    def test_completed_steps_are_not_run_again_after_a_retry(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        validate_calls: list = []
        runner_that_fails(monkeypatch, "validate", [], counter=validate_calls)
        runner_that_fails(monkeypatch, "transform", [TransientStepError("blip")])
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM])
        system.work()
        make_due(db_session, job_id)
        system.drain()

        assert job_state(db_session, job_id).status == "COMPLETED"
        assert len(validate_calls) == 1  # resumed from the first step that was not COMPLETED

    def test_attempts_run_out_and_the_job_fails(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        runner_that_fails(
            monkeypatch, "transform", [TransientStepError(f"try {i}") for i in range(5)]
        )
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM, VALIDATE])
        for _ in range(3):
            system.work()
            make_due(db_session, job_id)
        system.drain()

        job = job_state(db_session, job_id)
        assert job.status == "FAILED"
        steps = steps_of(db_session, job_id)
        assert (steps[1].status, steps[1].attempt, steps[1].error_type) == (
            "FAILED",
            2,
            "TRANSIENT",
        )
        assert steps[1].error_message == "gave up after 2 attempts: try 1"
        assert steps[2].status == "SKIPPED"

    def test_per_step_retry_override_is_respected(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        runner_that_fails(monkeypatch, "transform", [TransientStepError("once")])
        retry_once = {**TRANSFORM, "retry": {"max_attempts": 1}}
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, retry_once])
        system.drain()

        assert job_state(db_session, job_id).status == "FAILED"
        assert steps_of(db_session, job_id)[1].max_attempts == 1

    def test_permanent_error_is_never_retried(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        runner_that_fails(monkeypatch, "transform", [PermanentStepError("bad row 7")])
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM])
        system.drain()

        assert job_state(db_session, job_id).status == "FAILED"
        step = steps_of(db_session, job_id)[1]
        assert (step.status, step.attempt, step.error_type) == ("FAILED", 1, "PERMANENT")

    def test_unexpected_exception_is_transient_once_then_permanent(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        runner_that_fails(monkeypatch, "transform", [RuntimeError("boom"), RuntimeError("boom")])
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM])
        system.work()
        assert steps_of(db_session, job_id)[1].status == "PENDING"  # the first one is retried
        make_due(db_session, job_id)
        system.drain()

        step = steps_of(db_session, job_id)[1]
        assert (step.status, step.error_message) == (
            "FAILED",
            "gave up after 2 attempts: internal error",
        )

    def test_a_retry_releases_the_lease(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        runner_that_fails(monkeypatch, "transform", [TransientStepError("x")])
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM])
        system.work()
        row = db_session.execute(
            text("SELECT worker_id, heartbeat_at FROM jobs WHERE id = :id"), {"id": job_id}
        ).one()
        assert row.worker_id is None and row.heartbeat_at is None


class TestCancel:
    def cancel(self, system: System, job_id: str, key: str = "key-a"):
        return system.client.post(f"/jobs/{job_id}/cancel", headers={"X-API-Key": key})

    def test_cancelling_a_pending_job_is_immediate(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM])
        response = self.cancel(system, job_id)

        assert response.status_code == 200
        assert response.json() == {
            "job_id": job_id,
            "status": "CANCELLED",
            "cancel_requested": False,
        }
        assert [s.status for s in steps_of(db_session, job_id)] == ["SKIPPED", "SKIPPED"]
        assert system.work() is False  # a cancelled job is never claimed

    def test_cancelling_twice_is_a_conflict(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        self.cancel(system, job_id)
        response = self.cancel(system, job_id)
        assert response.status_code == 409
        assert response.json()["error"]["details"] == {"status": "CANCELLED"}

    def test_cancelling_a_completed_job_is_a_conflict(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.drain()
        response = self.cancel(system, job_id)
        assert response.status_code == 409
        assert response.json()["error"]["details"] == {"status": "COMPLETED"}

    def test_a_job_waiting_for_a_retry_can_be_cancelled(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        runner_that_fails(monkeypatch, "transform", [TransientStepError("x")])
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM])
        system.work()  # now PENDING with a future available_at
        assert self.cancel(system, job_id).status_code == 200
        assert job_state(db_session, job_id).status == "CANCELLED"

    def test_cancelling_a_running_job_stops_it_at_the_next_check(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        big = csv_bytes(tmp_path, rows=[[f"n{i}", "e", i] for i in range(3000)])
        job_id = system.submit(
            big, [VALIDATE, TRANSFORM, {"step": "convert", "params": {"output_format": "json"}}]
        )
        real = executor.get_runner

        class CancelThenRun:
            name = "transform"

            def run(self, ctx):
                response = self.cancel_request()
                assert response.status_code == 202  # running jobs are asked, not cancelled at once
                time.sleep(0.3)  # give the heartbeat thread time to read the flag (interval 0.05)
                return real("transform").run(ctx)

            @staticmethod
            def cancel_request():
                return system.client.post(f"/jobs/{job_id}/cancel", headers={"X-API-Key": "key-a"})

        monkeypatch.setattr(
            executor,
            "get_runner",
            lambda name: CancelThenRun() if name == "transform" else real(name),
        )
        run_once(system.sessions, system.storage, "w", heartbeat_interval=0.05)

        assert job_state(db_session, job_id).status == "CANCELLED"
        steps = steps_of(db_session, job_id)
        assert [s.status for s in steps] == ["COMPLETED", "SKIPPED", "SKIPPED"]
        assert system.job(job_id)["cancel_requested"] is True
        assert not [p for p in system.store.rglob("*") if "/l1/" in p.as_posix() and p.is_file()]
        assert not [p for p in system.store.rglob("*") if p.name.endswith(".tmp")]

    def test_another_key_cannot_cancel_the_job(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        assert self.cancel(system, job_id, key="key-b").status_code == 404
        assert system.job(job_id)["status"] == "PENDING"
