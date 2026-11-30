"""T12: a worker dies or stalls; the reaper recovers the job; the job resumes without redoing
finished steps; a late write from the dead worker has no effect."""

import time
from pathlib import Path
from uuid import UUID

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from factories import make_csv
from pipeline.db.repositories import jobs as job_repo
from pipeline.db.repositories import steps as step_repo
from pipeline.db.repositories.jobs import ClaimedJob, claim_next
from pipeline.maintenance import reaper
from pipeline.worker import executor
from pipeline.worker.main import run_once
from pipeline.worker.monitor import REASON_CANCEL, REASON_LEASE, LeaseMonitor
from pipeline_system import System

VALIDATE = {"step": "validate", "params": {"expected_type": "csv"}}
TRANSFORM = {"step": "transform", "params": {"select_columns": ["name"]}}
CONVERT = {"step": "convert", "params": {"output_format": "json"}}
PEOPLE = [["bob", "b@x.com", 30], ["ann", "a@x.com", 25]]

ORIGINAL_GET_RUNNER = executor.get_runner


class SimulatedCrash(BaseException):
    """Stands in for a killed process. Not an Exception, so no handler in the worker catches it."""


def csv_bytes(tmp_path: Path) -> bytes:
    return make_csv(tmp_path / "source.csv", PEOPLE).read_bytes()


def claim_only(system: System, worker: str = "worker-a") -> ClaimedJob:
    """Claim a job and stop there: it is PROCESSING, as if its worker had just died."""
    with system.sessions() as session:
        claimed = claim_next(session, worker_id=worker)
        session.commit()
    assert claimed is not None
    return claimed


def job_row(db_session: Session, job_id: str):
    db_session.expire_all()
    return db_session.execute(
        text(
            "SELECT status, lease_token, worker_id, heartbeat_at, recovery_count, error_message "
            "FROM jobs WHERE id = :id"
        ),
        {"id": job_id},
    ).one()


def step_rows(db_session: Session, job_id: str) -> list:
    db_session.expire_all()
    return db_session.execute(
        text(
            "SELECT step_index, status, attempt, error_type, error_message FROM job_steps "
            "WHERE job_id = :id ORDER BY step_index"
        ),
        {"id": job_id},
    ).all()


def age_heartbeat(db_session: Session, job_id: str, seconds: int = 300) -> None:
    db_session.execute(
        text("UPDATE jobs SET heartbeat_at = now() - make_interval(secs => :s) WHERE id = :id"),
        {"s": seconds, "id": job_id},
    )
    db_session.commit()


def patch_runner(monkeypatch, name: str, behaviour) -> dict:
    """Replace one step's runner. `behaviour(real_runner, ctx, call_number)` decides the outcome.

    Patches compose: each one delegates to whichever runner was installed before it.
    """
    previous = executor.get_runner
    calls = {"n": 0}

    class Patched:
        def run(self, ctx):
            calls["n"] += 1
            return behaviour(ORIGINAL_GET_RUNNER(name), ctx, calls["n"])

    monkeypatch.setattr(executor, "get_runner", lambda n: Patched() if n == name else previous(n))
    return calls


def crash_on_first_call(real, ctx, call_number):
    if call_number == 1:
        raise SimulatedCrash()
    return real.run(ctx)


class TestDeadWorker:
    def test_dead_worker_is_recovered_and_resumes_without_rerunning_finished_steps(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        validate_calls = patch_runner(monkeypatch, "validate", lambda real, ctx, n: real.run(ctx))
        transform_calls = patch_runner(monkeypatch, "transform", crash_on_first_call)
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM, CONVERT])

        with pytest.raises(SimulatedCrash):
            run_once(system.sessions, system.storage, "worker-a")

        row = job_row(db_session, job_id)
        assert (row.status, row.lease_token) == ("PROCESSING", 1)
        assert [s.status for s in step_rows(db_session, job_id)] == [
            "COMPLETED",
            "RUNNING",
            "PENDING",
        ]

        age_heartbeat(db_session, job_id)  # the dead worker stops beating
        report = reaper.run_once(system.sessions, timeout_seconds=60, max_recoveries=3)
        assert report.requeued == [UUID(job_id)]
        assert report.failed == []

        row = job_row(db_session, job_id)
        assert (row.status, row.worker_id, row.recovery_count) == ("PENDING", None, 1)
        assert [s.status for s in step_rows(db_session, job_id)] == [
            "COMPLETED",
            "PENDING",
            "PENDING",
        ]

        system.drain()  # worker-b takes over

        assert job_row(db_session, job_id).status == "COMPLETED"
        assert validate_calls["n"] == 1  # the finished step was not run again
        assert transform_calls["n"] == 2  # the crashed attempt, then the successful one
        output = system.client.get(f"/jobs/{job_id}/result", headers={"X-API-Key": "key-a"})
        assert output.json() == [{"name": "bob"}, {"name": "ann"}]

    def test_a_late_write_from_the_dead_worker_has_no_effect(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        patch_runner(monkeypatch, "transform", crash_on_first_call)
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM])
        with pytest.raises(SimulatedCrash):
            run_once(system.sessions, system.storage, "worker-a")
        age_heartbeat(db_session, job_id)
        reaper.run_once(system.sessions, timeout_seconds=60, max_recoveries=3)
        claim_only(system, "worker-b")  # token 2: running again, as a live worker

        with system.sessions() as s:
            assert job_repo.mark_completed(s, job_id, 1, None) is False  # stale token
            s.rollback()
        with system.sessions() as s:
            refused = step_repo.complete_step(
                s, job_id, 1, 1, output_file_id=None, result_meta=None, duration_ms=1
            )
            s.rollback()
        assert refused is False
        assert job_row(db_session, job_id).lease_token == 2

    def test_a_job_that_keeps_killing_workers_is_failed(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        db_session.execute(
            text("UPDATE jobs SET recovery_count = 3 WHERE id = :id"), {"id": job_id}
        )
        db_session.commit()
        claimed = claim_only(system)  # dies inside its first step
        with system.sessions() as session:
            assert step_repo.start_step(session, job_id, claimed.lease_token, 0, None)
            session.commit()
        age_heartbeat(db_session, job_id)

        report = reaper.run_once(system.sessions, timeout_seconds=60, max_recoveries=3)

        assert report.failed == [UUID(job_id)]
        row = job_row(db_session, job_id)
        assert row.status == "FAILED"
        assert row.error_message == "worker lost too many times"
        assert step_rows(db_session, job_id)[0].status == "FAILED"

    def test_reaper_only_touches_stale_jobs(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        claim_only(system)  # PROCESSING with a fresh heartbeat
        report = reaper.run_once(system.sessions, timeout_seconds=60, max_recoveries=3)
        assert report.requeued == [] and report.failed == []
        assert job_row(db_session, job_id).status == "PROCESSING"

    def test_reaper_is_idempotent(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        claim_only(system)
        age_heartbeat(db_session, job_id)
        first = reaper.run_once(system.sessions, timeout_seconds=60, max_recoveries=3)
        second = reaper.run_once(system.sessions, timeout_seconds=60, max_recoveries=3)
        assert first.requeued == [UUID(job_id)]
        assert second.requeued == []
        assert job_row(db_session, job_id).recovery_count == 1


class TestLiveWorkers:
    def test_a_worker_that_keeps_beating_is_never_recovered(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        seen = {}

        def slow_but_alive(real, ctx, n):
            for _ in range(15):
                ctx.progress.report(0)  # progress keeps the monitor beating
                time.sleep(0.04)
            seen["report"] = reaper.run_once(system.sessions, timeout_seconds=0.3, max_recoveries=3)
            return real.run(ctx)

        patch_runner(monkeypatch, "validate", slow_but_alive)
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        run_once(system.sessions, system.storage, "w", heartbeat_interval=0.02)

        assert seen["report"].requeued == []
        assert job_row(db_session, job_id).status == "COMPLETED"

    def test_a_stalled_worker_is_recovered_and_its_result_is_discarded(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        seen = {}

        def stalled(real, ctx, n):
            # No progress is reported: the monitor stops beating after the stall timeout.
            time.sleep(0.6)
            seen["report"] = reaper.run_once(system.sessions, timeout_seconds=0.3, max_recoveries=3)
            return real.run(ctx)

        patch_runner(monkeypatch, "validate", stalled)
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        run_once(system.sessions, system.storage, "w", heartbeat_interval=0.02, stall_timeout=0.1)

        assert seen["report"].requeued == [UUID(job_id)]  # recovered while still running
        assert job_row(db_session, job_id).status == "PENDING"  # its completion was refused
        assert step_rows(db_session, job_id)[0].status == "PENDING"


class TestLeaseMonitor:
    """The monitor's decisions, with a clock the test controls."""

    def _monitor(self, system: System, job_id: str, token: int, clock: list[float], stall=10.0):
        return LeaseMonitor(
            system.sessions, job_id, token, interval=1, stall_timeout=stall, clock=lambda: clock[0]
        )

    def test_beat_renews_the_heartbeat(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        claim_only(system)
        age_heartbeat(db_session, job_id)
        assert self._monitor(system, job_id, 1, [0.0]).beat() is True
        db_session.expire_all()
        fresh = db_session.execute(
            text("SELECT heartbeat_at > now() - interval '5 seconds' FROM jobs WHERE id = :id"),
            {"id": job_id},
        ).scalar_one()
        assert fresh

    def test_beat_stops_when_no_progress_for_the_stall_timeout(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        claim_only(system)
        age_heartbeat(db_session, job_id, seconds=500)
        clock = [0.0]
        monitor = self._monitor(system, job_id, 1, clock, stall=10)
        clock[0] = 20.0  # 20 s without progress, limit 10 s
        monitor.beat()
        db_session.expire_all()
        still_old = db_session.execute(
            text("SELECT heartbeat_at < now() - interval '400 seconds' FROM jobs WHERE id = :id"),
            {"id": job_id},
        ).scalar_one()
        assert still_old  # not renewed: the reaper will see the job as abandoned

    def test_cancel_flag_is_seen_on_the_next_beat(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        claim_only(system)
        db_session.execute(
            text("UPDATE jobs SET cancel_requested = true WHERE id = :id"), {"id": job_id}
        )
        db_session.commit()
        monitor = self._monitor(system, job_id, 1, [0.0])
        monitor.beat()
        assert monitor.reason == REASON_CANCEL
        assert monitor.should_stop() is True

    def test_a_different_token_means_the_lease_is_lost(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        claim_only(system)
        monitor = self._monitor(system, job_id, 99, [0.0])
        monitor.beat()
        assert monitor.reason == REASON_LEASE
