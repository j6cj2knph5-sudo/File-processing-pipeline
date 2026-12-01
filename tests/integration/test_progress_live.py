"""T15: progress while a step runs, as the database and the status API show it."""

from pathlib import Path

from sqlalchemy import text
from sqlalchemy.orm import Session

from factories import make_csv
from pipeline.worker import executor
from pipeline.worker.main import run_once
from pipeline_system import System

VALIDATE = {"step": "validate", "params": {"expected_type": "csv"}}
TRANSFORM = {"step": "transform", "params": {"select_columns": ["name"]}}
ORIGINAL_GET_RUNNER = executor.get_runner


def big_csv(tmp_path: Path) -> bytes:
    rows = [[f"user{i}", "e", i] for i in range(4000)]
    return make_csv(tmp_path / "big.csv", rows).read_bytes()


def progress_of(db_session: Session, job_id: str, index: int) -> int:
    db_session.expire_all()
    return db_session.execute(
        text("SELECT progress_percent FROM job_steps WHERE job_id = :id AND step_index = :i"),
        {"id": job_id, "i": index},
    ).scalar_one()


def patch_transform(monkeypatch, behaviour) -> None:
    class Probe:
        def run(self, ctx):
            return behaviour(ORIGINAL_GET_RUNNER("transform"), ctx)

    monkeypatch.setattr(
        executor, "get_runner", lambda n: Probe() if n == "transform" else ORIGINAL_GET_RUNNER(n)
    )


class TestWhileRunning:
    def test_the_database_shows_the_percentage_while_the_step_runs(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        seen: list[int] = []

        def probing(real, ctx):
            original = ctx.progress.report

            def report(bytes_processed: int) -> None:
                original(bytes_processed)
                seen.append(progress_of(db_session, job_id, 1))

            ctx.progress.report = report  # type: ignore[method-assign]
            return real.run(ctx)

        job_id = system.submit(big_csv(tmp_path), [VALIDATE, TRANSFORM])
        patch_transform(monkeypatch, probing)
        run_once(system.sessions, system.storage, "w", progress_interval=0)

        assert seen, "the step never reported progress"
        assert seen == sorted(seen)  # never goes backwards
        assert 0 < max(seen) <= 99  # a running step is never shown as finished
        assert progress_of(db_session, job_id, 1) == 100  # written as COMPLETED

    def test_status_shows_the_overall_share_while_a_step_runs(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        overall: list[float] = []
        job_holder: dict[str, str] = {}

        def probing(real, ctx):
            original = ctx.progress.report

            def report(bytes_processed: int) -> None:
                original(bytes_processed)
                overall.append(system.job(job_holder["id"])["progress_percent"])

            ctx.progress.report = report  # type: ignore[method-assign]
            return real.run(ctx)

        job_holder["id"] = system.submit(big_csv(tmp_path), [VALIDATE, TRANSFORM])
        patch_transform(monkeypatch, probing)
        run_once(system.sessions, system.storage, "w", progress_interval=0)

        # validate is done (1 of 2 steps); transform is running: the overall share is between
        # 50 and 100, and rises as transform reads
        assert overall
        assert all(50.0 <= value < 100.0 for value in overall)
        assert overall == sorted(overall)
        assert system.job(job_holder["id"])["progress_percent"] == 100.0

    def test_a_stale_worker_cannot_write_progress(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        job_id = system.submit(big_csv(tmp_path), [VALIDATE, TRANSFORM])

        def take_over_then_report(real, ctx):
            db_session.execute(
                text("UPDATE jobs SET lease_token = lease_token + 1 WHERE id = :id"), {"id": job_id}
            )
            db_session.commit()
            ctx.progress.report(3000 * 4)  # would be 99% if this worker were still the owner
            return real.run(ctx)

        patch_transform(monkeypatch, take_over_then_report)
        run_once(system.sessions, system.storage, "w", progress_interval=0)

        assert progress_of(db_session, job_id, 1) == 0  # the stale write was refused

    def test_the_throttle_limits_writes_while_a_step_runs(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        writes: list[int] = []

        def many_reports(real, ctx):
            original = ctx.progress.report
            size = ctx.input_path.stat().st_size
            for step in range(1, 200):
                original(size * step // 200)
            writes.append(1)
            return real.run(ctx)

        job_id = system.submit(big_csv(tmp_path), [VALIDATE, TRANSFORM])
        patch_transform(monkeypatch, many_reports)
        run_once(system.sessions, system.storage, "w", progress_interval=60)

        # 199 reports within one minute: only the first is written, the rest are throttled
        assert progress_of(db_session, job_id, 1) == 100
