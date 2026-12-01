"""STEP_TIMEOUT_SECONDS: a step that runs past its limit is stopped at a checkpoint and retried."""

import time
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


def test_a_step_over_its_time_limit_is_stopped_and_retried(
    system: System, db_session: Session, tmp_path: Path, monkeypatch
) -> None:
    data = make_csv(tmp_path / "in.csv", [["bob", "b@x.com", 30]]).read_bytes()

    class Slow:
        def run(self, ctx):
            for i in range(200):  # would take 10 s; checkpoints are where the limit is enforced
                time.sleep(0.05)
                ctx.checkpoint(i)
            return ORIGINAL_GET_RUNNER("transform").run(ctx)

    monkeypatch.setattr(
        executor, "get_runner", lambda n: Slow() if n == "transform" else ORIGINAL_GET_RUNNER(n)
    )
    job_id = system.submit(data, [VALIDATE, TRANSFORM])
    run_once(system.sessions, system.storage, "w", step_timeout=0.3)

    db_session.expire_all()
    step = db_session.execute(
        text("SELECT status, error_type, error_message, attempt FROM job_steps "
             "WHERE job_id = :id AND step_index = 1"),
        {"id": job_id},
    ).one()  # fmt: skip
    assert (step.status, step.error_type, step.attempt) == ("PENDING", "TRANSIENT", 1)
    assert step.error_message == "step exceeded its time limit"
    job = db_session.execute(
        text("SELECT status FROM jobs WHERE id = :id"), {"id": job_id}
    ).scalar_one()
    assert job == "PENDING"  # back in the queue for another attempt, not failed
