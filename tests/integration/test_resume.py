"""T12: POST /jobs/{id}/resume: a failed job runs again from its first step that did not finish."""

from pathlib import Path

from sqlalchemy import text
from sqlalchemy.orm import Session

from factories import make_csv
from pipeline.domain.errors import TransientStepError
from pipeline.worker import executor
from pipeline_system import System

VALIDATE = {"step": "validate", "params": {"expected_type": "csv"}}
TRANSFORM = {"step": "transform", "params": {"select_columns": ["name"]}}
CONVERT = {"step": "convert", "params": {"output_format": "json"}}
PEOPLE = [["bob", "b@x.com", 30], ["ann", "a@x.com", 25]]


def csv_bytes(tmp_path: Path) -> bytes:
    return make_csv(tmp_path / "source.csv", PEOPLE).read_bytes()


ORIGINAL_GET_RUNNER = executor.get_runner


def fail_transform_until(monkeypatch, healthy_after: list) -> dict:
    """The transform step fails with a transient error until `healthy_after` is emptied."""
    real = ORIGINAL_GET_RUNNER
    calls = {"n": 0}

    class Flaky:
        def run(self, ctx):
            calls["n"] += 1
            if healthy_after:
                healthy_after.pop()
                raise TransientStepError("upstream unavailable")
            return real("transform").run(ctx)

    monkeypatch.setattr(executor, "get_runner", lambda n: Flaky() if n == "transform" else real(n))
    return calls


def make_failed_job(system: System, db_session: Session, tmp_path: Path, monkeypatch) -> str:
    fail_transform_until(monkeypatch, [1] * 10)  # always fails
    job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, TRANSFORM, CONVERT])
    for _ in range(3):
        system.work()
        db_session.execute(
            text("UPDATE jobs SET available_at = now() - interval '1 second' WHERE id = :id"),
            {"id": job_id},
        )
        db_session.commit()
    assert system.job(job_id)["status"] == "FAILED"
    return job_id


def resume(system: System, job_id: str, key: str = "key-a"):
    return system.client.post(f"/jobs/{job_id}/resume", headers={"X-API-Key": key})


class TestResume:
    def test_failed_job_runs_again_from_the_step_that_failed(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        job_id = make_failed_job(system, db_session, tmp_path, monkeypatch)
        healthy = fail_transform_until(monkeypatch, [])  # the upstream is back

        response = resume(system, job_id)
        assert response.status_code == 202
        assert response.json() == {"job_id": job_id, "status": "PENDING"}

        system.drain()
        job = system.job(job_id)
        assert job["status"] == "COMPLETED"
        assert [s["status"] for s in job["steps"]] == ["COMPLETED", "COMPLETED", "COMPLETED"]
        assert job["steps"][1]["attempt"] == 1  # attempts start again after a resume
        assert healthy["n"] == 1

    def test_completed_steps_are_not_run_again(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        job_id = make_failed_job(system, db_session, tmp_path, monkeypatch)
        validate_runs = {"n": 0}
        real = ORIGINAL_GET_RUNNER

        class CountValidate:
            def run(self, ctx):
                validate_runs["n"] += 1
                return real("validate").run(ctx)

        monkeypatch.setattr(
            executor,
            "get_runner",
            lambda n: CountValidate() if n == "validate" else ORIGINAL_GET_RUNNER(n),
        )
        fail_transform_until(monkeypatch, [])
        resume(system, job_id)
        system.drain()
        assert validate_runs["n"] == 0  # validate completed before the failure, so it stays done

    def test_resume_clears_the_retention_deadline_of_the_jobs_files(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        """Regression test for the plan's bug in section 5.5: resume must clear expires_at."""
        job_id = make_failed_job(system, db_session, tmp_path, monkeypatch)
        db_session.execute(
            text(
                "UPDATE file_references SET expires_at = now() + interval '1 hour' "
                "WHERE id IN (SELECT input_file_id FROM jobs WHERE id = :id) "
                "OR id IN (SELECT output_file_id FROM job_steps WHERE job_id = :id)"
            ),
            {"id": job_id},
        )
        db_session.commit()

        resume(system, job_id)

        remaining = db_session.execute(
            text(
                "SELECT count(*) FROM file_references WHERE expires_at IS NOT NULL "
                "AND id IN (SELECT input_file_id FROM jobs WHERE id = :id)"
            ),
            {"id": job_id},
        ).scalar_one()
        assert remaining == 0

    def test_a_completed_job_cannot_be_resumed(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.drain()
        response = resume(system, job_id)
        assert response.status_code == 409
        assert response.json()["error"]["details"] == {"status": "COMPLETED"}

    def test_a_cancelled_job_cannot_be_resumed(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.client.post(f"/jobs/{job_id}/cancel", headers={"X-API-Key": "key-a"})
        assert resume(system, job_id).status_code == 409

    def test_a_job_whose_file_was_removed_cannot_be_resumed(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        job_id = make_failed_job(system, db_session, tmp_path, monkeypatch)
        db_session.execute(
            text(
                "UPDATE file_references SET deleted_at = now() WHERE id = "
                "(SELECT input_file_id FROM jobs WHERE id = :id)"
            ),
            {"id": job_id},
        )
        db_session.commit()
        response = resume(system, job_id)
        assert response.status_code == 409
        assert "cannot be resumed" in response.json()["error"]["message"]

    def test_another_key_cannot_resume_the_job(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        job_id = make_failed_job(system, db_session, tmp_path, monkeypatch)
        assert resume(system, job_id, key="key-b").status_code == 404
