"""The worker running real jobs, through the real API and database."""

import gzip
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from factories import make_csv, write_bytes
from pipeline.api.app import create_app
from pipeline.config import Settings
from pipeline.worker import executor
from pipeline.worker.main import run_once

PEOPLE = [["bob", "bob@example.com", 30], ["ann", "ann@example.com", 25], ["cat", "", 45]]
VALIDATE = {"step": "validate", "params": {"expected_type": "csv"}}


class System:
    """The API and the worker sharing one database and one storage directory."""

    def __init__(self, database_url: str, store: Path) -> None:
        self.store = store
        self.app = create_app(
            Settings(database_url=database_url, storage_root=store, api_keys="key-a,key-b")
        )
        self.client = TestClient(self.app)
        self.sessions: sessionmaker[Session] = self.app.state.session_factory
        self.storage = self.app.state.storage

    def submit(self, data: bytes, steps: list[dict], key: str = "key-a") -> str:
        response = self.client.post(
            "/jobs",
            headers={"X-API-Key": key},
            data={"pipeline": json.dumps({"pipeline": steps})},
            files={"file": ("in.csv", data, "text/csv")},
        )
        assert response.status_code == 202, response.text
        return response.json()["job_id"]

    def work(self) -> bool:
        return run_once(self.sessions, self.storage, worker_id="test-worker")

    def drain(self) -> int:
        count = 0
        while self.work():
            count += 1
        return count

    def job(self, job_id: str, key: str = "key-a") -> dict:
        return self.client.get(f"/jobs/{job_id}", headers={"X-API-Key": key}).json()


@pytest.fixture
def system(database_url: str, tmp_path: Path, db_session) -> System:
    sys = System(database_url, tmp_path / "store")
    yield sys
    sys.client.close()


def csv_bytes(tmp_path: Path, rows=PEOPLE) -> bytes:
    return make_csv(tmp_path / "source.csv", rows).read_bytes()


def job_rows(db_session: Session, job_id: str) -> dict:
    db_session.expire_all()
    job = db_session.execute(
        text("SELECT status, current_step_index, error_message FROM jobs WHERE id = :id"),
        {"id": job_id},
    ).one()
    steps = db_session.execute(
        text(
            "SELECT step_index, type, status, error_type, error_message, output_file_id, "
            "result_meta FROM job_steps WHERE job_id = :id ORDER BY step_index"
        ),
        {"id": job_id},
    ).all()
    return {"job": job, "steps": steps}


class TestHappyPath:
    def test_validate_only_job_completes_and_its_output_is_the_input(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        data = csv_bytes(tmp_path)
        job_id = system.submit(data, [VALIDATE])

        assert system.work() is True
        rows = job_rows(db_session, job_id)
        assert rows["job"].status == "COMPLETED"
        step = rows["steps"][0]
        assert step.status == "COMPLETED"
        assert step.result_meta["row_count"] == len(PEOPLE)
        assert step.output_file_id is None  # passthrough
        assert system.work() is False  # queue is empty now

    def test_full_chain_produces_the_expected_final_file(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        steps = [
            VALIDATE,
            {"step": "transform", "params": {"select_columns": ["name", "email"]}},
            {"step": "convert", "params": {"output_format": "json"}},
            {"step": "compress", "params": {"algorithm": "gzip"}},
        ]
        job_id = system.submit(csv_bytes(tmp_path), steps)
        system.drain()

        job = system.job(job_id)
        assert job["status"] == "COMPLETED"
        assert [s["status"] for s in job["steps"]] == ["COMPLETED"] * 4

        downloaded = system.client.get(f"/jobs/{job_id}/result", headers={"X-API-Key": "key-a"})
        assert downloaded.status_code == 200
        items = json.loads(gzip.decompress(downloaded.content))
        assert items == [
            {"name": "bob", "email": "bob@example.com"},
            {"name": "ann", "email": "ann@example.com"},
            {"name": "cat", "email": ""},
        ]

    def test_intermediate_files_exist_on_disk_per_lease(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        steps = [VALIDATE, {"step": "transform", "params": {"select_columns": ["name"]}}]
        job_id = system.submit(csv_bytes(tmp_path), steps)
        system.drain()

        intermediate = system.client.get(
            f"/jobs/{job_id}/steps/1/result", headers={"X-API-Key": "key-a"}
        )
        assert intermediate.status_code == 200
        assert intermediate.content.decode().splitlines()[0] == "name"
        assert 'filename="step1_transform.csv"' in intermediate.headers["content-disposition"]
        on_disk = list((system.store / "jobs" / job_id / "l1").iterdir())
        assert [p.name for p in on_disk] == ["step1_transform.bin"]

    def test_no_temporary_files_are_left_behind(self, system: System, tmp_path: Path) -> None:
        system.submit(
            csv_bytes(tmp_path),
            [VALIDATE, {"step": "transform", "params": {"select_columns": ["name"]}}],
        )
        system.drain()
        assert not [p for p in system.store.rglob("*") if p.name.endswith(".tmp")]


class TestFailures:
    def test_malformed_row_fails_the_step_and_skips_the_rest(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        bad = write_bytes(tmp_path / "bad.csv", b"name,email\nbob,b@x.com\nann\n")
        steps = [
            VALIDATE,
            {"step": "transform", "params": {"select_columns": ["name"]}},
            {"step": "compress", "params": {"algorithm": "gzip"}},
        ]
        job_id = system.submit(bad.read_bytes(), steps)
        system.drain()

        rows = job_rows(db_session, job_id)
        assert rows["job"].status == "FAILED"
        assert "line 3" in rows["job"].error_message
        statuses = [s.status for s in rows["steps"]]
        assert statuses == ["FAILED", "SKIPPED", "SKIPPED"]
        assert rows["steps"][0].error_type == "PERMANENT"

        job = system.job(job_id)
        assert job["error"]["step_index"] == 0
        assert job["result"] is None

    def test_failed_job_has_no_result_to_download(self, system: System, tmp_path: Path) -> None:
        bad = write_bytes(tmp_path / "bad.csv", b"a,b\n1,2,3\n")
        job_id = system.submit(bad.read_bytes(), [VALIDATE])
        system.drain()
        response = system.client.get(f"/jobs/{job_id}/result", headers={"X-API-Key": "key-a"})
        assert response.status_code == 409

    def test_failed_job_leaves_no_output_files(self, system: System, tmp_path: Path) -> None:
        bad = write_bytes(tmp_path / "bad.csv", b'a,b\n1,"open\n')
        system.submit(
            bad.read_bytes(), [VALIDATE, {"step": "convert", "params": {"output_format": "json"}}]
        )
        system.drain()
        outputs = [p for p in system.store.rglob("*") if p.is_file() and "/l1/" in p.as_posix()]
        assert outputs == []

    def test_type_mismatch_found_at_run_time_fails_the_job(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        # The chain is valid for CSV input; the stored file is changed to JSON after upload,
        # so the executor's own check must catch it.
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        db_session.execute(
            text(
                "UPDATE file_references SET content_type = 'application/json' "
                "WHERE id = (SELECT input_file_id FROM jobs WHERE id = :id)"
            ),
            {"id": job_id},
        )
        db_session.commit()
        system.drain()
        rows = job_rows(db_session, job_id)
        assert rows["job"].status == "FAILED"
        assert rows["steps"][0].error_type == "PERMANENT"


class TestLeaseLoss:
    def test_stale_worker_stops_and_leaves_no_output(
        self, system: System, db_session: Session, tmp_path: Path, monkeypatch
    ) -> None:
        """Another worker takes the job while this one is inside a step."""
        real_get_runner = executor.get_runner

        class TakeOverMidStep:
            def __init__(self, job_id: str) -> None:
                self.job_id = job_id
                self.real = real_get_runner("transform")

            @property
            def name(self) -> str:
                return "transform"

            def run(self, ctx):
                with system.sessions() as s:
                    s.execute(
                        text("UPDATE jobs SET lease_token = lease_token + 1 WHERE id = :id"),
                        {"id": self.job_id},
                    )
                    s.commit()
                return self.real.run(ctx)

        job_holder: dict[str, str] = {}

        def fake_get_runner(name: str):
            if name == "transform":
                return TakeOverMidStep(job_holder["id"])
            return real_get_runner(name)

        monkeypatch.setattr(executor, "get_runner", fake_get_runner)
        job_id = system.submit(
            csv_bytes(tmp_path),
            [VALIDATE, {"step": "transform", "params": {"select_columns": ["name"]}}],
        )
        job_holder["id"] = job_id
        system.drain()

        rows = job_rows(db_session, job_id)
        assert rows["job"].status == "PROCESSING"  # the stale worker did not finish it
        assert rows["steps"][1].status == "RUNNING"  # and did not record success either
        assert rows["steps"][1].output_file_id is None
        leaked = [p for p in system.store.rglob("*") if p.is_file() and "step1_transform" in p.name]
        assert leaked == []


class TestStatusAndDownloads:
    def test_status_of_a_queued_job(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(
            csv_bytes(tmp_path),
            [VALIDATE, {"step": "transform", "params": {"select_columns": ["name"]}}],
        )
        job = system.job(job_id)
        assert job["status"] == "PENDING"
        assert job["progress_percent"] == 0.0
        assert job["result"] is None
        assert job["current_step"] == "validate"
        assert [s["status"] for s in job["steps"]] == ["PENDING", "PENDING"]

    def test_status_after_completion(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.drain()
        job = system.job(job_id)
        assert job["status"] == "COMPLETED"
        assert job["progress_percent"] == 100.0
        assert job["completed_at"] is not None
        assert job["steps"][0]["result_meta"]["row_count"] == len(PEOPLE)
        assert job["result"]["download_url"] == f"/jobs/{job_id}/result"
        assert job["result"]["size"] == len(csv_bytes(tmp_path))

    def test_result_bytes_match_the_output(self, system: System, tmp_path: Path) -> None:
        data = csv_bytes(tmp_path)
        job_id = system.submit(data, [VALIDATE])
        system.drain()
        response = system.client.get(f"/jobs/{job_id}/result", headers={"X-API-Key": "key-a"})
        assert response.content == data
        assert response.headers["content-type"].startswith("text/csv")
        assert 'attachment; filename="in.csv"' in response.headers["content-disposition"]

    def test_result_before_completion_is_409(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        response = system.client.get(f"/jobs/{job_id}/result", headers={"X-API-Key": "key-a"})
        assert response.status_code == 409
        assert response.json()["error"]["details"]["status"] == "PENDING"

    def test_step_result_of_a_pending_step_is_409(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(
            csv_bytes(tmp_path),
            [VALIDATE, {"step": "transform", "params": {"select_columns": ["name"]}}],
        )
        response = system.client.get(
            f"/jobs/{job_id}/steps/1/result", headers={"X-API-Key": "key-a"}
        )
        assert response.status_code == 409

    def test_passthrough_step_has_no_output(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(
            csv_bytes(tmp_path),
            [VALIDATE, {"step": "transform", "params": {"select_columns": ["name"]}}],
        )
        system.drain()
        response = system.client.get(
            f"/jobs/{job_id}/steps/0/result", headers={"X-API-Key": "key-a"}
        )
        assert response.status_code == 404
        assert system.job(job_id)["steps"][0]["output_url"] is None

    def test_another_key_cannot_see_the_job(self, system: System, tmp_path: Path) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.drain()
        headers = {"X-API-Key": "key-b"}
        assert system.client.get(f"/jobs/{job_id}", headers=headers).status_code == 404
        assert system.client.get(f"/jobs/{job_id}/result", headers=headers).status_code == 404
        assert (
            system.client.get(f"/jobs/{job_id}/steps/0/result", headers=headers).status_code == 404
        )

    def test_unknown_job_is_404(self, system: System) -> None:
        response = system.client.get(
            "/jobs/00000000-0000-0000-0000-000000000000", headers={"X-API-Key": "key-a"}
        )
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "not_found"

    def test_deleted_file_is_410(self, system: System, db_session: Session, tmp_path: Path) -> None:
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE])
        system.drain()
        db_session.execute(
            text(
                "UPDATE file_references SET deleted_at = now() WHERE id = "
                "(SELECT input_file_id FROM jobs WHERE id = :id)"
            ),
            {"id": job_id},
        )
        db_session.commit()
        response = system.client.get(f"/jobs/{job_id}/result", headers={"X-API-Key": "key-a"})
        assert response.status_code == 410
