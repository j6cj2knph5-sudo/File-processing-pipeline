"""POST /jobs end to end, through the real app, database and storage."""

import errno
import hashlib
import json
from collections.abc import Callable
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.orm import Session

from factories import make_csv, sample_rows
from pipeline.api.app import create_app
from pipeline.api.deps import hash_api_key
from pipeline.config import Settings

STEPS = [
    {"step": "validate", "params": {"expected_type": "csv"}},
    {"step": "transform", "params": {"select_columns": ["name", "email"]}},
    {"step": "convert", "params": {"output_format": "json"}},
    {"step": "compress", "params": {"algorithm": "gzip"}},
    {"step": "notify", "params": {"webhook_url": "https://example.com/hook"}},
]
NOTIFY = {"step": "notify", "params": {"webhook_url": "https://example.com/hook"}}
VALIDATE_CSV = {"step": "validate", "params": {"expected_type": "csv"}}


def pipeline_body(steps: list[dict]) -> str:
    return json.dumps({"pipeline": steps})


VALIDATE_CSV_PIPELINE = pipeline_body([VALIDATE_CSV])
UNKNOWN_STEP = pipeline_body([{"step": "explode", "params": {}}])
UNKNOWN_PARAM = pipeline_body([{"step": "validate", "params": {"expected_type": "csv", "x": 1}}])
EMPTY_PIPELINE = pipeline_body([])
NOTIFY_FIRST = pipeline_body([NOTIFY, VALIDATE_CSV])
CONVERT_CSV_TO_CSV = pipeline_body([{"step": "convert", "params": {"output_format": "csv"}}])
VALIDATE_JSON = pipeline_body([{"step": "validate", "params": {"expected_type": "json"}}])


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "store"


@pytest.fixture
def make_client(database_url: str, store: Path) -> Callable[..., TestClient]:
    clients: list[TestClient] = []

    def build(**overrides) -> TestClient:
        settings = Settings(
            database_url=database_url,
            storage_root=store,
            api_keys="key-a,key-b",
            **overrides,
        )
        client = TestClient(create_app(settings))
        clients.append(client)
        return client

    yield build
    for client in clients:
        client.close()


@pytest.fixture
def client(make_client) -> TestClient:
    return make_client()


def post(
    client: TestClient,
    *,
    body: bytes,
    pipeline: str,
    name: str = "in.csv",
    key: str | None = "key-a",
    idempotency_key: str | None = None,
):
    headers = {}
    if key is not None:
        headers["X-API-Key"] = key
    if idempotency_key is not None:
        headers["Idempotency-Key"] = idempotency_key
    return client.post(
        "/jobs",
        headers=headers,
        data={"pipeline": pipeline},
        files={"file": (name, body, "text/csv")},
    )


def stored_files(store: Path) -> list[Path]:
    if not store.exists():
        return []
    return sorted(p for p in store.rglob("*") if p.is_file())


def counts(session: Session) -> tuple[int, int, int]:
    session.expire_all()
    return tuple(
        session.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()
        for table in ("jobs", "job_steps", "file_references")
    )


def csv_bytes(tmp_path: Path, rows: int = 20) -> bytes:
    return make_csv(tmp_path / "source.csv", sample_rows(rows)).read_bytes()


class TestAccepted:
    def test_valid_upload_returns_202_and_stores_everything(
        self, client, db_session: Session, store: Path, tmp_path: Path
    ) -> None:
        data = csv_bytes(tmp_path)

        response = post(client, body=data, pipeline=pipeline_body(STEPS))

        assert response.status_code == 202
        payload = response.json()
        job_id = payload["job_id"]
        assert payload["status"] == "PENDING"
        assert payload["links"] == {"self": f"/jobs/{job_id}", "result": f"/jobs/{job_id}/result"}

        job = db_session.execute(
            text("SELECT status, api_key_id, current_step_index FROM jobs WHERE id = :id"),
            {"id": job_id},
        ).one()
        assert job.status == "PENDING"
        assert job.current_step_index == 0
        assert job.api_key_id == hash_api_key("key-a")
        assert "key-a" not in job.api_key_id

        steps = db_session.execute(
            text(
                "SELECT step_index, type, status, max_attempts FROM job_steps "
                "WHERE job_id = :id ORDER BY step_index"
            ),
            {"id": job_id},
        ).all()
        assert [s.type for s in steps] == ["validate", "transform", "convert", "compress", "notify"]
        assert all(s.status == "PENDING" for s in steps)
        assert [s.max_attempts for s in steps] == [2, 2, 2, 2, 5]

    def test_stored_file_matches_the_upload_byte_for_byte(
        self, client, db_session: Session, store: Path, tmp_path: Path
    ) -> None:
        data = csv_bytes(tmp_path)
        job_id = post(client, body=data, pipeline=pipeline_body(STEPS)).json()["job_id"]

        row = db_session.execute(
            text(
                "SELECT f.storage_path, f.sha256, f.size, f.kind, f.content_type "
                "FROM jobs j JOIN file_references f ON f.id = j.input_file_id WHERE j.id = :id"
            ),
            {"id": job_id},
        ).one()
        assert row.kind == "INPUT"
        assert row.content_type == "text/csv"
        assert row.sha256 == hashlib.sha256(data).hexdigest()
        assert row.size == len(data)
        on_disk = store / row.storage_path
        assert on_disk.read_bytes() == data

    def test_original_filename_is_sanitised(
        self, client, db_session: Session, store: Path, tmp_path: Path
    ) -> None:
        job_id = post(
            client,
            body=csv_bytes(tmp_path),
            pipeline=pipeline_body([VALIDATE_CSV]),
            name="../../etc/my report.csv",
        ).json()["job_id"]
        path = db_session.execute(
            text(
                "SELECT f.storage_path, f.original_filename FROM jobs j "
                "JOIN file_references f ON f.id = j.input_file_id WHERE j.id = :id"
            ),
            {"id": job_id},
        ).one()
        assert path.original_filename == "my_report.csv"
        assert path.storage_path == f"jobs/{job_id}/input/my_report.csv"
        assert all(p.is_relative_to(store) for p in stored_files(store))

    def test_json_upload_is_detected_by_content_not_name(
        self, client, db_session: Session, tmp_path: Path
    ) -> None:
        body = json.dumps([{"name": "bob", "email": "b@x.com"}]).encode()
        steps = [{"step": "validate", "params": {"expected_type": "json"}}]
        response = post(client, body=body, pipeline=pipeline_body(steps), name="data.txt")
        assert response.status_code == 202

    def test_larger_upload_is_streamed_and_hashed(
        self, client, db_session: Session, store: Path, tmp_path: Path
    ) -> None:
        data = csv_bytes(tmp_path, rows=80_000)
        assert len(data) > 2 * 1024 * 1024  # spans several 1 MiB chunks
        response = post(client, body=data, pipeline=pipeline_body([VALIDATE_CSV]))
        assert response.status_code == 202
        assert counts(db_session) == (1, 1, 1)

    def test_retry_override_is_stored_per_step(
        self, client, db_session: Session, tmp_path: Path
    ) -> None:
        steps = [{**VALIDATE_CSV, "retry": {"max_attempts": 7}}]
        job_id = post(client, body=csv_bytes(tmp_path), pipeline=pipeline_body(steps)).json()[
            "job_id"
        ]
        attempts = db_session.execute(
            text("SELECT max_attempts FROM job_steps WHERE job_id = :id"), {"id": job_id}
        ).scalar_one()
        assert attempts == 7


class TestRejected:
    @pytest.mark.parametrize(
        ("label", "pipeline", "body", "status", "code"),
        [
            ("invalid JSON", "{not json", "csv", 422, "invalid_request"),
            ("unknown step", UNKNOWN_STEP, "csv", 422, "invalid_request"),
            ("unknown param", UNKNOWN_PARAM, "csv", 422, "invalid_request"),
            ("empty pipeline", EMPTY_PIPELINE, "csv", 422, "invalid_request"),
            ("notify not last", NOTIFY_FIRST, "csv", 422, "invalid_request"),
            ("convert to same format", CONVERT_CSV_TO_CSV, "csv", 422, "invalid_request"),
            ("validate expects json", VALIDATE_JSON, "csv", 422, "invalid_request"),
            ("unsupported content", VALIDATE_CSV_PIPELINE, "pdf", 415, "unsupported_media_type"),
            ("empty file", VALIDATE_CSV_PIPELINE, "empty", 415, "unsupported_media_type"),
        ],
    )
    def test_bad_request_is_refused_and_leaves_nothing_behind(
        self, label, pipeline, body, status, code, client, db_session, store, tmp_path
    ) -> None:
        data = {
            "csv": csv_bytes(tmp_path),
            "pdf": b"%PDF-1.7\n" + b"\x00" * 200,
            "empty": b"",
        }[body]

        response = post(client, body=data, pipeline=pipeline)

        assert response.status_code == status, label
        assert response.json()["error"]["code"] == code
        assert counts(db_session) == (0, 0, 0)
        assert stored_files(store) == []

    def test_incompatible_step_reports_its_index(self, client, tmp_path) -> None:
        steps = [VALIDATE_CSV, {"step": "compress", "params": {"algorithm": "gzip"}},
                 {"step": "transform", "params": {"select_columns": ["name"]}}]  # fmt: skip
        response = post(client, body=csv_bytes(tmp_path), pipeline=pipeline_body(steps))
        assert response.status_code == 422
        assert response.json()["error"]["details"]["step_index"] == 2

    def test_pipeline_errors_name_the_problem(self, client, tmp_path) -> None:
        response = post(
            client,
            body=csv_bytes(tmp_path),
            pipeline=pipeline_body([{"step": "explode", "params": {}}]),
        )
        errors = response.json()["error"]["details"]["errors"]
        assert any("explode" in str(e) or "step" in str(e) for e in errors)

    def test_missing_file_field_is_a_422_in_our_error_shape(self, client) -> None:
        response = client.post(
            "/jobs", headers={"X-API-Key": "key-a"}, data={"pipeline": pipeline_body(STEPS)}
        )
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "invalid_request"


class TestAuthentication:
    def test_missing_key_is_401(self, client, db_session, tmp_path) -> None:
        response = post(client, body=csv_bytes(tmp_path), pipeline=pipeline_body(STEPS), key=None)
        assert response.status_code == 401
        assert response.json()["error"]["code"] == "unauthorized"
        assert counts(db_session) == (0, 0, 0)

    def test_wrong_key_is_401_and_the_key_is_not_echoed(self, client, tmp_path) -> None:
        response = post(
            client, body=csv_bytes(tmp_path), pipeline=pipeline_body(STEPS), key="guessed-key"
        )
        assert response.status_code == 401
        assert "guessed-key" not in response.text

    def test_either_configured_key_works(self, client, tmp_path) -> None:
        assert (
            post(
                client,
                body=csv_bytes(tmp_path),
                pipeline=pipeline_body([VALIDATE_CSV]),
                key="key-b",
            ).status_code
            == 202
        )


class TestSizeLimit:
    def test_file_over_the_limit_is_413_and_leaves_no_file(
        self, make_client, db_session, store, tmp_path
    ) -> None:
        client = make_client(max_upload_bytes=1000)
        response = post(
            client, body=csv_bytes(tmp_path, rows=500), pipeline=pipeline_body([VALIDATE_CSV])
        )
        assert response.status_code == 413
        assert response.json()["error"]["details"] == {"limit_bytes": 1000}
        assert counts(db_session) == (0, 0, 0)
        assert stored_files(store) == []

    def test_declared_size_far_over_the_limit_is_refused_early(
        self, make_client, db_session, store
    ) -> None:
        client = make_client(max_upload_bytes=1000)
        response = post(
            client, body=b"a" * (3 * 1024 * 1024), pipeline=pipeline_body([VALIDATE_CSV])
        )
        assert response.status_code == 413
        assert stored_files(store) == []

    def test_file_exactly_at_the_limit_is_accepted(self, make_client, tmp_path) -> None:
        data = b"a,b\n1,2\n"
        client = make_client(max_upload_bytes=len(data))
        assert post(client, body=data, pipeline=pipeline_body([VALIDATE_CSV])).status_code == 202


class TestIdempotency:
    def test_same_key_and_same_request_returns_the_same_job(
        self, client, db_session, store, tmp_path
    ) -> None:
        data = csv_bytes(tmp_path)
        first = post(client, body=data, pipeline=pipeline_body(STEPS), idempotency_key="order-1")
        second = post(client, body=data, pipeline=pipeline_body(STEPS), idempotency_key="order-1")

        assert first.status_code == 202
        assert second.status_code == 200
        assert second.json()["job_id"] == first.json()["job_id"]
        assert counts(db_session) == (1, 5, 1)
        assert len(stored_files(store)) == 1  # the replay's upload was discarded

    def test_same_key_with_a_different_pipeline_is_409(self, client, tmp_path) -> None:
        data = csv_bytes(tmp_path)
        post(client, body=data, pipeline=pipeline_body(STEPS), idempotency_key="order-2")
        response = post(
            client, body=data, pipeline=pipeline_body([VALIDATE_CSV]), idempotency_key="order-2"
        )
        assert response.status_code == 409
        assert response.json()["error"]["code"] == "conflict"

    def test_same_key_with_a_different_file_is_409(self, client, tmp_path) -> None:
        post(
            client, body=csv_bytes(tmp_path, 5), pipeline=pipeline_body(STEPS), idempotency_key="k3"
        )
        response = post(
            client, body=csv_bytes(tmp_path, 6), pipeline=pipeline_body(STEPS), idempotency_key="k3"
        )
        assert response.status_code == 409

    def test_different_api_keys_may_reuse_the_same_idempotency_key(
        self, client, db_session, tmp_path
    ) -> None:
        data = csv_bytes(tmp_path)
        a = post(
            client,
            body=data,
            pipeline=pipeline_body([VALIDATE_CSV]),
            key="key-a",
            idempotency_key="shared",
        )
        b = post(
            client,
            body=data,
            pipeline=pipeline_body([VALIDATE_CSV]),
            key="key-b",
            idempotency_key="shared",
        )
        assert a.status_code == b.status_code == 202
        assert a.json()["job_id"] != b.json()["job_id"]

    def test_requests_without_a_key_never_replay(self, client, db_session, tmp_path) -> None:
        data = csv_bytes(tmp_path)
        a = post(client, body=data, pipeline=pipeline_body([VALIDATE_CSV]))
        b = post(client, body=data, pipeline=pipeline_body([VALIDATE_CSV]))
        assert a.json()["job_id"] != b.json()["job_id"]
        assert counts(db_session) == (2, 2, 2)

    @pytest.mark.parametrize("bad", ["", "x" * 129])
    def test_bad_idempotency_key_is_422(self, client, tmp_path, bad) -> None:
        response = post(
            client,
            body=csv_bytes(tmp_path),
            pipeline=pipeline_body([VALIDATE_CSV]),
            idempotency_key=bad,
        )
        assert response.status_code == 422


class TestHealthAndRequestIds:
    def test_healthz_reports_database_ok(self, client) -> None:
        response = client.get("/healthz")
        assert response.status_code == 200
        assert response.json() == {"status": "ok", "database": "ok"}

    def test_request_id_is_echoed(self, client) -> None:
        response = client.get("/healthz", headers={"X-Request-Id": "req-123_abc.7"})
        assert response.headers["X-Request-Id"] == "req-123_abc.7"

    def test_unsafe_request_id_is_replaced(self, client) -> None:
        response = client.get("/healthz", headers={"X-Request-Id": "evil\nid"})
        assert response.headers["X-Request-Id"] != "evil\nid"
        assert len(response.headers["X-Request-Id"]) == 32

    def test_error_body_has_one_shape(self, client) -> None:
        body = client.post("/jobs", headers={"X-API-Key": "nope"}).json()
        assert set(body) == {"error"}
        assert set(body["error"]) == {"code", "message", "details"}


class TestDiskFull:
    def test_disk_full_during_upload_is_507_and_creates_no_job(
        self, client, db_session, tmp_path, monkeypatch
    ) -> None:
        def no_space(*_args, **_kwargs):
            raise OSError(errno.ENOSPC, "No space left on device")

        monkeypatch.setattr("pipeline.api.routes.jobs.store_upload", no_space)
        before = counts(db_session)
        response = post(client, body=csv_bytes(tmp_path), pipeline=VALIDATE_CSV_PIPELINE)

        assert response.status_code == 507
        assert response.json()["error"]["code"] == "insufficient_storage"
        assert counts(db_session) == before

    def test_other_storage_errors_are_not_reported_as_disk_full(
        self, client, tmp_path, monkeypatch
    ) -> None:
        def denied(*_args, **_kwargs):
            raise PermissionError(errno.EACCES, "Permission denied")

        monkeypatch.setattr("pipeline.api.routes.jobs.store_upload", denied)
        with pytest.raises(PermissionError):  # the TestClient re-raises what became a 500
            post(client, body=csv_bytes(tmp_path), pipeline=VALIDATE_CSV_PIPELINE)
