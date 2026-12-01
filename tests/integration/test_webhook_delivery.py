"""T13: the notify step, end to end: a real HTTP receiver, real signatures, real retries."""

import hashlib
import json
import socket
from pathlib import Path

import pytest
from pytest_httpserver import HTTPServer
from sqlalchemy import text
from sqlalchemy.orm import Session

from factories import make_csv
from pipeline.config import get_settings
from pipeline.webhooks.signing import verify
from pipeline_system import System

SECRET = "test-secret"
VALIDATE = {"step": "validate", "params": {"expected_type": "csv"}}
FAILING_TRANSFORM = {
    "step": "transform",
    "params": {"filter": [{"column": "age", "op": "gt", "value": 1}]},
}
PEOPLE = [["bob", "b@x.com", 30], ["ann", "a@x.com", 25]]


@pytest.fixture(autouse=True)
def webhook_config(monkeypatch: pytest.MonkeyPatch):
    """Local receivers are allowed for these tests only. The settings cache is reset around them."""

    def configure(allow_private: bool = True, allow_http: bool = True) -> None:
        monkeypatch.setenv("WEBHOOK_SECRET", SECRET)
        monkeypatch.setenv("WEBHOOK_TIMEOUT_SECONDS", "2")
        monkeypatch.setenv("WEBHOOK_ALLOW_PRIVATE", "true" if allow_private else "false")
        monkeypatch.setenv("WEBHOOK_ALLOW_HTTP", "true" if allow_http else "false")
        get_settings.cache_clear()

    configure()
    yield configure
    get_settings.cache_clear()


def csv_bytes(tmp_path: Path) -> bytes:
    return make_csv(tmp_path / "source.csv", PEOPLE).read_bytes()


def notify(url: str, **extra) -> dict:
    return {"step": "notify", "params": {"webhook_url": url}, **extra}


def make_due(db_session: Session, job_id: str) -> None:
    db_session.execute(
        text("UPDATE jobs SET available_at = now() - interval '1 second' WHERE id = :id"),
        {"id": job_id},
    )
    db_session.commit()


def notify_step(db_session: Session, job_id: str):
    db_session.expire_all()
    return db_session.execute(
        text(
            "SELECT status, attempt, error_type, error_message, result_meta, output_file_id "
            "FROM job_steps WHERE job_id = :id AND type = 'notify'"
        ),
        {"id": job_id},
    ).one()


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestDelivery:
    def test_the_receiver_gets_one_signed_event_describing_the_result(
        self, system: System, db_session: Session, tmp_path: Path, httpserver: HTTPServer
    ) -> None:
        httpserver.expect_request("/hook", method="POST").respond_with_data("", status=200)
        url = httpserver.url_for("/hook")
        job_id = system.submit(
            csv_bytes(tmp_path),
            [VALIDATE, {"step": "transform", "params": {"select_columns": ["name"]}},
             {"step": "convert", "params": {"output_format": "json"}}, notify(url)],
        )  # fmt: skip
        system.drain()

        assert system.job(job_id)["status"] == "COMPLETED"
        step = notify_step(db_session, job_id)
        assert (step.status, step.result_meta["status_code"], step.output_file_id) == (
            "COMPLETED",
            200,
            None,
        )

        ((request, _response),) = httpserver.log
        body = request.get_data()
        assert verify(SECRET, body, request.headers["X-Signature"])
        assert request.headers["X-Event-Id"] == f"{job_id}:completed"
        event = json.loads(body)
        assert event["status"] == "COMPLETED"
        assert event["result_url"] == f"/jobs/{job_id}/result"

        delivered = system.client.get(
            f"/jobs/{job_id}/result", headers={"X-API-Key": "key-a"}
        ).content
        assert event["result"]["size"] == len(delivered)
        assert event["result"]["sha256"] == hashlib.sha256(delivered).hexdigest()
        assert event["result"]["content_type"] == "application/json"

    def test_a_validate_only_job_reports_its_input_file(
        self, system: System, tmp_path: Path, httpserver: HTTPServer
    ) -> None:
        httpserver.expect_request("/hook", method="POST").respond_with_data("", status=204)
        data = csv_bytes(tmp_path)
        job_id = system.submit(data, [VALIDATE, notify(httpserver.url_for("/hook"))])
        system.drain()

        ((request, _),) = httpserver.log
        event = json.loads(request.get_data())
        assert event["result"]["size"] == len(data)
        assert event["result"]["content_type"] == "text/csv"
        assert system.job(job_id)["status"] == "COMPLETED"


class TestRetries:
    def test_a_server_error_is_retried_with_the_same_event_id(
        self, system: System, db_session: Session, tmp_path: Path, httpserver: HTTPServer
    ) -> None:
        httpserver.expect_ordered_request("/hook", method="POST").respond_with_data("", status=503)
        httpserver.expect_ordered_request("/hook", method="POST").respond_with_data("", status=200)
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, notify(httpserver.url_for("/hook"))])

        system.work()
        step = notify_step(db_session, job_id)
        assert (step.status, step.attempt, step.error_type) == ("PENDING", 1, "TRANSIENT")
        make_due(db_session, job_id)
        system.drain()

        step = notify_step(db_session, job_id)
        assert (step.status, step.attempt) == ("COMPLETED", 2)
        first, second = (request for request, _ in httpserver.log)
        assert (
            first.headers["X-Event-Id"] == second.headers["X-Event-Id"]
        )  # the receiver's dedupe key

    def test_a_client_error_is_not_retried_and_the_job_still_completes(
        self, system: System, db_session: Session, tmp_path: Path, httpserver: HTTPServer
    ) -> None:
        httpserver.expect_request("/hook", method="POST").respond_with_data("", status=400)
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, notify(httpserver.url_for("/hook"))])
        system.drain()

        step = notify_step(db_session, job_id)
        assert (step.status, step.attempt, step.error_type) == ("FAILED", 1, "PERMANENT")
        assert "400" in step.error_message
        assert len(httpserver.log) == 1
        assert system.job(job_id)["status"] == "COMPLETED"
        assert (
            system.client.get(f"/jobs/{job_id}/result", headers={"X-API-Key": "key-a"}).status_code
            == 200
        )

    def test_running_out_of_attempts_completes_the_job_with_a_failed_notification(
        self, system: System, db_session: Session, tmp_path: Path, httpserver: HTTPServer
    ) -> None:
        httpserver.expect_request("/hook", method="POST").respond_with_data("", status=503)
        job_id = system.submit(
            csv_bytes(tmp_path),
            [VALIDATE, notify(httpserver.url_for("/hook"), retry={"max_attempts": 2})],
        )
        system.work()
        make_due(db_session, job_id)
        system.drain()

        step = notify_step(db_session, job_id)
        assert (step.status, step.attempt) == ("FAILED", 2)
        assert step.error_message == "gave up after 2 attempts: webhook answered 503"
        assert len(httpserver.log) == 2
        job = system.job(job_id)
        assert job["status"] == "COMPLETED"  # the data is fine; only the notification is missing
        assert job["error"] is None
        assert [s["status"] for s in job["steps"]] == ["COMPLETED", "FAILED"]

    def test_an_unreachable_receiver_is_retried_then_given_up(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        url = f"http://127.0.0.1:{free_port()}/hook"  # nothing listens here
        job_id = system.submit(
            csv_bytes(tmp_path), [VALIDATE, notify(url, retry={"max_attempts": 1})]
        )
        system.drain()

        step = notify_step(db_session, job_id)
        assert (step.status, step.error_type) == ("FAILED", "TRANSIENT")
        assert "unreachable" in step.error_message
        assert system.job(job_id)["status"] == "COMPLETED"


class TestSafety:
    def test_a_private_address_is_refused_without_sending_anything(
        self,
        system: System,
        db_session: Session,
        tmp_path: Path,
        httpserver: HTTPServer,
        webhook_config,
    ) -> None:
        webhook_config(allow_private=False)
        httpserver.expect_request("/hook", method="POST").respond_with_data("", status=200)
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, notify(httpserver.url_for("/hook"))])
        system.drain()

        step = notify_step(db_session, job_id)
        assert (step.status, step.error_type) == ("FAILED", "PERMANENT")
        assert "private or reserved" in step.error_message
        assert httpserver.log == []  # the request was never made
        assert system.job(job_id)["status"] == "COMPLETED"

    def test_plain_http_is_refused_unless_allowed(
        self,
        system: System,
        db_session: Session,
        tmp_path: Path,
        httpserver: HTTPServer,
        webhook_config,
    ) -> None:
        webhook_config(allow_http=False)
        httpserver.expect_request("/hook", method="POST").respond_with_data("", status=200)
        job_id = system.submit(csv_bytes(tmp_path), [VALIDATE, notify(httpserver.url_for("/hook"))])
        system.drain()

        assert "https" in notify_step(db_session, job_id).error_message
        assert httpserver.log == []

    def test_a_chain_that_failed_earlier_never_notifies(
        self, system: System, db_session: Session, tmp_path: Path, httpserver: HTTPServer
    ) -> None:
        httpserver.expect_request("/hook", method="POST").respond_with_data("", status=200)
        bad = b"name,age\nbob,30\nann,thirty\n"
        job_id = system.submit(
            bad,
            [
                VALIDATE,
                FAILING_TRANSFORM,
                notify(httpserver.url_for("/hook")),
            ],
        )  # fmt: skip
        system.drain()

        assert system.job(job_id)["status"] == "FAILED"
        assert [s["status"] for s in system.job(job_id)["steps"]] == [
            "COMPLETED",
            "FAILED",
            "SKIPPED",
        ]
        assert httpserver.log == []


class TestPlacement:
    def test_notify_must_be_last_and_only_once(self, system: System, tmp_path: Path) -> None:
        response = system.client.post(
            "/jobs",
            headers={"X-API-Key": "key-a"},
            data={"pipeline": json.dumps({"pipeline": [notify("https://h.example/x"), VALIDATE]})},
            files={"file": ("in.csv", csv_bytes(tmp_path), "text/csv")},
        )
        assert response.status_code == 422
