import json
import threading

import pytest

from pipeline.logging import configure_logging, get_logger, job_context


def lines(capsys: pytest.CaptureFixture[str]) -> list[dict]:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]


def test_emits_one_json_object_per_event(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO", service="worker")
    get_logger().info("job.claimed", worker_id="w1")

    (entry,) = lines(capsys)
    assert entry["event"] == "job.claimed"
    assert entry["worker_id"] == "w1"
    assert entry["service"] == "worker"
    assert entry["level"] == "info"
    assert entry["timestamp"].endswith("Z")


def test_job_context_is_attached_inside_the_block_only(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO")
    log = get_logger()
    with job_context(job_id="j-1", step_index=2):
        log.info("step.started")
    log.info("after")

    inside, outside = lines(capsys)
    assert inside["job_id"] == "j-1"
    assert inside["step_index"] == 2
    assert "job_id" not in outside


def test_context_can_be_nested(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")
    with job_context(job_id="j-1"), job_context(step_index=0):
        get_logger().info("x")
    (entry,) = lines(capsys)
    assert entry["job_id"] == "j-1"
    assert entry["step_index"] == 0


def test_level_filters_lower_severity(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("WARNING")
    log = get_logger()
    log.info("hidden")
    log.warning("shown")
    assert [e["event"] for e in lines(capsys)] == ["shown"]


def test_exceptions_are_rendered_as_a_field(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")
    try:
        raise ValueError("boom")
    except ValueError:
        get_logger().exception("step.failed")
    (entry,) = lines(capsys)
    assert "ValueError: boom" in entry["exception"]


def test_context_does_not_leak_into_other_threads(capsys: pytest.CaptureFixture[str]) -> None:
    """A new thread starts with an empty context: heartbeat threads must bind their own."""
    configure_logging("INFO")
    with job_context(job_id="j-1"):
        thread = threading.Thread(target=lambda: get_logger().info("from.thread"))
        thread.start()
        thread.join()
    (entry,) = lines(capsys)
    assert "job_id" not in entry
