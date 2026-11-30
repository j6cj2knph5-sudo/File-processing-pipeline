import pytest
from pydantic import ValidationError

from pipeline.config import Settings


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in Settings.model_fields:
        monkeypatch.delenv(name.upper(), raising=False)


def test_defaults_match_the_plan() -> None:
    s = Settings()
    assert s.max_upload_bytes == 104_857_600
    assert s.retention_hours == 24
    assert s.retry_max_attempts_default == 2
    assert s.retry_max_attempts_notify == 5
    assert s.heartbeat_interval_seconds < s.heartbeat_timeout_seconds
    assert s.webhook_allow_private is False
    assert s.webhook_allow_http is False


def test_environment_overrides_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RETENTION_HOURS", "48")
    monkeypatch.setenv("WEBHOOK_ALLOW_PRIVATE", "true")
    s = Settings()
    assert s.retention_hours == 48
    assert s.webhook_allow_private is True


def test_api_keys_are_split_and_trimmed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("API_KEYS", " key-a, key-b ,,")
    assert Settings().api_key_list == ["key-a", "key-b"]


def test_empty_api_keys_are_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("API_KEYS", " , ")
    with pytest.raises(ValidationError):
        Settings()


def test_heartbeat_timeout_must_exceed_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HEARTBEAT_INTERVAL_SECONDS", "30")
    monkeypatch.setenv("HEARTBEAT_TIMEOUT_SECONDS", "30")
    with pytest.raises(ValidationError, match="HEARTBEAT_TIMEOUT"):
        Settings()


def test_non_positive_values_are_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MAX_UPLOAD_BYTES", "0")
    with pytest.raises(ValidationError):
        Settings()


def test_unrelated_variables_are_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SOMETHING_ELSE", "x")
    Settings()
