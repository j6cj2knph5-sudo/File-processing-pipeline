"""Application settings, read from environment variables (see `.env.example`)."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field, PositiveInt, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", case_sensitive=False, extra="ignore")

    # --- infrastructure
    database_url: str = "postgresql+psycopg://pipeline:pipeline@localhost:5432/pipeline"
    storage_root: Path = Path("data")
    log_level: str = "INFO"

    # --- API
    api_keys: str = "dev-key"  # comma-separated
    max_upload_bytes: PositiveInt = 100 * 1024 * 1024
    max_pipeline_steps: PositiveInt = 10

    # --- retention and cleanup
    retention_hours: PositiveInt = 24
    orphan_grace_hours: PositiveInt = 2
    cleaner_interval_seconds: PositiveInt = 300

    # --- retries
    retry_max_attempts_default: PositiveInt = 2
    retry_max_attempts_notify: PositiveInt = 5
    retry_backoff_base_seconds: PositiveInt = 2
    retry_backoff_max_seconds: PositiveInt = 60

    # --- worker, heartbeat, recovery
    worker_poll_interval_seconds: float = Field(default=1.0, gt=0)
    heartbeat_interval_seconds: PositiveInt = 10
    heartbeat_timeout_seconds: PositiveInt = 60
    stall_timeout_seconds: PositiveInt = 120
    step_timeout_seconds: PositiveInt = 900
    max_recoveries: PositiveInt = 3
    reaper_interval_seconds: PositiveInt = 30

    # --- progress
    progress_min_interval_seconds: float = Field(default=2.0, ge=0)

    # --- webhooks
    webhook_secret: str = "dev-webhook-secret-change-me"
    webhook_timeout_seconds: PositiveInt = 5
    webhook_allow_private: bool = False  # local testing only
    webhook_allow_http: bool = False  # local testing only
    public_base_url: str = (
        ""  # prefix for result links in webhook payloads, e.g. https://api.example
    )

    # --- limits for archives and JSON
    max_decompressed_bytes: PositiveInt = 500 * 1024 * 1024
    max_compression_ratio: PositiveInt = 100
    max_json_columns: PositiveInt = 1000

    @property
    def api_key_list(self) -> list[str]:
        return [key.strip() for key in self.api_keys.split(",") if key.strip()]

    @model_validator(mode="after")
    def _check_consistency(self) -> "Settings":
        if not self.api_key_list:
            raise ValueError("API_KEYS must contain at least one key")
        if self.heartbeat_timeout_seconds <= self.heartbeat_interval_seconds:
            raise ValueError("HEARTBEAT_TIMEOUT_SECONDS must exceed HEARTBEAT_INTERVAL_SECONDS")
        if self.stall_timeout_seconds <= self.heartbeat_interval_seconds:
            raise ValueError("STALL_TIMEOUT_SECONDS must exceed HEARTBEAT_INTERVAL_SECONDS")
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()
