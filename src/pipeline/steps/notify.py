"""Step `notify`: tell the client that the job is complete, by a signed webhook.

It is a passthrough step: it writes no file and reads the job's current file to describe it.
Its outcomes:
  2xx                         COMPLETED, with the status code in its metadata
  transient (5xx, timeout...) retried by the executor, with backoff, up to the step's attempts
  permanent (4xx, bad URL)    not retried
When it finally fails, the executor marks the step FAILED and the job COMPLETED anyway: the data
was processed correctly, and only the notification is missing. The failure is visible in the
status API.
"""

from dataclasses import dataclass
from typing import Self
from urllib.parse import urlsplit

from pipeline.config import Settings
from pipeline.domain.errors import PermanentStepError
from pipeline.domain.pipeline_spec import NotifyParams
from pipeline.steps.base import StepContext, StepResult, StepRunner
from pipeline.storage.local import sha256_file
from pipeline.webhooks import payload as webhook_payload
from pipeline.webhooks.client import post_webhook
from pipeline.webhooks.signing import sign
from pipeline.webhooks.ssrf import check_webhook_url


@dataclass(frozen=True)
class WebhookConfig:
    secret: str
    timeout_seconds: float
    allow_private: bool
    allow_http: bool
    public_base_url: str

    @classmethod
    def from_settings(cls, settings: Settings) -> "WebhookConfig":
        return cls(
            secret=settings.webhook_secret,
            timeout_seconds=float(settings.webhook_timeout_seconds),
            allow_private=settings.webhook_allow_private,
            allow_http=settings.webhook_allow_http,
            public_base_url=settings.public_base_url,
        )


class NotifyRunner(StepRunner[NotifyParams]):
    name = "notify"
    failure_fails_job = False  # the data is fine; only the notification is missing
    max_attempts_setting = "retry_max_attempts_notify"

    def __init__(self, config: WebhookConfig) -> None:
        self._config = config

    @classmethod
    def from_settings(cls, settings: Settings) -> Self:
        return cls(WebhookConfig.from_settings(settings))

    def run(self, ctx: StepContext[NotifyParams]) -> StepResult:
        config = self._config
        url = str(ctx.params.webhook_url)
        if ctx.job_id is None:
            raise PermanentStepError("notify needs the job it reports on")

        check_webhook_url(url, allow_http=config.allow_http, allow_private=config.allow_private)

        size = ctx.input_path.stat().st_size
        body = webhook_payload.encode(
            webhook_payload.build_payload(
                job_id=ctx.job_id,
                size=size,
                sha256=sha256_file(ctx.input_path),
                content_type=ctx.input_type.mime_type,
                public_base_url=config.public_base_url,
            )
        )
        headers = {
            "Content-Type": "application/json",
            "X-Event-Id": webhook_payload.event_id(ctx.job_id),
            "X-Signature": sign(config.secret, body),
        }
        status = post_webhook(url, body, headers, config.timeout_seconds)
        return StepResult(
            output=None,
            output_type=None,
            meta={"status_code": status, "host": urlsplit(url).hostname},
        )
