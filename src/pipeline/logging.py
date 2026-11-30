"""Structured JSON logging with job context.

Log events by name with key/values, never prose:  `log.info("step.started", step_type="convert")`.
Context (job_id, step_index, ...) is attached with `job_context(...)` and appears on every line
logged inside the `with` block, including from helper functions that know nothing about jobs.
"""

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import structlog
from structlog.contextvars import bound_contextvars
from structlog.typing import EventDict, Processor, WrappedLogger


def configure_logging(level: str = "INFO", service: str = "app") -> None:
    """Configure structlog to print one JSON object per line to stdout."""

    def add_service(_logger: WrappedLogger, _method: str, event_dict: EventDict) -> EventDict:
        event_dict.setdefault("service", service)
        return event_dict

    processors: list[Processor] = [
        structlog.contextvars.merge_contextvars,
        add_service,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.format_exc_info,
        structlog.processors.JSONRenderer(),
    ]
    structlog.configure(
        processors=processors,
        wrapper_class=structlog.make_filtering_bound_logger(logging.getLevelName(level.upper())),
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=False,
    )


def get_logger(name: str | None = None) -> Any:
    return structlog.get_logger(name)


@contextmanager
def job_context(**fields: Any) -> Iterator[None]:
    """Attach fields (job_id, step_index, lease_token, ...) to all logs inside the block."""
    with bound_contextvars(**fields):
        yield
