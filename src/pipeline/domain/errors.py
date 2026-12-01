"""Exception types. Step errors drive retry decisions; API errors map to HTTP responses."""

from typing import Any


class PipelineError(Exception):
    """Base class for every error raised by this application."""


# --- Step execution -------------------------------------------------------------------------


class StepError(PipelineError):
    """A step could not finish. Subclasses say whether retrying can help."""


class PermanentStepError(StepError):
    """Retrying would give the same result (bad data, bad params, 4xx webhook)."""


class TransientStepError(StepError):
    """Might succeed later (network error, timeout, 5xx webhook, disk full)."""


class StepInterruptedError(PipelineError):
    """A running step was asked to stop (cancel, lease lost, or timeout). Not a failure."""


class LeaseLostError(PipelineError):
    """A worker's lease token no longer matches the job: someone else owns it now."""


class IncompatibleStepError(PipelineError):
    """A step cannot accept the file type produced by the previous step."""

    def __init__(self, step_index: int, message: str) -> None:
        super().__init__(f"step {step_index}: {message}")
        self.step_index = step_index
        self.message = message


class InvalidTransitionError(PipelineError):
    """A status change that the state machine does not allow."""


# --- API ------------------------------------------------------------------------------------


class ApiError(PipelineError):
    """An error that is reported to the client as an HTTP response."""

    status_code = 500
    code = "internal_error"

    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}


class InvalidRequestError(ApiError):
    status_code = 422
    code = "invalid_request"


class UnauthorizedError(ApiError):
    status_code = 401
    code = "unauthorized"


class NotFoundError(ApiError):
    status_code = 404
    code = "not_found"


class ConflictError(ApiError):
    status_code = 409
    code = "conflict"


class GoneError(ApiError):
    status_code = 410
    code = "gone"


class PayloadTooLargeError(ApiError):
    status_code = 413
    code = "payload_too_large"


class UnsupportedMediaTypeError(ApiError):
    status_code = 415
    code = "unsupported_media_type"


class InsufficientStorageError(ApiError):
    status_code = 507
    code = "insufficient_storage"
