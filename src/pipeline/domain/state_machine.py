"""Allowed status transitions: the single place that defines the job and step lifecycle.

The database enforces the same rules with conditional `WHERE status = ...` updates; this module
is what tests and application code consult.
"""

from pipeline.domain.enums import JobStatus, StepStatus
from pipeline.domain.errors import InvalidTransitionError

JOB_TRANSITIONS: dict[JobStatus, frozenset[JobStatus]] = {
    JobStatus.PENDING: frozenset({JobStatus.PROCESSING, JobStatus.CANCELLED, JobStatus.FAILED}),
    JobStatus.PROCESSING: frozenset(
        {JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED, JobStatus.PENDING}
    ),
    JobStatus.FAILED: frozenset({JobStatus.PENDING}),  # resume
    JobStatus.COMPLETED: frozenset(),
    JobStatus.CANCELLED: frozenset(),
}

STEP_TRANSITIONS: dict[StepStatus, frozenset[StepStatus]] = {
    StepStatus.PENDING: frozenset({StepStatus.RUNNING, StepStatus.SKIPPED}),
    StepStatus.RUNNING: frozenset(
        {StepStatus.COMPLETED, StepStatus.FAILED, StepStatus.PENDING, StepStatus.SKIPPED}
    ),
    StepStatus.FAILED: frozenset({StepStatus.PENDING}),  # resume
    StepStatus.SKIPPED: frozenset({StepStatus.PENDING}),  # resume
    StepStatus.COMPLETED: frozenset(),
}

# A job in one of these states is finished (FAILED can still be resumed by the user).
# Files are retained for RETENTION_HOURS from the moment a job enters one of them.
TERMINAL_JOB_STATUSES = frozenset({JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED})


def can_transition_job(source: JobStatus, target: JobStatus) -> bool:
    return target in JOB_TRANSITIONS[source]


def assert_job_transition(source: JobStatus, target: JobStatus) -> None:
    if not can_transition_job(source, target):
        raise InvalidTransitionError(f"job cannot go from {source} to {target}")


def can_transition_step(source: StepStatus, target: StepStatus) -> bool:
    return target in STEP_TRANSITIONS[source]


def assert_step_transition(source: StepStatus, target: StepStatus) -> None:
    if not can_transition_step(source, target):
        raise InvalidTransitionError(f"step cannot go from {source} to {target}")
