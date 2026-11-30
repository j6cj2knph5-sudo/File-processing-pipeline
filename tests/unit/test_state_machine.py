import pytest

from pipeline.domain.enums import JobStatus, StepStatus
from pipeline.domain.errors import InvalidTransitionError
from pipeline.domain.state_machine import (
    TERMINAL_JOB_STATUSES,
    assert_job_transition,
    assert_step_transition,
    can_transition_job,
    can_transition_step,
)

J, S = JobStatus, StepStatus

ALLOWED_JOB = [
    (J.PENDING, J.PROCESSING),
    (J.PENDING, J.CANCELLED),
    (J.PENDING, J.FAILED),
    (J.PROCESSING, J.COMPLETED),
    (J.PROCESSING, J.FAILED),
    (J.PROCESSING, J.CANCELLED),
    (J.PROCESSING, J.PENDING),
    (J.FAILED, J.PENDING),
]

FORBIDDEN_JOB = [
    (J.PENDING, J.COMPLETED),  # cannot complete without processing
    (J.COMPLETED, J.PENDING),
    (J.COMPLETED, J.FAILED),
    (J.CANCELLED, J.PENDING),  # cancelled jobs are not resumable
    (J.CANCELLED, J.PROCESSING),
    (J.FAILED, J.PROCESSING),  # must go through PENDING (a claim)
    (J.FAILED, J.COMPLETED),
]


@pytest.mark.parametrize(("source", "target"), ALLOWED_JOB)
def test_allowed_job_transitions(source: JobStatus, target: JobStatus) -> None:
    assert can_transition_job(source, target)
    assert_job_transition(source, target)


@pytest.mark.parametrize(("source", "target"), FORBIDDEN_JOB)
def test_forbidden_job_transitions(source: JobStatus, target: JobStatus) -> None:
    assert not can_transition_job(source, target)
    with pytest.raises(InvalidTransitionError):
        assert_job_transition(source, target)


def test_no_job_status_transitions_to_itself() -> None:
    assert not any(can_transition_job(status, status) for status in JobStatus)


def test_terminal_statuses() -> None:
    assert TERMINAL_JOB_STATUSES == {J.COMPLETED, J.FAILED, J.CANCELLED}


@pytest.mark.parametrize(
    ("source", "target"),
    [
        (S.PENDING, S.RUNNING),
        (S.PENDING, S.SKIPPED),
        (S.RUNNING, S.COMPLETED),
        (S.RUNNING, S.FAILED),
        (S.RUNNING, S.PENDING),  # retry or crash recovery
        (S.RUNNING, S.SKIPPED),  # cancel
        (S.FAILED, S.PENDING),  # resume
        (S.SKIPPED, S.PENDING),  # resume
    ],
)
def test_allowed_step_transitions(source: StepStatus, target: StepStatus) -> None:
    assert can_transition_step(source, target)
    assert_step_transition(source, target)


@pytest.mark.parametrize(
    ("source", "target"),
    [
        (S.COMPLETED, S.PENDING),  # completed work is never redone
        (S.COMPLETED, S.RUNNING),
        (S.PENDING, S.COMPLETED),  # must run first
        (S.PENDING, S.FAILED),
        (S.FAILED, S.RUNNING),
    ],
)
def test_forbidden_step_transitions(source: StepStatus, target: StepStatus) -> None:
    assert not can_transition_step(source, target)
    with pytest.raises(InvalidTransitionError):
        assert_step_transition(source, target)
