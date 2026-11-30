import random

import pytest

from pipeline.worker.backoff import RetryPolicy


class FixedRng(random.Random):
    """Returns the top of the jitter range, so the delay can be checked exactly."""

    def uniform(self, a: float, b: float) -> float:
        return b


def test_delay_doubles_with_each_attempt() -> None:
    policy = RetryPolicy(base_seconds=2, max_seconds=1000)
    rng = FixedRng()
    assert [policy.delay(n, rng) for n in (1, 2, 3, 4)] == [4, 6, 10, 18]  # 2,4,8,16 + jitter 2


def test_delay_is_capped() -> None:
    policy = RetryPolicy(base_seconds=2, max_seconds=10)
    assert policy.delay(20, FixedRng()) == 10 + 2


def test_jitter_stays_inside_one_base_interval() -> None:
    policy = RetryPolicy(base_seconds=2, max_seconds=60)
    rng = random.Random(7)
    for attempt in range(1, 8):
        capped = min(2 * 2 ** (attempt - 1), 60)
        for _ in range(200):
            assert capped <= policy.delay(attempt, rng) <= capped + 2


def test_attempts_start_at_one() -> None:
    with pytest.raises(ValueError):
        RetryPolicy().delay(0)
