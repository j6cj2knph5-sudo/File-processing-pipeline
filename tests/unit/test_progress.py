from pipeline.worker.progress import MAX_RUNNING_PERCENT, ProgressThrottle, percent_of


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_percent_is_bytes_consumed_over_input_size() -> None:
    assert percent_of(0, 1000) == 0
    assert percent_of(250, 1000) == 25
    assert percent_of(999, 1000) == 99


def test_a_running_step_never_claims_to_be_finished() -> None:
    assert percent_of(1000, 1000) == MAX_RUNNING_PERCENT
    assert percent_of(5000, 1000) == MAX_RUNNING_PERCENT


def test_an_empty_input_reports_zero_while_running() -> None:
    assert percent_of(0, 0) == 0
    assert percent_of(10, 0) == 0


def test_only_changed_values_are_written() -> None:
    throttle = ProgressThrottle(interval=0, clock=Clock())
    assert throttle.should_write(10) is True
    assert throttle.should_write(10) is False
    assert throttle.should_write(11) is True


def test_writes_are_at_most_one_per_interval() -> None:
    clock = Clock()
    throttle = ProgressThrottle(interval=2.0, clock=clock)
    assert throttle.should_write(10) is True
    clock.now = 1.0
    assert throttle.should_write(20) is False  # changed, but too soon
    clock.now = 2.5
    assert throttle.should_write(20) is True  # the same value is written once the interval passed
    assert throttle.should_write(20) is False


def test_a_thousand_rapid_updates_cost_a_handful_of_writes() -> None:
    clock = Clock()
    throttle = ProgressThrottle(interval=2.0, clock=clock)
    writes = 0
    for step in range(1000):
        clock.now = step * 0.01  # 10 seconds of work, one report every 10 ms
        if throttle.should_write(step // 10):
            writes += 1
    assert 4 <= writes <= 6  # roughly one per 2 seconds, not one per report


def test_step_timeout_is_a_separate_reason_and_clears_for_the_next_step() -> None:
    from pipeline.worker.monitor import REASON_TIMEOUT, LeaseMonitor

    clock = Clock()

    class FakeSessions:
        def __call__(self):
            raise AssertionError("no database in this unit test")

    monitor = LeaseMonitor(
        FakeSessions(), "00000000-0000-0000-0000-000000000000", 1,
        interval=1, stall_timeout=100, clock=clock, step_timeout=10,
    )  # fmt: skip
    monitor.begin_step()
    clock.now = 5
    assert monitor.should_stop() is False
    clock.now = 11
    assert monitor.should_stop() is True
    assert monitor.reason == REASON_TIMEOUT
    monitor.begin_step()  # the next step starts fresh
    assert monitor.should_stop() is False
