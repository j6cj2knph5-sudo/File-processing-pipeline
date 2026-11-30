"""Shared fixtures. Importing this module also puts `tests/` on sys.path (for `factories`)."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from pipeline.domain.enums import FileType
from pipeline.steps.base import StepContext, never_stop


class RecordingProgress:
    """ProgressReporter that remembers every report, for assertions."""

    def __init__(self) -> None:
        self.reports: list[int] = []

    def report(self, bytes_processed: int) -> None:
        self.reports.append(bytes_processed)


@pytest.fixture
def progress() -> RecordingProgress:
    return RecordingProgress()


@pytest.fixture
def make_ctx(tmp_path: Path, progress: RecordingProgress) -> Callable[..., StepContext[Any]]:
    """Build a StepContext for a step test. The output goes to `tmp_path/out.bin`."""

    def build(
        params: Any,
        input_path: Path,
        input_type: FileType,
        should_stop: Callable[[], bool] = never_stop,
    ) -> StepContext[Any]:
        return StepContext(
            input_path=input_path,
            input_type=input_type,
            output_path=tmp_path / "out.bin",
            params=params,
            progress=progress,
            should_stop=should_stop,
        )

    return build
