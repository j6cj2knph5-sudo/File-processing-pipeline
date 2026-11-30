"""The contract between the worker's executor and a step.

Layering rule: this module (and everything under `steps/`) must never import from `worker/`.
What a step needs from the worker (progress reporting, a stop signal) is described here as
small interfaces that the worker implements.
"""

from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Protocol
from uuid import UUID

from pydantic import BaseModel

from pipeline.domain.enums import FileType
from pipeline.domain.errors import StepInterruptedError
from pipeline.logging import get_logger
from pipeline.storage.atomic import WrittenFile

CHECKPOINT_EVERY_ROWS = 1000  # how often row-based steps call `ctx.checkpoint`
CHECKPOINT_EVERY_CHUNKS = 16  # same for chunk-based steps (16 x 1 MiB)


class ProgressReporter(Protocol):
    """Receives "N input bytes processed so far". The worker's implementation throttles."""

    def report(self, bytes_processed: int) -> None: ...


class NullProgress:
    def report(self, bytes_processed: int) -> None:
        pass


StopCheck = Callable[[], bool]


def never_stop() -> bool:
    return False


@dataclass
class StepContext[P: BaseModel]:
    """Everything a step needs. Built by the executor (or by a test)."""

    input_path: Path
    input_type: FileType
    output_path: Path  # where to write the output (the step uses AtomicWriter on it)
    params: P
    progress: ProgressReporter = field(default_factory=NullProgress)
    should_stop: StopCheck = never_stop
    log: Any = field(default_factory=get_logger)
    job_id: UUID | None = None  # for steps that refer to the job (notify); never used for storage

    def checkpoint(self, bytes_processed: int) -> None:
        """Call every few thousand rows or a few chunks.

        Reports progress and honors a stop request (cancel, lease lost, step timeout) by
        raising StepInterruptedError, which the executor handles; it is not a step failure.
        """
        self.progress.report(bytes_processed)
        if self.should_stop():
            raise StepInterruptedError("step was asked to stop")


@dataclass
class StepResult:
    """What a step hands back to the executor.

    `output` is None for passthrough steps (validate, notify): their output is their input.
    `output_type` is None when `output` is None.
    """

    output: WrittenFile | None = None
    output_type: FileType | None = None
    meta: dict[str, Any] = field(default_factory=dict)


class StepRunner[P: BaseModel](ABC):
    """One processing step. Subclasses are stateless; register them in `registry.py`."""

    name: ClassVar[str]

    @abstractmethod
    def run(self, ctx: StepContext[P]) -> StepResult:
        """Process `ctx.input_path`. Raise PermanentStepError / TransientStepError on failure."""
