"""The contract between the worker's executor and a step.

Layering rule: this module (and everything under `steps/`) must never import from `worker/`.
What a step needs from the worker (progress reporting, a stop signal) is described here as
small interfaces that the worker implements.
"""

from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Protocol, Self
from uuid import UUID

from pydantic import BaseModel

from pipeline.config import Settings
from pipeline.domain.enums import FileType
from pipeline.domain.errors import IncompatibleStepError, StepInterruptedError
from pipeline.logging import get_logger
from pipeline.storage.atomic import WrittenFile

CHECKPOINT_EVERY_ROWS = 1000  # how often row-based steps call `ctx.checkpoint`
CHECKPOINT_EVERY_CHUNKS = 16  # same for chunk-based steps (16 x 1 MiB)

DATA_TYPES = frozenset({FileType.CSV, FileType.JSON})
ARCHIVE_TYPES = frozenset({FileType.GZIP, FileType.ZIP})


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
    """One processing step. Subclasses are stateless; register them in `registry.py`.

    A step describes itself, so that nothing outside its module needs to know about it:
      accepts / output_type   which input types it takes and what it produces (checked at
                              upload for the whole chain, and again before the step runs)
      failure_fails_job       whether a step that cannot succeed fails the job (notify: no)
      max_attempts_setting    the Settings field holding its default number of attempts
      from_settings           how to build it from the configuration (limits, secrets)
    """

    name: ClassVar[str]
    accepts: ClassVar[frozenset[FileType] | None] = None  # None: any type
    failure_fails_job: ClassVar[bool] = True
    max_attempts_setting: ClassVar[str] = "retry_max_attempts_default"

    @classmethod
    def output_type(cls, index: int, current: FileType | None, params: P) -> FileType | None:
        """The type this step produces from `current` (None = not known until it runs).

        Raises IncompatibleStepError when the step cannot take `current`. The default accepts
        `accepts` and passes the type through; steps that change the type override this.
        """
        require_input(index, cls.name, current, cls.accepts)
        return current

    @classmethod
    def from_settings(cls, settings: Settings) -> Self:
        """Build the runner from the configuration. Runners with limits or secrets override this."""
        return cls()

    @abstractmethod
    def run(self, ctx: StepContext[P]) -> StepResult:
        """Process `ctx.input_path`. Raise PermanentStepError / TransientStepError on failure."""


def require_input(
    index: int, step_name: str, current: FileType | None, accepted: frozenset[FileType] | None
) -> None:
    """Raise if `current` is known and not one of `accepted` (None accepts any type)."""
    if accepted is not None and current is not None and current not in accepted:
        wanted = " or ".join(sorted(t.value for t in accepted))
        raise IncompatibleStepError(
            index, f"{step_name} cannot process a {current.value} file (needs {wanted})"
        )
