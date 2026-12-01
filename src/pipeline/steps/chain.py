"""Which step can follow which file type, asked of the steps themselves.

Used twice: at upload with the detected input type (a bad pipeline is refused with 422 before
anything runs), and before each step runs with the real type. `None` means "not known yet"
(after `decompress`); a check against an unknown type is deferred to run time.
"""

from collections.abc import Sequence

from pipeline.domain.enums import FileType
from pipeline.domain.pipeline_spec import StepSpec
from pipeline.steps.registry import runner_class


def check_step(index: int, current: FileType | None, step: StepSpec) -> FileType | None:
    """The type `step` produces from `current`. Raises IncompatibleStepError if it cannot."""
    return runner_class(step.step).output_type(index, current, step.params)


def check_chain(initial: FileType, steps: Sequence[StepSpec]) -> FileType | None:
    """Walk the whole pipeline from the input type. Returns the final output type."""
    current: FileType | None = initial
    for index, step in enumerate(steps):
        current = check_step(index, current, step)
    return current
