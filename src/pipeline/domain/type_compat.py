"""Which step can follow which file type.

The same function is used twice: at upload time with the sniffed input type (so a bad pipeline
is rejected with 422 immediately), and again at run time before each step with the real type.
`None` means "type not known statically" (after `decompress`); such checks are deferred.
"""

from collections.abc import Sequence

from pipeline.domain.enums import FileType
from pipeline.domain.errors import IncompatibleStepError
from pipeline.domain.pipeline_spec import (
    CompressStep,
    ConvertStep,
    DecompressStep,
    NotifyStep,
    StepSpec,
    TransformStep,
    ValidateStep,
)

_DATA_TYPES = frozenset({FileType.CSV, FileType.JSON})
_ARCHIVE_TYPES = frozenset({FileType.GZIP, FileType.ZIP})


def check_step(index: int, current: FileType | None, step: StepSpec) -> FileType | None:
    """Check `step` can take `current` as input. Returns the output type (None = unknown).

    Raises IncompatibleStepError when the step cannot accept the type.
    """
    match step:
        case ValidateStep(params=params):
            _require(index, step, current, _DATA_TYPES)
            expected = FileType(params.expected_type)
            if current is not None and current != expected:
                raise IncompatibleStepError(
                    index, f"validate expects {expected.value} but the file is {current.value}"
                )
            return expected

        case TransformStep():
            _require(index, step, current, _DATA_TYPES)
            return current

        case ConvertStep(params=params):
            _require(index, step, current, _DATA_TYPES)
            target = FileType(params.output_format)
            if current == target:
                raise IncompatibleStepError(index, f"file is already {target.value}")
            return target

        case CompressStep():
            return FileType.GZIP

        case DecompressStep(params=params):
            _require(index, step, current, _ARCHIVE_TYPES)
            if params.format is not None and current is not None and params.format != current:
                raise IncompatibleStepError(
                    index, f"decompress format is {params.format} but the file is {current.value}"
                )
            return None  # known only after the archive is opened and its content sniffed

        case NotifyStep():
            return current

    raise AssertionError(f"unhandled step type: {step!r}")  # pragma: no cover


def check_chain(initial: FileType, steps: Sequence[StepSpec]) -> FileType | None:
    """Walk the whole pipeline from the input type. Returns the final output type."""
    current: FileType | None = initial
    for index, step in enumerate(steps):
        current = check_step(index, current, step)
    return current


def _require(
    index: int, step: StepSpec, current: FileType | None, accepted: frozenset[FileType]
) -> None:
    if current is not None and current not in accepted:
        wanted = " or ".join(sorted(t.value for t in accepted))
        raise IncompatibleStepError(
            index, f"{step.step} cannot process a {current.value} file (needs {wanted})"
        )
