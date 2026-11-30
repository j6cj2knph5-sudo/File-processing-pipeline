"""Maps a step name (from the pipeline definition) to its implementation.

Adding a step = one new module with a `StepRunner` subclass + one line here.
"""

from typing import Any

from pipeline.steps.base import StepRunner
from pipeline.steps.compression import CompressRunner, DecompressRunner
from pipeline.steps.convert import ConvertRunner
from pipeline.steps.notify import NotifyRunner
from pipeline.steps.transform.step import TransformRunner
from pipeline.steps.validate import ValidateRunner

_RUNNERS: list[StepRunner[Any]] = [
    ValidateRunner(),
    TransformRunner(),
    ConvertRunner(),
    CompressRunner(),
    DecompressRunner(),
    NotifyRunner(),
]

REGISTRY: dict[str, StepRunner[Any]] = {runner.name: runner for runner in _RUNNERS}


def get_runner(step_name: str) -> StepRunner[Any]:
    try:
        return REGISTRY[step_name]
    except KeyError:
        raise KeyError(f"no implementation registered for step '{step_name}'") from None
