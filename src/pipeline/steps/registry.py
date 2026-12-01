"""Maps a step name (from the pipeline definition) to its implementation.

This is the composition root for steps: the only place that turns configuration into runners.
Steps never read global settings themselves.

Adding a step = its params model in the pipeline spec + one runner module + one line here.
"""

from typing import Any

from pipeline.config import Settings, get_settings
from pipeline.steps.base import StepRunner
from pipeline.steps.compression import CompressRunner, DecompressRunner
from pipeline.steps.convert import ConvertRunner
from pipeline.steps.notify import NotifyRunner
from pipeline.steps.transform.step import TransformRunner
from pipeline.steps.validate import ValidateRunner

_CLASSES: list[type[StepRunner[Any]]] = [
    ValidateRunner,
    TransformRunner,
    ConvertRunner,
    CompressRunner,
    DecompressRunner,
    NotifyRunner,
]

RUNNER_CLASSES: dict[str, type[StepRunner[Any]]] = {cls.name: cls for cls in _CLASSES}


def runner_class(step_name: str) -> type[StepRunner[Any]]:
    """The class, for what a step declares about itself (types, failure meaning, retries)."""
    try:
        return RUNNER_CLASSES[step_name]
    except KeyError:
        raise KeyError(f"no implementation registered for step '{step_name}'") from None


def get_runner(step_name: str, settings: Settings | None = None) -> StepRunner[Any]:
    """A runner configured from the settings. Built per call: runners are cheap and stateless."""
    return runner_class(step_name).from_settings(settings or get_settings())
