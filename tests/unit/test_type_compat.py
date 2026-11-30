import json

import pytest

from pipeline.domain.enums import FileType
from pipeline.domain.errors import IncompatibleStepError
from pipeline.domain.pipeline_spec import PipelineSpec, StepSpec
from pipeline.domain.type_compat import check_chain, check_step

CSV, JSON, GZIP, ZIP = FileType.CSV, FileType.JSON, FileType.GZIP, FileType.ZIP


def steps(*raw: dict) -> list[StepSpec]:
    return PipelineSpec.model_validate_json(json.dumps({"pipeline": list(raw)})).pipeline


def validate(expected: str) -> dict:
    return {"step": "validate", "params": {"expected_type": expected}}


def convert(to: str) -> dict:
    return {"step": "convert", "params": {"output_format": to}}


TRANSFORM = {"step": "transform", "params": {"select_columns": ["a"]}}
COMPRESS = {"step": "compress", "params": {"algorithm": "gzip"}}
DECOMPRESS = {"step": "decompress"}
NOTIFY = {"step": "notify", "params": {"webhook_url": "https://example.com/h"}}


def test_assignment_example_chain_ends_in_gzip() -> None:
    chain = steps(validate("csv"), TRANSFORM, convert("json"), COMPRESS, NOTIFY)
    assert check_chain(CSV, chain) is GZIP


def test_validate_must_match_the_actual_type() -> None:
    with pytest.raises(IncompatibleStepError) as exc:
        check_chain(JSON, steps(validate("csv")))
    assert exc.value.step_index == 0


def test_convert_to_the_same_format_is_rejected() -> None:
    with pytest.raises(IncompatibleStepError, match="already json"):
        check_chain(JSON, steps(convert("json")))


def test_transform_after_compress_is_rejected_and_index_points_at_it() -> None:
    with pytest.raises(IncompatibleStepError) as exc:
        check_chain(CSV, steps(COMPRESS, TRANSFORM))
    assert exc.value.step_index == 1


def test_convert_changes_the_type_seen_by_later_steps() -> None:
    with pytest.raises(IncompatibleStepError):
        check_chain(CSV, steps(convert("json"), validate("csv")))


@pytest.mark.parametrize("initial", [CSV, JSON, GZIP, ZIP])
def test_compress_and_notify_accept_any_type(initial: FileType) -> None:
    assert check_chain(initial, steps(COMPRESS, NOTIFY)) is GZIP


def test_decompress_needs_an_archive() -> None:
    with pytest.raises(IncompatibleStepError):
        check_chain(CSV, steps(DECOMPRESS))


def test_decompress_declared_format_must_match() -> None:
    chain = steps({"step": "decompress", "params": {"format": "zip"}})
    with pytest.raises(IncompatibleStepError, match="format is zip"):
        check_chain(GZIP, chain)


def test_type_after_decompress_is_unknown_so_following_checks_are_deferred() -> None:
    chain = steps(DECOMPRESS, convert("json"), COMPRESS)
    assert check_chain(GZIP, chain) is GZIP  # does not raise statically


def test_unknown_type_is_resolved_by_the_runtime_check() -> None:
    """After decompress the executor re-checks with the sniffed type."""
    (step,) = steps(convert("json"))
    assert check_step(1, None, step) is JSON
    with pytest.raises(IncompatibleStepError):
        check_step(1, JSON, step)
