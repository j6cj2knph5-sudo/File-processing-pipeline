import json

import pytest
from pydantic import ValidationError

from pipeline.domain.pipeline_spec import PipelineSpec


def parse(steps: list[dict], **context) -> PipelineSpec:
    raw = json.dumps({"pipeline": steps})
    return PipelineSpec.model_validate_json(raw, context=context or None)


VALIDATE = {"step": "validate", "params": {"expected_type": "csv"}}
NOTIFY = {"step": "notify", "params": {"webhook_url": "https://example.com/hook"}}


def test_full_example_from_the_assignment_is_accepted() -> None:
    spec = parse(
        [
            VALIDATE,
            {"step": "transform", "params": {"select_columns": ["name", "email"]}},
            {"step": "convert", "params": {"output_format": "json"}},
            {"step": "compress", "params": {"algorithm": "gzip"}},
            NOTIFY,
        ]
    )
    assert [s.step for s in spec.pipeline] == [
        "validate",
        "transform",
        "convert",
        "compress",
        "notify",
    ]


def test_order_is_preserved_exactly() -> None:
    spec = parse(
        [
            {"step": "compress", "params": {"algorithm": "gzip"}},
            VALIDATE,
        ]
    )
    assert [s.step for s in spec.pipeline] == ["compress", "validate"]


@pytest.mark.parametrize(
    "step",
    [
        {"step": "explode", "params": {}},  # unknown step
        {"step": "validate", "params": {"expected_type": "xml"}},  # bad enum value
        {"step": "validate", "params": {"expected_type": "csv", "extra": 1}},  # unknown param
        {"step": "validate", "params": {"expected_type": "csv"}, "bogus": True},  # unknown key
        {"step": "validate"},  # params missing
        {"step": "compress", "params": {"algorithm": "bzip2"}},
        {"step": "convert", "params": {"output_format": "xml"}},
        {"step": "notify", "params": {"webhook_url": "not a url"}},
        {"step": "transform", "params": {}},  # nothing to do
        {"step": "transform", "params": {"select_columns": []}},
        {"step": "transform", "params": {"select_columns": ["a", "a"]}},  # duplicates
        {"step": "transform", "params": {"transforms": [{"column": "a", "op": "reverse"}]}},
    ],
)
def test_invalid_steps_are_rejected(step: dict) -> None:
    with pytest.raises(ValidationError):
        parse([step])


def test_empty_pipeline_is_rejected() -> None:
    with pytest.raises(ValidationError):
        parse([])


def test_pipeline_length_limit_defaults_to_ten_and_is_configurable() -> None:
    steps = [VALIDATE] * 11
    with pytest.raises(ValidationError, match="at most 10"):
        parse(steps)
    assert len(parse(steps, max_steps=11).pipeline) == 11
    with pytest.raises(ValidationError, match="at most 2"):
        parse([VALIDATE] * 3, max_steps=2)


def test_notify_must_be_last() -> None:
    with pytest.raises(ValidationError, match="last step"):
        parse([NOTIFY, VALIDATE])


def test_notify_at_most_once() -> None:
    with pytest.raises(ValidationError, match="at most once"):
        parse([NOTIFY, NOTIFY])


def test_decompress_params_are_optional() -> None:
    spec = parse([{"step": "decompress"}])
    assert spec.pipeline[0].params.format is None


@pytest.mark.parametrize("attempts", [0, 11])
def test_retry_override_is_bounded(attempts: int) -> None:
    with pytest.raises(ValidationError):
        parse([{**VALIDATE, "retry": {"max_attempts": attempts}}])


def test_retry_override_is_accepted() -> None:
    spec = parse([{**VALIDATE, "retry": {"max_attempts": 4}}])
    assert spec.pipeline[0].retry.max_attempts == 4


class TestFilterConditions:
    def _transform(self, condition: dict) -> dict:
        return {"step": "transform", "params": {"filter": [condition]}}

    @pytest.mark.parametrize(
        "condition",
        [
            {"column": "age", "op": "gt", "value": 18},
            {"column": "name", "op": "eq", "value": "bob"},
            {"column": "name", "op": "contains", "value": "bo"},
            {"column": "country", "op": "in", "value": ["IL", "US"]},
            {"column": "email", "op": "not_empty"},
            {"column": "email", "op": "is_empty"},
        ],
    )
    def test_valid_conditions(self, condition: dict) -> None:
        parse([self._transform(condition)])

    @pytest.mark.parametrize(
        "condition",
        [
            {"column": "age", "op": "gt"},  # value missing
            {"column": "age", "op": "gt", "value": [1, 2]},  # list for scalar op
            {"column": "age", "op": "in", "value": 5},  # scalar for 'in'
            {"column": "age", "op": "in", "value": []},  # empty list
            {"column": "email", "op": "is_empty", "value": "x"},  # value for no-value op
            {"column": "age", "op": "contains", "value": 5},  # contains needs a string
            {"column": "", "op": "eq", "value": "x"},  # empty column
            {"column": "a", "op": "regex", "value": ".*"},  # op outside the closed set
        ],
    )
    def test_invalid_conditions(self, condition: dict) -> None:
        with pytest.raises(ValidationError):
            parse([self._transform(condition)])


def test_storage_form_drops_unset_optionals_and_is_json_safe() -> None:
    spec = parse([{"step": "decompress"}, {"step": "notify", **NOTIFY}])
    stored = spec.to_storage()
    json.dumps(stored)  # must be serializable (HttpUrl turned into str)
    assert stored[0] == {"step": "decompress", "params": {}}
    assert isinstance(stored[1]["params"]["webhook_url"], str)
    assert "retry" not in stored[0]
