"""Request models describing a pipeline (a sequence of steps with validated params).

Every model rejects unknown keys (`extra="forbid"`): a typo is an error, not silently ignored.
Step order is exactly the array order. Nothing is reordered or inserted for the client.
"""

from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    ValidationInfo,
    model_validator,
)

DEFAULT_MAX_STEPS = 10


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


# --- Params ---------------------------------------------------------------------------------

Scalar = str | int | float
FilterOp = Literal["eq", "ne", "gt", "gte", "lt", "lte", "contains", "in", "is_empty", "not_empty"]
_NO_VALUE_OPS = {"is_empty", "not_empty"}


class FilterCondition(_Strict):
    """`{column, op, value}`: one row-level condition. Conditions in a list are AND-combined."""

    column: str = Field(min_length=1)
    op: FilterOp
    value: Scalar | list[Scalar] | None = None

    @model_validator(mode="after")
    def _check_value_matches_op(self) -> "FilterCondition":
        if self.op in _NO_VALUE_OPS:
            if self.value is not None:
                raise ValueError(f"op '{self.op}' takes no value")
        elif self.op == "in":
            if not isinstance(self.value, list) or not self.value:
                raise ValueError("op 'in' needs a non-empty list value")
        else:
            if self.value is None or isinstance(self.value, list):
                raise ValueError(f"op '{self.op}' needs a single value")
            if self.op == "contains" and not isinstance(self.value, str):
                raise ValueError("op 'contains' needs a string value")
        return self


class ColumnTransform(_Strict):
    column: str = Field(min_length=1)
    op: Literal["upper", "lower", "trim"]


class ValidateParams(_Strict):
    expected_type: Literal["csv", "json"]


class TransformParams(_Strict):
    filter: list[FilterCondition] = Field(default_factory=list)
    select_columns: list[Annotated[str, Field(min_length=1)]] | None = Field(
        default=None, min_length=1
    )
    transforms: list[ColumnTransform] = Field(default_factory=list)

    @model_validator(mode="after")
    def _at_least_one_operation(self) -> "TransformParams":
        if not (self.filter or self.select_columns or self.transforms):
            raise ValueError("give at least one of: filter, select_columns, transforms")
        if self.select_columns and len(set(self.select_columns)) != len(self.select_columns):
            raise ValueError("select_columns must not contain duplicates")
        return self


class ConvertParams(_Strict):
    output_format: Literal["json", "csv"]


class CompressParams(_Strict):
    algorithm: Literal["gzip"]


class DecompressParams(_Strict):
    format: Literal["gzip", "zip"] | None = None  # None: use the detected input type


class NotifyParams(_Strict):
    webhook_url: HttpUrl


# --- Steps ----------------------------------------------------------------------------------


class RetryPolicy(_Strict):
    """Per-step override of the configured maximum number of attempts."""

    max_attempts: int = Field(ge=1, le=10)


class _StepBase(_Strict):
    retry: RetryPolicy | None = None


class ValidateStep(_StepBase):
    step: Literal["validate"]
    params: ValidateParams


class TransformStep(_StepBase):
    step: Literal["transform"]
    params: TransformParams


class ConvertStep(_StepBase):
    step: Literal["convert"]
    params: ConvertParams


class CompressStep(_StepBase):
    step: Literal["compress"]
    params: CompressParams


class DecompressStep(_StepBase):
    step: Literal["decompress"]
    params: DecompressParams = Field(default_factory=DecompressParams)


class NotifyStep(_StepBase):
    step: Literal["notify"]
    params: NotifyParams


StepSpec = Annotated[
    ValidateStep | TransformStep | ConvertStep | CompressStep | DecompressStep | NotifyStep,
    Field(discriminator="step"),
]


# --- Pipeline -------------------------------------------------------------------------------


class PipelineSpec(_Strict):
    """The whole `pipeline` form field.

    The maximum number of steps comes from configuration and is passed as validation context:
    `PipelineSpec.model_validate_json(raw, context={"max_steps": 10})`.
    """

    pipeline: list[StepSpec] = Field(min_length=1)

    @model_validator(mode="after")
    def _check_length_and_notify_position(self, info: ValidationInfo) -> "PipelineSpec":
        max_steps = (info.context or {}).get("max_steps", DEFAULT_MAX_STEPS)
        if len(self.pipeline) > max_steps:
            raise ValueError(f"a pipeline can have at most {max_steps} steps")

        notify_positions = [i for i, s in enumerate(self.pipeline) if s.step == "notify"]
        if len(notify_positions) > 1:
            raise ValueError("'notify' can appear at most once")
        if notify_positions and notify_positions[0] != len(self.pipeline) - 1:
            raise ValueError("'notify' must be the last step")
        return self

    def to_storage(self) -> list[dict]:
        """Normalized JSON-safe form stored in `jobs.pipeline` (unset optionals dropped)."""
        return self.model_dump(mode="json", exclude_none=True)["pipeline"]
