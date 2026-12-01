"""The registry builds runners from settings, and steps describe themselves.

The last test is the open/closed check: a new step type is registered from outside, and the chain
check accepts it without any change to chain.py, the executor or the API.
"""

import gzip
from typing import ClassVar

import pytest

from factories import make_json, write_bytes
from pipeline.config import Settings
from pipeline.domain.enums import FileType
from pipeline.domain.errors import IncompatibleStepError, PermanentStepError
from pipeline.domain.pipeline_spec import (
    ConvertParams,
    DecompressParams,
    PipelineSpec,
    ValidateParams,
)
from pipeline.steps import registry
from pipeline.steps.base import StepRunner
from pipeline.steps.chain import check_chain
from pipeline.steps.notify import NotifyRunner


class TestSettingsReachTheRunners:
    """MAX_JSON_COLUMNS, MAX_DECOMPRESSED_BYTES and MAX_COMPRESSION_RATIO used to be ignored."""

    def test_json_column_limit_comes_from_settings(self, make_ctx, tmp_path) -> None:
        runner = registry.get_runner("convert", Settings(max_json_columns=2))
        path = make_json(tmp_path / "in.json", [{"a": 1, "b": 2, "c": 3}])
        ctx = make_ctx(ConvertParams(output_format="csv"), path, FileType.JSON)
        with pytest.raises(PermanentStepError, match="more than 2 distinct keys"):
            runner.run(ctx)

    def test_decompressed_size_limit_comes_from_settings(self, make_ctx, tmp_path) -> None:
        runner = registry.get_runner("decompress", Settings(max_decompressed_bytes=1000))
        path = write_bytes(tmp_path / "in.gz", gzip.compress(b"a,b\n" + b"1,2\n" * 2000))
        ctx = make_ctx(DecompressParams(), path, FileType.GZIP)
        with pytest.raises(PermanentStepError, match="limit of 1000 bytes"):
            runner.run(ctx)

    def test_compression_ratio_limit_comes_from_settings(self) -> None:
        runner = registry.get_runner("decompress", Settings(max_compression_ratio=7))
        assert runner._max_ratio == 7

    def test_webhook_secret_comes_from_settings(self) -> None:
        runner = registry.get_runner("notify", Settings(webhook_secret="s3cret"))
        assert isinstance(runner, NotifyRunner)
        assert runner._config.secret == "s3cret"


class TestStepsDescribeThemselves:
    def test_every_retry_setting_named_by_a_step_exists(self) -> None:
        for name, cls in registry.RUNNER_CLASSES.items():
            assert cls.max_attempts_setting in Settings.model_fields, name

    def test_only_notify_completes_the_job_when_it_fails(self) -> None:
        lenient = {n for n, cls in registry.RUNNER_CLASSES.items() if not cls.failure_fails_job}
        assert lenient == {"notify"}

    def test_unknown_step_is_a_clear_error(self) -> None:
        with pytest.raises(KeyError, match="no implementation registered for step 'nope'"):
            registry.runner_class("nope")

    def test_runners_are_built_fresh_from_the_settings_given(self) -> None:
        first = registry.get_runner("convert", Settings(max_json_columns=5))
        second = registry.get_runner("convert", Settings(max_json_columns=9))
        assert (first._max_columns, second._max_columns) == (5, 9)


class TestOpenForExtension:
    def test_a_new_step_type_is_checked_without_editing_the_chain_code(self, monkeypatch) -> None:
        class CsvOnlyRunner(StepRunner[ValidateParams]):
            """A step that only takes CSV and turns it into JSON. Registered from outside."""

            name: ClassVar[str] = "validate"  # reuses an existing spec model for this test
            accepts = frozenset({FileType.CSV})

            @classmethod
            def output_type(cls, index, current, params):
                if current is not None and current not in cls.accepts:
                    raise IncompatibleStepError(index, "needs csv")
                return FileType.JSON

            def run(self, ctx):  # pragma: no cover - only the type rule is under test
                raise NotImplementedError

        monkeypatch.setitem(registry.RUNNER_CLASSES, "validate", CsvOnlyRunner)
        spec = PipelineSpec.model_validate(
            {"pipeline": [{"step": "validate", "params": {"expected_type": "csv"}}]}
        )

        assert check_chain(FileType.CSV, spec.pipeline) is FileType.JSON
        with pytest.raises(IncompatibleStepError, match="needs csv"):
            check_chain(FileType.GZIP, spec.pipeline)
