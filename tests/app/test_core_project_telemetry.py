# Copyright (c) 2024 Snowflake Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import json
from pathlib import Path
from unittest import mock

import pytest
from snowflake.cli._app.telemetry import TelemetryEvent
from snowflake.cli.api.cli_global_context import get_cli_context_manager
from snowflake.cli.api.metrics import CLIMetrics
from snowflake.cli.api.project.definition_conversion import (
    convert_project_definition_to_v2,
)
from snowflake.cli.api.project.definition_manager import DefinitionManager

from tests_common.span_assert import CompletedSpans, span

CANARY = "canary_secret_xyz123"
PROJECT_PREFIX = "core.project."
V2_YML = "definition_version: '2'\n"
V1_YML = "definition_version: '1'\n"
INVALID_V2_YML = "definition_version: '2'\nnot_a_field: true\n"
DUPLICATE_KEY_YML = "definition_version: '2'\nentities:\n  foo: {}\n  foo: {}\n"


def _reset_metrics() -> None:
    get_cli_context_manager().metrics = CLIMetrics()


def _project_spans_from_result(mocked_ctx) -> CompletedSpans:
    return CompletedSpans.from_result(mocked_ctx).prefix(PROJECT_PREFIX)


def _project_spans_from_error(mocked_ctx) -> CompletedSpans:
    return CompletedSpans.from_error(mocked_ctx).prefix(PROJECT_PREFIX)


def _project_spans_from_metrics() -> CompletedSpans:
    return CompletedSpans.from_metrics().prefix(PROJECT_PREFIX)


def _result_message(mocked_ctx) -> dict:
    batch = mocked_ctx._telemetry.try_add_log_to_batch  # noqa: SLF001
    messages = [call.args[0].to_dict()["message"] for call in batch.call_args_list]
    matches = [
        m
        for m in messages
        if m.get("type") == TelemetryEvent.CMD_EXECUTION_RESULT.value
    ]
    assert matches, messages
    return matches[-1]


def _write_yml(content: str, directory: Path | None = None) -> Path:
    path = (directory or Path(".")) / "snowflake.yml"
    path.write_text(content, encoding="utf-8")
    return path


def _v2_load_tree():
    return (
        span("core.project.load"),
        span("core.project.read", parent="core.project.load"),
        span("core.project.render", parent="core.project.load"),
        span("core.project.validate", parent="core.project.load"),
        span("core.project.validate", parent="core.project.render"),
    )


def _in_memory_convert_tree():
    return (
        span("core.project.convert"),
        span("core.project.render", parent="core.project.convert"),
        span("core.project.validate", parent="core.project.convert"),
        span("core.project.validate", parent="core.project.render"),
    )


@pytest.fixture(autouse=True)
def _fresh_metrics():
    _reset_metrics()
    yield


@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_no_project_directory_emits_no_project_spans(
    mock_om, mock_connect, runner, temporary_directory
):
    result = runner.invoke(["connection", "test"])
    assert result.exit_code == 0, result.output

    _project_spans_from_result(mock_connect.mocked_ctx).assert_len(exactly=0)


@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_v2_project_emits_load_read_render_validate(
    mock_om, mock_connect, runner, temporary_directory
):
    _write_yml(V2_YML)

    result = runner.invoke(["connection", "test"])
    assert result.exit_code == 0, result.output

    spans = _project_spans_from_result(mock_connect.mocked_ctx)
    spans.under("core.project.load").assert_exactly(*_v2_load_tree())
    spans.named("core.project.load").assert_len(exactly=1)
    spans.assert_clean()
    spans.assert_absent("core.project.convert")


@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_v1_project_skips_render(mock_om, mock_connect, runner, temporary_directory):
    _write_yml(V1_YML)

    result = runner.invoke(["connection", "test"])
    assert result.exit_code == 0, result.output

    spans = _project_spans_from_result(mock_connect.mocked_ctx)
    spans.under("core.project.load").assert_exactly(
        span("core.project.load"),
        span("core.project.read", parent="core.project.load"),
        span("core.project.validate", parent="core.project.load"),
    )
    spans.assert_absent("core.project.render")
    spans.assert_clean()


def test_broken_definition_records_one_failed_load(
    mock_connect, runner, temporary_directory
):
    _write_yml(INVALID_V2_YML)

    result = runner.invoke(["snowpark", "build", "--ignore-anaconda"])
    assert result.exit_code != 0, result.output

    spans = _project_spans_from_error(mock_connect.mocked_ctx)
    loads = spans.named("core.project.load")
    loads.assert_len(exactly=1)
    loads.assert_each(error="SchemaValidationError")
    spans.named("core.project.render").assert_len(exactly=1)
    spans.named("core.project.render").assert_each(
        parent="core.project.load", error="SchemaValidationError"
    )
    spans.named("core.project.validate").assert_len(exactly=1)
    spans.named("core.project.validate").assert_each(
        parent="core.project.render", error="SchemaValidationError"
    )
    spans.assert_present("core.project.read")


def test_v1_convert_emits_convert_span(mock_connect, runner, project_directory):
    with project_directory("snowpark_functions"):
        result = runner.invoke(["helpers", "v1-to-v2"])
    assert result.exit_code == 0, result.output

    spans = _project_spans_from_result(mock_connect.mocked_ctx)
    spans.named("core.project.convert").assert_len(exactly=1)
    spans.assert_absent("core.project.render")
    # Three v1 loads, each with a validate child: usage-event rendered,
    # command raw (unrendered_project_definition), and command rendered
    # (template_context). Convert with in_memory=False does not validate.
    spans.named("core.project.load").assert_len(exactly=3)
    spans.named("core.project.validate").assert_len(exactly=3)
    spans.named("core.project.validate").assert_each(parent="core.project.load")
    spans.assert_clean()


def test_in_memory_convert_nests_render_and_validate(project_directory):
    with project_directory("snowpark_functions") as project_dir:
        definition_v1 = DefinitionManager(project_dir).project_definition
        _reset_metrics()
        convert_project_definition_to_v2(project_dir, definition_v1, in_memory=True)

    spans = _project_spans_from_metrics()
    spans.under("core.project.convert").assert_exactly(*_in_memory_convert_tree())
    spans.named("core.project.convert").assert_len(exactly=1)
    spans.assert_absent("core.project.load")
    spans.assert_clean()


@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_duplicate_key_records_error_on_read(
    mock_om, mock_connect, runner, temporary_directory
):
    _write_yml(DUPLICATE_KEY_YML)

    result = runner.invoke(["connection", "test"])
    assert result.exit_code == 0, result.output

    spans = _project_spans_from_result(mock_connect.mocked_ctx)
    spans.named("core.project.load").assert_len(exactly=1)
    spans.named("core.project.load").assert_each(error="ClickException")
    spans.named("core.project.read").assert_len(exactly=1)
    spans.named("core.project.read").assert_each(
        parent="core.project.load", error="ClickException"
    )
    spans.assert_absent("core.project.validate", "core.project.render")


@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_canary_project_values_are_not_in_events(
    mock_om, mock_connect, runner, temporary_directory
):
    _write_yml(f"definition_version: '2'\nenv:\n  note: {CANARY}\n")

    result = runner.invoke(["connection", "test"])
    assert result.exit_code == 0, result.output

    message = _result_message(mock_connect.mocked_ctx)
    _project_spans_from_result(mock_connect.mocked_ctx).assert_clean()
    assert CANARY.lower() not in json.dumps(message).lower()
