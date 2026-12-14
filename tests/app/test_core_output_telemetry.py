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
from snowflake.cli.api.cli_global_context import (
    get_cli_context,
    get_cli_context_manager,
)
from snowflake.cli.api.commands.snow_typer import SnowTyper
from snowflake.cli.api.exceptions import CommandReturnTypeError
from snowflake.cli.api.metrics import CLIMetrics, CLIMetricsSpan
from snowflake.cli.api.output.types import MessageResult
from snowflake.connector import ProgrammingError

from tests_common.span_assert import CompletedSpans, span

CANARY = "canary_secret_xyz123"
EXECUTE_STRING = "snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string"
MULTI_STATEMENT = "select 1; select 2;"
INVALID_V2_YML = "definition_version: '2'\nnot_a_field: true\n"


def _reset_metrics() -> None:
    get_cli_context_manager().metrics = CLIMetrics()


def _event_messages(mocked_ctx) -> list[dict]:
    batch = mocked_ctx._telemetry.try_add_log_to_batch  # noqa: SLF001
    return [call.args[0].to_dict()["message"] for call in batch.call_args_list]


def _statement(mock_cursor, value: str = "payload", column: str = "c"):
    return iter([mock_cursor(rows=[(value,)], columns=[column])])


def _privileges_error(message: str = "Insufficient privileges") -> ProgrammingError:
    return ProgrammingError(msg=message, errno=3001)


@pytest.fixture(autouse=True)
def _fresh_metrics():
    _reset_metrics()
    yield


@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_eager_result_renders_in_the_last_root_span(mock_om, mock_connect, runner):
    result = runner.invoke(["connection", "test"])
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.named("core.output.render").assert_len(exactly=1)
    spans.assert_parent("core.output.render", None)
    spans.assert_clean("core.output.render")
    roots = [
        row[CLIMetricsSpan.NAME_KEY]
        for row in spans
        if row[CLIMetricsSpan.PARENT_KEY] is None
    ]
    assert roots[-1] == "core.output.render", roots


@pytest.mark.parametrize("output_format", ["TABLE", "JSON"])
@mock.patch(EXECUTE_STRING)
def test_lazy_sql_result_runs_its_queries_in_render(
    mock_execute, mock_connect, runner, mock_cursor, output_format
):
    running_in = []

    def _execute(*_args, **_kwargs):
        running_in.append(get_cli_context().metrics.current_span.name)
        return _statement(mock_cursor)

    mock_execute.side_effect = _execute

    result = runner.invoke(["sql", "-q", MULTI_STATEMENT, "--format", output_format])
    assert result.exit_code == 0, result.output
    assert result.output.count("payload") == 2

    assert running_in == ["core.output.render", "core.output.render"]
    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.under("sql.client_query").assert_exactly(
        span("sql.client_query"),
        span("core.output.render", parent="sql.client_query"),
    )
    spans.named("core.output.render").assert_len(exactly=1)
    spans.under("sql.client_query").assert_clean()


def test_externalbrowser_opens_connection_inside_render(
    mock_connect, runner, temporary_directory
):
    result = runner.invoke(
        ["sql", "-q", MULTI_STATEMENT, "--authenticator", "externalbrowser"]
    )
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.under("sql.client_query").assert_exactly(
        span("sql.client_query"),
        span("core.output.render", parent="sql.client_query"),
        span("core.connection.open", parent="core.output.render"),
        span("core.connection.resolve_params", parent="core.connection.open"),
        span("core.connection.authenticate", parent="core.connection.open"),
    )
    spans.under("sql.client_query").assert_clean()


@mock.patch(EXECUTE_STRING)
def test_lazy_sql_failure_is_recorded_on_render_and_client_query(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.side_effect = [_statement(mock_cursor), _privileges_error()]

    result = runner.invoke(["sql", "-q", MULTI_STATEMENT])
    assert result.exit_code != 0, result.output
    assert "Insufficient privileges" in result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx)
    spans.under("sql.client_query").assert_exactly(
        span("sql.client_query"),
        span("core.output.render", parent="sql.client_query"),
    )
    spans.assert_error(
        "core.output.render",
        "ProgrammingError",
        code=3001,
        parent="sql.client_query",
    )
    spans.assert_error("sql.client_query", "ProgrammingError", code=3001, parent=None)


@mock.patch("snowflake.cli._plugins.sql.repl.PromptSession")
@mock.patch("snowflake.cli._plugins.sql.repl.Repl._execute")
def test_repl_renders_once_after_its_statements(
    mock_execute, mock_prompt_session, mock_connect, runner, mock_cursor
):
    mock_execute.side_effect = lambda *_args, **_kwargs: (
        1,
        _statement(mock_cursor),
    )
    mock_prompt = mock.MagicMock()
    mock_prompt.prompt.side_effect = iter(("select 1;", "select 2;", "exit", "y"))
    mock_prompt_session.return_value = mock_prompt

    result = runner.invoke(["sql"])
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.prefix("sql.", "core.output.").assert_exactly(
        span("sql.client_query"),
        span("sql.client_query"),
        span("core.output.render"),
    )
    spans.assert_clean("core.output.render")


def test_render_wraps_only_print_result():
    SnowTyper.process_result(None)
    with pytest.raises(CommandReturnTypeError):
        SnowTyper.process_result("not a command result")
    CompletedSpans.from_metrics().named("core.output.render").assert_len(exactly=0)

    SnowTyper.process_result(MessageResult("ok"))

    renders = CompletedSpans.from_metrics().named("core.output.render")
    renders.assert_len(exactly=1)
    renders.assert_each(parent=None, error=None)


@mock.patch(EXECUTE_STRING)
def test_canary_rendered_values_are_not_in_events(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.side_effect = [
        _statement(mock_cursor, CANARY, CANARY),
        _statement(mock_cursor, CANARY, CANARY),
    ]

    result = runner.invoke(["sql", "-q", f"select '{CANARY}' as {CANARY}; select 2;"])
    assert result.exit_code == 0, result.output
    assert CANARY in result.output

    CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(
        "core.output."
    ).assert_clean()
    dumped = json.dumps(_event_messages(mock_connect.mocked_ctx))
    assert CANARY.lower() not in dumped.lower()


@mock.patch(EXECUTE_STRING)
def test_canary_rendered_values_are_not_in_events_on_failure(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.side_effect = [
        _statement(mock_cursor, CANARY, CANARY),
        _privileges_error(f"Insufficient privileges on {CANARY}"),
    ]

    result = runner.invoke(["sql", "-q", f"select '{CANARY}' as {CANARY}; select 2;"])
    assert result.exit_code != 0, result.output

    CompletedSpans.from_error(mock_connect.mocked_ctx).assert_error(
        "core.output.render", "ProgrammingError", code=3001
    )
    dumped = json.dumps(_event_messages(mock_connect.mocked_ctx))
    assert CANARY.lower() not in dumped.lower()


def test_lazy_connection_does_not_reload_a_broken_definition(
    mock_connect, runner, temporary_directory
):
    Path("snowflake.yml").write_text(INVALID_V2_YML, encoding="utf-8")

    result = runner.invoke(
        ["sql", "-q", MULTI_STATEMENT, "--authenticator", "externalbrowser"]
    )
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.under("sql.client_query").assert_exactly(
        span("sql.client_query"),
        span("core.output.render", parent="sql.client_query"),
        span("core.connection.open", parent="core.output.render"),
        span("core.connection.resolve_params", parent="core.connection.open"),
        span("core.connection.authenticate", parent="core.connection.open"),
    )
    spans.under("sql.client_query").assert_clean()
    loads = spans.named("core.project.load")
    loads.assert_len(exactly=1)
    loads.assert_each(parent=None, error="SchemaValidationError")
