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
from unittest import mock

import pytest
from snowflake.cli._app.telemetry import CLITelemetryField, TelemetryEvent
from snowflake.cli._plugins.dbt.commands import DbtExecuteGroup
from snowflake.cli._plugins.dbt.constants import (
    OUTPUT_COLUMN_NAME,
    RESULT_COLUMN_NAME,
)
from snowflake.cli.api.cli_global_context import get_cli_context_manager
from snowflake.cli.api.metrics import CLIMetrics
from snowflake.connector import DatabaseError, ProgrammingError

from tests.conftest import MockCursor
from tests_common.span_assert import CompletedSpans, span

CANARY = "canary_secret_xyz123"
PREFIX = "cmd.dbt.execute."
PROCESS = "cmd.dbt.execute.process"
FETCH = "cmd.dbt.execute.fetch"
FETCH_COLUMNS = "cmd.dbt.execute.fetch.columns"
FETCH_ROWS = "cmd.dbt.execute.fetch.rows"
EXECUTE_QUERY = "snowflake.cli._plugins.dbt.manager.DBTManager.execute_query"

SUCCESS_TREE = (
    span(PROCESS),
    span(FETCH),
    span(FETCH_COLUMNS, parent=FETCH),
    span(FETCH_ROWS, parent=FETCH),
)


class _FailingRowsCursor(MockCursor):
    def fetchone(self):
        raise DatabaseError(msg="Result chunk download failed", errno=250003)


def _event_messages(mocked_ctx) -> list[dict]:
    batch = mocked_ctx._telemetry.try_add_log_to_batch  # noqa: SLF001
    return [call.args[0].to_dict()["message"] for call in batch.call_args_list]


def _last_event(mocked_ctx, event: TelemetryEvent) -> dict:
    matches = [m for m in _event_messages(mocked_ctx) if m.get("type") == event.value]
    assert matches, f"No {event.value} event recorded"
    return matches[-1]


def _assert_canary_absent(mocked_ctx) -> None:
    dumped = json.dumps(_event_messages(mocked_ctx))
    assert CANARY.lower() not in dumped.lower()


def _dbt_cursor(mock_cursor, rows, columns=(RESULT_COLUMN_NAME, OUTPUT_COLUMN_NAME)):
    return mock_cursor(rows=rows, columns=list(columns))


@pytest.fixture(autouse=True)
def _fresh_metrics():
    get_cli_context_manager().metrics = CLIMetrics()
    yield


# ── success paths ────────────────────────────────────────────────────


@pytest.mark.parametrize("verb", DbtExecuteGroup.KNOWN_COMMANDS)
def test_execute_success_emits_process_then_fetch(
    mock_connect, mock_cursor, runner, verb
):
    mock_connect.mocked_ctx.cs = _dbt_cursor(mock_cursor, [(True, "dbt logs")])

    result = runner.invoke(["dbt", "execute", "pipeline_name", verb])
    assert result.exit_code == 0, result.output

    event = _last_event(mock_connect.mocked_ctx, TelemetryEvent.CMD_EXECUTION_RESULT)
    # Click puts the group argument's metavar, not its value, into the path.
    assert event[CLITelemetryField.COMMAND.value] == ["dbt", "execute", "NAME", verb]
    spans = CompletedSpans.from_message(event).prefix(PREFIX)
    spans.assert_exactly(*SUCCESS_TREE)
    spans.assert_clean()


def test_execute_async_emits_only_process(mock_connect, runner):
    result = runner.invoke(
        ["dbt", "execute", "--run-async", "pipeline_name", "compile"]
    )
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(span(PROCESS))
    spans.assert_clean()


def test_execute_dbt_failure_is_the_verdict_after_clean_spans(
    mock_connect, mock_cursor, runner
):
    mock_connect.mocked_ctx.cs = _dbt_cursor(mock_cursor, [(False, "1 of 4 FAIL")])

    result = runner.invoke(["dbt", "execute", "pipeline_name", "test"])
    assert result.exit_code == 1, result.output

    error = _last_event(mock_connect.mocked_ctx, TelemetryEvent.CMD_EXECUTION_ERROR)
    assert error[CLITelemetryField.ERROR_TYPE.value] == "CliError"
    spans = CompletedSpans.from_message(error).prefix(PREFIX)
    spans.assert_exactly(*SUCCESS_TREE)
    spans.assert_clean()


def test_execute_externalbrowser_nests_connection_under_process(
    mock_connect, mock_cursor, runner
):
    mock_connect.mocked_ctx.cs = _dbt_cursor(mock_cursor, [(True, "dbt logs")])

    result = runner.invoke(
        [
            "dbt",
            "execute",
            "--authenticator",
            "externalbrowser",
            "pipeline_name",
            "run",
        ]
    )
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.under(PROCESS).assert_exactly(
        span(PROCESS),
        span("core.connection.open", parent=PROCESS),
        span("core.connection.resolve_params", parent="core.connection.open"),
        span("core.connection.authenticate", parent="core.connection.open"),
    )
    spans.under(PROCESS).assert_clean()


# ── failure per phase and step ───────────────────────────────────────


@pytest.mark.parametrize("run_async", [False, True])
def test_execute_server_failure_recorded_on_process(mock_connect, runner, run_async):
    async_flag = ["--run-async"] if run_async else []
    with mock.patch(
        EXECUTE_QUERY,
        side_effect=ProgrammingError(msg="Insufficient privileges", errno=3001),
    ):
        result = runner.invoke(["dbt", "execute", *async_flag, "pipeline_name", "run"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(span(PROCESS))
    spans.assert_error(PROCESS, "ProgrammingError", code=3001)


def test_execute_invalid_env_vars_recorded_on_process(mock_connect, runner):
    result = runner.invoke(
        ["dbt", "execute", "--env-vars", "not_a_mapping", "pipeline_name", "run"]
    )
    assert result.exit_code != 0, result.output
    assert mock_connect.mocked_ctx.get_query() == ""

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(span(PROCESS))
    spans.assert_error(PROCESS, "CliError")


def test_execute_malformed_response_recorded_on_fetch_columns(
    mock_connect, mock_cursor, runner
):
    mock_connect.mocked_ctx.cs = _dbt_cursor(
        mock_cursor, [(True, "dbt logs")], columns=("foo", "bar")
    )

    result = runner.invoke(["dbt", "execute", "pipeline_name", "run"])
    assert result.exit_code == 1, result.output
    assert "Malformed server response" in result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(PROCESS),
        span(FETCH),
        span(FETCH_COLUMNS, parent=FETCH),
    )
    spans.assert_clean(PROCESS)
    spans.assert_error(FETCH_COLUMNS, "ValueError")
    spans.assert_error(FETCH, "CliError")


def test_execute_no_rows_recorded_on_fetch_rows(mock_connect, mock_cursor, runner):
    mock_connect.mocked_ctx.cs = _dbt_cursor(mock_cursor, [])

    result = runner.invoke(["dbt", "execute", "pipeline_name", "run"])
    assert result.exit_code == 1, result.output
    assert "No data returned from server" in result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*SUCCESS_TREE)
    spans.assert_clean(PROCESS, FETCH_COLUMNS)
    spans.assert_error(FETCH_ROWS, "IndexError")
    spans.assert_error(FETCH, "CliError")


def test_execute_row_read_failure_recorded_on_fetch_rows(mock_connect, runner):
    mock_connect.mocked_ctx.cs = _FailingRowsCursor(
        rows=[], columns=[RESULT_COLUMN_NAME, OUTPUT_COLUMN_NAME]
    )

    result = runner.invoke(["dbt", "execute", "pipeline_name", "run"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*SUCCESS_TREE)
    spans.assert_clean(PROCESS, FETCH_COLUMNS)
    spans.assert_error(FETCH_ROWS, "DatabaseError", code=250003)
    spans.assert_error(FETCH, "DatabaseError", code=250003)


# ── canary ───────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "failure_stage",
    [None, "verdict", "process", "env_vars", "fetch_columns", "fetch_rows"],
)
def test_execute_canary_not_in_events(mock_connect, mock_cursor, runner, failure_stage):
    env_vars = (
        f"{CANARY}: 1" if failure_stage == "env_vars" else f'{{"DBT_X": "{CANARY}"}}'
    )
    args = [
        "dbt",
        "execute",
        "--env-vars",
        env_vars,
        "--import",
        f"@{CANARY}/models as {CANARY}",
        f"db.schema.{CANARY}",
        "run",
        "--select",
        CANARY,
        "--vars",
        f"{{{CANARY}: 1}}",
    ]
    columns = (RESULT_COLUMN_NAME, OUTPUT_COLUMN_NAME)
    if failure_stage == "fetch_columns":
        columns = (CANARY, f"{CANARY}_2")
    rows = (
        []
        if failure_stage == "fetch_rows"
        else [(failure_stage != "verdict", f"dbt output {CANARY}")]
    )
    mock_connect.mocked_ctx.cs = _dbt_cursor(mock_cursor, rows, columns)

    if failure_stage == "process":
        with mock.patch(
            EXECUTE_QUERY,
            side_effect=ProgrammingError(msg=f"Denied on {CANARY}", errno=3001),
        ):
            result = runner.invoke(args)
    else:
        result = runner.invoke(args)

    if failure_stage is None:
        assert result.exit_code == 0, result.output
        spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
        spans.assert_exactly(*SUCCESS_TREE)
        spans.assert_clean()
    else:
        assert result.exit_code != 0, result.output
        spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
        if failure_stage == "verdict":
            spans.assert_exactly(*SUCCESS_TREE)
            spans.assert_clean()
        elif failure_stage == "process":
            spans.assert_exactly(span(PROCESS))
            spans.assert_error(PROCESS, "ProgrammingError", code=3001)
        elif failure_stage == "env_vars":
            spans.assert_exactly(span(PROCESS))
            spans.assert_error(PROCESS, "CliError")
        elif failure_stage == "fetch_columns":
            spans.assert_exactly(
                span(PROCESS), span(FETCH), span(FETCH_COLUMNS, parent=FETCH)
            )
            spans.assert_error(FETCH_COLUMNS, "ValueError")
        else:
            spans.assert_exactly(*SUCCESS_TREE)
            spans.assert_error(FETCH_ROWS, "IndexError")
    _assert_canary_absent(mock_connect.mocked_ctx)
