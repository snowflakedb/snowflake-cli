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
from contextlib import ExitStack, contextmanager
from textwrap import dedent
from unittest import mock

import pytest
from snowflake.cli._plugins.connection.diagnostic import (
    DiagnosticReport,
    EndpointCheck,
    NetworkPolicySnapshot,
)
from snowflake.cli.api.cli_global_context import get_cli_context_manager
from snowflake.cli.api.metrics import CLIMetrics
from snowflake.connector import ProgrammingError

from tests.conftest import MockConnectionCtx
from tests_common.span_assert import CompletedSpans, span

CANARY = "canary_secret_xyz123"
PREFIX = "cmd.connection.test."
RUN_DIAGNOSTIC = "snowflake.cli._plugins.connection.commands.run_diagnostic"
COLLECT_POLICY = "snowflake.cli._plugins.connection.commands.collect_network_policy"
APPEND_REPORT = "snowflake.cli._plugins.connection.commands.append_diagnostic_report"

VALIDATE = "cmd.connection.test.validate"
ROLE = "cmd.connection.test.validate.role"
DATABASE = "cmd.connection.test.validate.database"
SCHEMA = "cmd.connection.test.validate.schema"
WAREHOUSE = "cmd.connection.test.validate.warehouse"
PROCESS = "cmd.connection.test.process"
FETCH = "cmd.connection.test.fetch"

SESSION_PROPERTIES = ("role", "warehouse", "database", "schema", "host", "account")

USE_FAILURES = (
    pytest.param("use role", ROLE, (), id="role"),
    pytest.param("use database", DATABASE, (ROLE,), id="database"),
    pytest.param("use schema", SCHEMA, (ROLE, DATABASE), id="schema"),
    pytest.param("use warehouse", WAREHOUSE, (ROLE, DATABASE, SCHEMA), id="warehouse"),
)


def _privileges_error() -> ProgrammingError:
    return ProgrammingError(msg="Insufficient privileges", errno=3001)


def _messages(mocked_ctx) -> list[dict]:
    batch = mocked_ctx._telemetry.try_add_log_to_batch  # noqa: SLF001
    return [call.args[0].to_dict()["message"] for call in batch.call_args_list]


def _command_spans(mocked_ctx) -> CompletedSpans:
    return CompletedSpans.from_result(mocked_ctx).prefix(PREFIX)


def _error_spans(mocked_ctx) -> CompletedSpans:
    return CompletedSpans.from_error(mocked_ctx).prefix(PREFIX)


def _validate_tree():
    return (
        span(VALIDATE),
        span(ROLE, parent=VALIDATE),
        span(DATABASE, parent=VALIDATE),
        span(SCHEMA, parent=VALIDATE),
        span(WAREHOUSE, parent=VALIDATE),
    )


def _diag_tree():
    return (
        span(VALIDATE),
        span(PROCESS),
        span(FETCH),
        span(ROLE, parent=VALIDATE),
        span(DATABASE, parent=VALIDATE),
        span(SCHEMA, parent=VALIDATE),
        span(WAREHOUSE, parent=VALIDATE),
    )


def _fail_query(mocked_ctx, prefix: str, error: BaseException) -> None:
    original = mocked_ctx.execute_string

    def execute_string(query: str, **kwargs):
        if query.strip().lower().startswith(prefix):
            mocked_ctx.queries.append(query)
            mocked_ctx.kwargs.append(kwargs)
            raise error
        return original(query, **kwargs)

    mocked_ctx.execute_string = execute_string


def _diag_report(*, host: str = "acct.example.com") -> DiagnosticReport:
    return DiagnosticReport(
        checks=[
            EndpointCheck(host, 443, "DEPLOYMENT", "Healthy", latency_ms=1.0),
        ]
    )


@contextmanager
def _canary_session(mocked_ctx):
    with ExitStack() as stack:
        for name in SESSION_PROPERTIES:
            stack.enter_context(mock.patch.object(MockConnectionCtx, name, CANARY))
        mocked_ctx.user = CANARY
        yield


@pytest.fixture(autouse=True)
def _fresh_metrics():
    get_cli_context_manager().metrics = CLIMetrics()
    yield


@pytest.fixture
def mock_diag():
    with mock.patch(RUN_DIAGNOSTIC) as run, mock.patch(COLLECT_POLICY) as collect:
        run.return_value = _diag_report()
        collect.return_value = NetworkPolicySnapshot()
        yield run, collect


def _test(runner, *args: str):
    return runner.invoke(["connection", "test", *args])


# ── Success paths ─────────────────────────────────────────────────────


def test_default_emits_validate_and_four_use_steps(mock_connect, runner):
    result = _test(runner)
    assert result.exit_code == 0, result.output

    spans = _command_spans(mock_connect.mocked_ctx)
    spans.assert_exactly(*_validate_tree())
    spans.assert_clean()
    spans.assert_absent(PROCESS, FETCH)


@pytest.mark.parametrize("flag", ["--enable-diag", "--print-diag"])
def test_diag_flag_adds_process_and_fetch(
    flag, mock_diag, mock_connect, runner, tmp_path
):
    result = _test(runner, flag, "--diag-log-path", str(tmp_path))
    assert result.exit_code == 0, result.output

    spans = _command_spans(mock_connect.mocked_ctx)
    spans.assert_exactly(*_diag_tree())
    spans.assert_clean()


# ── Failure paths ─────────────────────────────────────────────────────


@pytest.mark.parametrize("prefix, failing_step, earlier_steps", USE_FAILURES)
def test_use_failure_lands_on_that_step(
    prefix, failing_step, earlier_steps, mock_connect, runner
):
    _fail_query(mock_connect.mocked_ctx, prefix, _privileges_error())

    result = _test(runner)
    assert result.exit_code == 1, result.output

    spans = _error_spans(mock_connect.mocked_ctx)
    spans.assert_exactly(
        span(VALIDATE),
        *[span(name, parent=VALIDATE) for name in (*earlier_steps, failing_step)],
    )
    spans.assert_error(failing_step, "CouldNotUseObjectError")
    spans.assert_error(VALIDATE, "CouldNotUseObjectError")
    if earlier_steps:
        spans.assert_clean(*earlier_steps)
    spans.assert_absent(PROCESS, FETCH)


def test_run_diagnostic_failure_lands_on_process(
    mock_diag, mock_connect, runner, tmp_path
):
    run, _collect = mock_diag
    run.side_effect = _privileges_error()

    result = _test(runner, "--enable-diag", "--diag-log-path", str(tmp_path))
    assert result.exit_code == 1, result.output

    spans = _error_spans(mock_connect.mocked_ctx)
    spans.assert_exactly(
        span(VALIDATE),
        span(PROCESS),
        span(ROLE, parent=VALIDATE),
        span(DATABASE, parent=VALIDATE),
        span(SCHEMA, parent=VALIDATE),
        span(WAREHOUSE, parent=VALIDATE),
    )
    spans.assert_error(PROCESS, "ProgrammingError", code=3001)
    spans.assert_clean(VALIDATE, ROLE, DATABASE, SCHEMA, WAREHOUSE)
    spans.assert_absent(FETCH)


def test_append_report_failure_lands_on_fetch(
    mock_diag, mock_connect, runner, tmp_path
):
    with mock.patch(APPEND_REPORT, side_effect=OSError("disk full")):
        result = _test(runner, "--enable-diag", "--diag-log-path", str(tmp_path))
    assert result.exit_code == 1, result.output

    spans = _error_spans(mock_connect.mocked_ctx)
    spans.assert_exactly(*_diag_tree())
    spans.assert_error(FETCH, "CliError")
    spans.assert_clean(VALIDATE, PROCESS, ROLE, DATABASE, SCHEMA, WAREHOUSE)


# ── Nesting ───────────────────────────────────────────────────────────


def test_externalbrowser_nests_open_under_validate(mock_connect, runner):
    result = _test(runner, "--authenticator", "externalbrowser")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.assert_parent("core.connection.open", VALIDATE)
    _command_spans(mock_connect.mocked_ctx).assert_exactly(*_validate_tree())


# ── Canary ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("fail_at", [None, "use role", "process", "fetch"])
def test_canary_values_are_not_in_events(
    fail_at, mock_connect, runner, config_file, tmp_path
):
    diag_dir = tmp_path / CANARY
    diag_dir.mkdir()
    config_text = dedent(
        f"""\
        [connections.default]
        account = "{CANARY}"
        user = "{CANARY}"
        password = "{CANARY}"
        host = "{CANARY}"
        """
    )
    args = ["--enable-diag", "--diag-log-path", str(diag_dir)]

    with (
        config_file(config_text) as path,
        _canary_session(mock_connect.mocked_ctx),
        mock.patch(RUN_DIAGNOSTIC) as run,
        mock.patch(COLLECT_POLICY) as collect,
        mock.patch(APPEND_REPORT) as append,
    ):
        run.return_value = _diag_report(host=f"{CANARY}.example.com")
        collect.return_value = NetworkPolicySnapshot()
        if fail_at == "use role":
            _fail_query(mock_connect.mocked_ctx, "use role", _privileges_error())
        elif fail_at == "process":
            run.side_effect = ProgrammingError(msg=CANARY, errno=3001)
        elif fail_at == "fetch":
            append.side_effect = OSError(CANARY)

        result = runner.invoke_with_config_file(
            str(path), ["connection", "test", *args]
        )

    assert (result.exit_code == 0) == (fail_at is None), result.output
    if fail_at is not None:
        assert CANARY.lower() in result.output.lower()

    dumped = json.dumps(_messages(mock_connect.mocked_ctx))
    assert PREFIX in dumped
    assert CANARY.lower() not in dumped.lower()
