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
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from textwrap import dedent
from unittest import mock

import pytest
from snowflake.cli._app.constants import AUTHENTICATOR_WORKLOAD_IDENTITY
from snowflake.cli._app.telemetry import TelemetryEvent
from snowflake.cli.api.cli_global_context import (
    get_cli_context,
    get_cli_context_manager,
)
from snowflake.cli.api.connections import ConnectionContext
from snowflake.cli.api.metrics import CLIMetrics
from snowflake.connector.auth.workload_identity import ApiFederatedAuthenticationType
from snowflake.connector.errors import DatabaseError

from tests_common.span_assert import CompletedSpans, span

CANARY = "canary_secret_xyz123"
CONNECTION_PREFIX = "core.connection."


def _reset_metrics() -> None:
    get_cli_context_manager().metrics = CLIMetrics()


def _connection_spans_from_result(mocked_ctx) -> CompletedSpans:
    return CompletedSpans.from_result(mocked_ctx).prefix(CONNECTION_PREFIX)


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


def _event_messages(mocked_ctx) -> list[dict]:
    batch = mocked_ctx._telemetry.try_add_log_to_batch  # noqa: SLF001
    return [call.args[0].to_dict()["message"] for call in batch.call_args_list]


def _silent_open_tree(*, oidc: bool = False):
    children = [
        span("core.connection.resolve_params", parent="core.connection.open"),
    ]
    if oidc:
        children.append(
            span("core.connection.oidc_token", parent="core.connection.open")
        )
    children.append(span("core.connection.authenticate", parent="core.connection.open"))
    return (span("core.connection.open"), *children)


@pytest.fixture(autouse=True)
def _fresh_metrics():
    _reset_metrics()
    yield


@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_silent_auth_emits_open_as_root(mock_om, mock_connect, runner):
    result = runner.invoke(["connection", "test"])
    assert result.exit_code == 0, result.output

    spans = _connection_spans_from_result(mock_connect.mocked_ctx)
    spans.assert_exactly(*_silent_open_tree())
    spans.assert_clean()
    spans.named("core.connection.open").assert_len(exactly=1)
    spans.named("core.connection.open").assert_each(parent=None)
    spans.assert_absent("core.connection.oidc_token")


@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_externalbrowser_open_stays_root_without_a_phase(mock_om, mock_connect, runner):
    result = runner.invoke(["connection", "test", "--authenticator", "externalbrowser"])
    assert result.exit_code == 0, result.output

    spans = _connection_spans_from_result(mock_connect.mocked_ctx)
    spans.assert_exactly(*_silent_open_tree())
    spans.named("core.connection.open").assert_each(parent=None)
    spans.assert_clean()


def test_externalbrowser_nests_open_under_sql_client_query(mock_connect, runner):
    result = runner.invoke(
        ["sql", "-q", "select 1", "--authenticator", "externalbrowser"]
    )
    assert result.exit_code == 0, result.output

    spans = _connection_spans_from_result(mock_connect.mocked_ctx)
    spans.assert_exactly(
        span("core.connection.open", parent="sql.client_query"),
        span("core.connection.resolve_params", parent="core.connection.open"),
        span("core.connection.authenticate", parent="core.connection.open"),
    )
    spans.assert_clean()


@mock.patch("snowflake.cli._app.snow_connector.OidcManager")
@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_wif_oidc_emits_oidc_token_child(
    mock_om, mock_oidc_manager_class, mock_connect, runner
):
    mock_manager = mock.Mock()
    mock_oidc_manager_class.return_value = mock_manager
    mock_manager.read_token.return_value = "minted-oidc-token"

    result = runner.invoke(
        [
            "connection",
            "test",
            "--temporary-connection",
            "--authenticator",
            AUTHENTICATOR_WORKLOAD_IDENTITY,
            "--workload-identity-provider",
            ApiFederatedAuthenticationType.OIDC.value,
            "--account",
            "test_account",
            "--user",
            "test_user",
        ]
    )
    assert result.exit_code == 0, result.output

    spans = _connection_spans_from_result(mock_connect.mocked_ctx)
    spans.assert_exactly(*_silent_open_tree(oidc=True))
    spans.assert_clean()
    mock_manager.read_token.assert_called()


@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_wif_non_oidc_omits_oidc_token(mock_om, mock_connect, runner):
    result = runner.invoke(
        [
            "connection",
            "test",
            "--temporary-connection",
            "--authenticator",
            AUTHENTICATOR_WORKLOAD_IDENTITY,
            "--workload-identity-provider",
            ApiFederatedAuthenticationType.AWS.value,
            "--account",
            "test_account",
            "--user",
            "test_user",
        ]
    )
    assert result.exit_code == 0, result.output

    spans = _connection_spans_from_result(mock_connect.mocked_ctx)
    spans.assert_exactly(*_silent_open_tree())
    spans.assert_absent("core.connection.oidc_token")
    spans.assert_clean()


def test_failed_connect_is_not_reported_in_events(mock_connect, runner):
    mock_connect.side_effect = DatabaseError(
        msg="Failed to connect to DB: host:port. Sign-in disallowed.",
        errno=250001,
    )

    result = runner.invoke(["connection", "test"])
    assert result.exit_code != 0, result.output

    types = {
        message.get("type") for message in _event_messages(mock_connect.mocked_ctx)
    }
    assert TelemetryEvent.CMD_EXECUTION_RESULT.value not in types
    assert TelemetryEvent.CMD_EXECUTION_ERROR.value not in types


def test_copy_context_worker_emits_no_connection_spans(mock_connect):
    cache = get_cli_context_manager().connection_cache
    ctx = ConnectionContext(connection_name="default")
    ctx.validate_and_complete()
    metrics = get_cli_context().metrics

    def _open() -> None:
        cache[ctx]

    with metrics.span("core.output.render"):
        copied = copy_context()
        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(copied.run, _open).result()

    CompletedSpans.from_metrics(metrics).prefix(CONNECTION_PREFIX).assert_len(exactly=0)
    parent = CompletedSpans.from_metrics(metrics).named("core.output.render")
    parent.assert_len(exactly=1)
    parent.assert_clean()
    mock_connect.assert_called_once()


@mock.patch("snowflake.cli._plugins.connection.commands.ObjectManager")
def test_canary_connection_values_are_not_in_events(
    mock_om, mock_connect, runner, config_file
):
    config_text = dedent(
        f"""\
        [connections.default]
        account = "{CANARY}"
        user = "{CANARY}"
        password = "{CANARY}"
        """
    )
    with config_file(config_text) as path:
        result = runner.invoke_with_config_file(str(path), ["connection", "test"])
    assert result.exit_code == 0, result.output

    message = _result_message(mock_connect.mocked_ctx)
    _connection_spans_from_result(mock_connect.mocked_ctx).assert_clean()
    assert CANARY.lower() not in json.dumps(message).lower()
