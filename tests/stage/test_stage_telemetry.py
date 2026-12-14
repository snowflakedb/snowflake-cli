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
from snowflake.cli.api.cli_global_context import (
    get_cli_context,
    get_cli_context_manager,
)
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.metrics import CLIMetrics
from snowflake.connector import ProgrammingError

from tests_common.span_assert import CompletedSpans, span

CANARY = "canary_secret_xyz123"
COPY_PREFIX = "cmd.stage.copy."
EXECUTE_PREFIX = "cmd.stage.execute."
STAGE_MANAGER = "snowflake.cli._plugins.stage.manager.StageManager"


def _reset_metrics() -> None:
    get_cli_context_manager().metrics = CLIMetrics()


def _event_messages(mocked_ctx) -> list[dict]:
    batch = mocked_ctx._telemetry.try_add_log_to_batch  # noqa: SLF001
    return [call.args[0].to_dict()["message"] for call in batch.call_args_list]


def _last_event(mocked_ctx, event: TelemetryEvent) -> dict:
    matches = [m for m in _event_messages(mocked_ctx) if m.get("type") == event.value]
    assert matches, f"No {event.value} event recorded"
    return matches[-1]


def _privileges_error(
    message: str = "Insufficient privileges", errno: int = 3001
) -> ProgrammingError:
    return ProgrammingError(msg=message, errno=errno)


def _assert_canary_absent(mocked_ctx) -> None:
    dumped = json.dumps(_event_messages(mocked_ctx))
    assert CANARY.lower() not in dumped.lower()


@pytest.fixture(autouse=True)
def _fresh_metrics():
    _reset_metrics()
    yield


# ── snow stage copy (and snow dbt copy) ──────────────────────────────


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_copy_eager_upload_emits_upload_span(
    mock_execute, mock_connect, mock_cursor, runner, tmp_path
):
    local_file = tmp_path / "data.csv"
    local_file.write_text("a,b\n1,2\n", encoding="utf-8")
    mock_execute.return_value = mock_cursor(rows=[("data.csv",)], columns=["source"])

    result = runner.invoke(["stage", "copy", str(local_file), "@my_stage"])
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(COPY_PREFIX)
    spans.assert_exactly(span("cmd.stage.copy.upload"))
    spans.assert_clean()


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_copy_eager_upload_with_refresh_emits_upload_then_provision(
    mock_execute, mock_connect, mock_cursor, runner, tmp_path
):
    local_file = tmp_path / "data.csv"
    local_file.write_text("a,b\n1,2\n", encoding="utf-8")
    mock_execute.return_value = mock_cursor(rows=[("data.csv",)], columns=["source"])

    result = runner.invoke(["stage", "copy", str(local_file), "@my_stage", "--refresh"])
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(COPY_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.copy.upload"),
        span("cmd.stage.copy.provision"),
    )
    spans.assert_clean()


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_copy_recursive_single_file_takes_eager_upload_path(
    mock_execute, mock_connect, mock_cursor, runner, tmp_path
):
    local_file = tmp_path / "only.sql"
    local_file.write_text("select 1;\n", encoding="utf-8")
    mock_execute.return_value = mock_cursor(rows=[("only.sql",)], columns=["source"])

    result = runner.invoke(
        ["stage", "copy", str(local_file), "@my_stage", "--recursive", "--refresh"]
    )
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(COPY_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.copy.upload"),
        span("cmd.stage.copy.provision"),
    )
    spans.assert_clean()


@mock.patch(f"{STAGE_MANAGER}.put_recursive")
def test_copy_recursive_dir_without_refresh_uploads_in_render(
    mock_put_recursive, mock_connect, runner, tmp_path
):
    (tmp_path / "a.sql").write_text("select 1;\n", encoding="utf-8")
    running_in: list[str | None] = []

    def _gen(*_args, **_kwargs):
        current = get_cli_context().metrics.current_span
        running_in.append(current.name if current else None)
        yield {"source": "a.sql", "target": "@my_stage/a.sql", "status": "UPLOADED"}

    mock_put_recursive.side_effect = _gen

    result = runner.invoke(["stage", "copy", str(tmp_path), "@my_stage", "--recursive"])
    assert result.exit_code == 0, result.output
    assert running_in == ["core.output.render"]

    all_spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    all_spans.prefix(COPY_PREFIX).assert_len(exactly=0)
    all_spans.named("core.output.render").assert_len(exactly=1)
    all_spans.named("core.output.render").assert_clean()


@mock.patch(f"{STAGE_MANAGER}.refresh")
@mock.patch(f"{STAGE_MANAGER}.put_recursive")
def test_copy_recursive_dir_with_refresh_pins_provision_before_render(
    mock_put_recursive, mock_refresh, mock_connect, runner, tmp_path
):
    (tmp_path / "a.sql").write_text("select 1;\n", encoding="utf-8")
    events: list[tuple[str, str | None]] = []

    def _refresh(*_args, **_kwargs):
        current = get_cli_context().metrics.current_span
        events.append(("refresh", current.name if current else None))

    def _gen(*_args, **_kwargs):
        current = get_cli_context().metrics.current_span
        events.append(("upload", current.name if current else None))
        yield {"source": "a.sql", "target": "@my_stage/a.sql", "status": "UPLOADED"}

    mock_refresh.side_effect = _refresh
    mock_put_recursive.side_effect = _gen

    result = runner.invoke(
        ["stage", "copy", str(tmp_path), "@my_stage", "--recursive", "--refresh"]
    )
    assert result.exit_code == 0, result.output
    # Known ordering bug: refresh executes before CollectionResult iterates put_recursive.
    assert events == [
        ("refresh", "cmd.stage.copy.provision"),
        ("upload", "core.output.render"),
    ]

    all_spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    copy_spans = all_spans.prefix(COPY_PREFIX)
    copy_spans.assert_exactly(span("cmd.stage.copy.provision"))
    copy_spans.assert_clean()
    render_spans = all_spans.named("core.output.render")
    render_spans.assert_exactly(span("core.output.render"))
    render_spans.assert_clean()


@pytest.mark.parametrize(
    "args_kind",
    ["download", "download_recursive", "stage_to_stage"],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_copy_non_upload_modes_emit_no_copy_spans(
    mock_execute, mock_connect, mock_cursor, runner, tmp_path, args_kind
):
    if args_kind == "download":
        mock_execute.return_value = mock_cursor(rows=[("a.csv",)], columns=["file"])
        args = ["stage", "copy", "@my_stage/a.csv", str(tmp_path)]
    elif args_kind == "download_recursive":
        mock_execute.side_effect = [
            mock_cursor(rows=[{"name": "my_stage/a.csv"}], columns=["name"]),
            mock_cursor(rows=[("a.csv",)], columns=["file"]),
        ]
        args = ["stage", "copy", "@my_stage", str(tmp_path), "--recursive"]
    else:
        mock_execute.return_value = mock_cursor(rows=[("a.csv",)], columns=["file"])
        args = ["stage", "copy", "@stage_a/a.csv", "@stage_b/"]

    result = runner.invoke(args)
    assert result.exit_code == 0, result.output

    CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(COPY_PREFIX).assert_len(
        exactly=0
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_dbt_copy_upload_with_refresh_emits_stage_copy_spans(
    mock_execute, mock_connect, mock_cursor, runner, tmp_path
):
    local_file = tmp_path / "model.sql"
    local_file.write_text("select 1;\n", encoding="utf-8")
    mock_execute.return_value = mock_cursor(rows=[("model.sql",)], columns=["source"])

    result = runner.invoke(["dbt", "copy", str(local_file), "@my_stage", "--refresh"])
    assert result.exit_code == 0, result.output

    event = _last_event(mock_connect.mocked_ctx, TelemetryEvent.CMD_EXECUTION_RESULT)
    assert event[CLITelemetryField.COMMAND.value] == ["dbt", "copy"]
    spans = CompletedSpans.from_message(event).prefix(COPY_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.copy.upload"),
        span("cmd.stage.copy.provision"),
    )
    spans.assert_clean()


@mock.patch(f"{STAGE_MANAGER}.put")
def test_copy_upload_failure_recorded_on_upload_span(
    mock_put, mock_connect, runner, tmp_path
):
    local_file = tmp_path / "data.csv"
    local_file.write_text("a,b\n", encoding="utf-8")
    mock_put.side_effect = _privileges_error()

    result = runner.invoke(["stage", "copy", str(local_file), "@my_stage", "--refresh"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(COPY_PREFIX)
    spans.assert_exactly(span("cmd.stage.copy.upload"))
    spans.assert_error("cmd.stage.copy.upload", "ProgrammingError", code=3001)
    spans.assert_absent("cmd.stage.copy.provision")


@mock.patch(f"{STAGE_MANAGER}.refresh")
@mock.patch(f"{STAGE_MANAGER}.put")
def test_copy_refresh_failure_recorded_on_provision_span(
    mock_put, mock_refresh, mock_connect, mock_cursor, runner, tmp_path
):
    local_file = tmp_path / "data.csv"
    local_file.write_text("a,b\n", encoding="utf-8")
    mock_put.return_value = mock_cursor(rows=[("data.csv",)], columns=["source"])
    mock_refresh.side_effect = _privileges_error()

    result = runner.invoke(["stage", "copy", str(local_file), "@my_stage", "--refresh"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(COPY_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.copy.upload"),
        span("cmd.stage.copy.provision"),
    )
    spans.assert_clean("cmd.stage.copy.upload")
    spans.assert_error("cmd.stage.copy.provision", "ProgrammingError", code=3001)


@mock.patch(f"{STAGE_MANAGER}.put_recursive")
def test_copy_recursive_upload_failure_recorded_on_render_span(
    mock_put_recursive, mock_connect, runner, tmp_path
):
    (tmp_path / "a.sql").write_text("select 1;\n", encoding="utf-8")

    def _failing_gen(*_args, **_kwargs):
        yield from ()
        raise _privileges_error()

    mock_put_recursive.side_effect = _failing_gen

    result = runner.invoke(["stage", "copy", str(tmp_path), "@my_stage", "--recursive"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx)
    spans.prefix(COPY_PREFIX).assert_len(exactly=0)
    spans.assert_error("core.output.render", "ProgrammingError", code=3001)


def test_copy_externalbrowser_nests_connection_under_upload(
    mock_connect, mock_cursor, runner, tmp_path
):
    local_file = tmp_path / "data.csv"
    local_file.write_text("a,b\n", encoding="utf-8")
    mock_connect.mocked_ctx.cs = mock_cursor(rows=[("data.csv",)], columns=["source"])

    result = runner.invoke(
        [
            "stage",
            "copy",
            str(local_file),
            "@my_stage",
            "--authenticator",
            "externalbrowser",
        ]
    )
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.under("cmd.stage.copy.upload").assert_exactly(
        span("cmd.stage.copy.upload"),
        span("core.connection.open", parent="cmd.stage.copy.upload"),
        span("core.connection.resolve_params", parent="core.connection.open"),
        span("core.connection.authenticate", parent="core.connection.open"),
    )
    spans.under("cmd.stage.copy.upload").assert_clean()


@pytest.mark.parametrize(
    "failure_stage",
    [None, "upload", "provision", "recursive_render"],
)
def test_copy_canary_not_in_events(
    mock_connect, mock_cursor, runner, tmp_path, failure_stage
):
    canary_dir = tmp_path / CANARY
    canary_dir.mkdir()
    canary_file = canary_dir / f"{CANARY}.csv"
    canary_file.write_text(CANARY, encoding="utf-8")
    stage_arg = f"@{CANARY}"

    if failure_stage == "recursive_render":

        def _failing_gen(*_args, **_kwargs):
            yield from ()
            raise _privileges_error(f"Denied on {CANARY}")

        with mock.patch(f"{STAGE_MANAGER}.put_recursive", side_effect=_failing_gen):
            result = runner.invoke(
                ["stage", "copy", str(canary_dir), stage_arg, "--recursive"]
            )
        assert result.exit_code != 0, result.output
        CompletedSpans.from_error(mock_connect.mocked_ctx).assert_error(
            "core.output.render", "ProgrammingError", code=3001
        )
    elif failure_stage == "upload":
        with mock.patch(
            f"{STAGE_MANAGER}.put",
            side_effect=_privileges_error(f"Denied upload to {CANARY}"),
        ):
            result = runner.invoke(
                ["stage", "copy", str(canary_file), stage_arg, "--refresh"]
            )
        assert result.exit_code != 0, result.output
        CompletedSpans.from_error(mock_connect.mocked_ctx).assert_error(
            "cmd.stage.copy.upload", "ProgrammingError", code=3001
        )
    elif failure_stage == "provision":
        with (
            mock.patch(
                f"{STAGE_MANAGER}.put",
                return_value=mock_cursor(rows=[(CANARY,)], columns=["source"]),
            ),
            mock.patch(
                f"{STAGE_MANAGER}.refresh",
                side_effect=_privileges_error(f"Denied refresh on {CANARY}"),
            ),
        ):
            result = runner.invoke(
                ["stage", "copy", str(canary_file), stage_arg, "--refresh"]
            )
        assert result.exit_code != 0, result.output
        CompletedSpans.from_error(mock_connect.mocked_ctx).assert_error(
            "cmd.stage.copy.provision", "ProgrammingError", code=3001
        )
    else:
        with mock.patch(
            f"{STAGE_MANAGER}.execute_query",
            return_value=mock_cursor(rows=[(CANARY,)], columns=["source"]),
        ):
            result = runner.invoke(
                ["stage", "copy", str(canary_file), stage_arg, "--refresh"]
            )
        assert result.exit_code == 0, result.output
        CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(
            COPY_PREFIX
        ).assert_clean()

    _assert_canary_absent(mock_connect.mocked_ctx)


# ── snow stage execute (and snow git execute) ────────────────────────


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_execute_sql_only_emits_resolve_validate_process(
    mock_execute, mock_connect, mock_cursor, runner
):
    mock_execute.side_effect = [
        mock_cursor(
            rows=[{"name": "exe/s1.sql"}, {"name": "exe/s2.sql"}],
            columns=["name"],
        ),
        mock_cursor(rows=[{"1": 1}], columns=["1"]),
        mock_cursor(rows=[{"2": 2}], columns=["2"]),
    ]

    result = runner.invoke(["stage", "execute", "@exe"])
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.validate"),
        span("cmd.stage.execute.process"),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_absent(
        "cmd.stage.execute.resolve.temp_stage",
        "cmd.stage.execute.provision",
    )
    spans.assert_clean()


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._bootstrap_snowpark_execution_environment")
@mock.patch(f"{STAGE_MANAGER}.snowpark_session")
def test_stage_execute_with_python_adds_provision(
    mock_snowpark_session,
    mock_bootstrap,
    mock_execute,
    mock_connect,
    mock_cursor,
    runner,
):
    mock_execute.side_effect = [
        mock_cursor(
            rows=[{"name": "exe/s1.sql"}, {"name": "exe/p1.py"}],
            columns=["name"],
        ),
        mock_cursor(rows=[{"1": 1}], columns=["1"]),
    ]
    mock_bootstrap.return_value.return_value = "ok"

    result = runner.invoke(["stage", "execute", "@exe"])
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.validate"),
        span("cmd.stage.execute.provision"),
        span("cmd.stage.execute.process"),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_absent("cmd.stage.execute.resolve.temp_stage")
    spans.assert_clean()


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_git_execute_sql_only_adds_temp_stage_under_resolve(
    mock_execute, mock_connect, mock_cursor, runner
):
    mock_execute.side_effect = [
        mock_cursor(rows=[("created",)], columns=["status"]),
        mock_cursor(rows=[("copied",)], columns=["status"]),
        mock_cursor(rows=[{"name": "/s1.sql"}], columns=["name"]),
        mock_cursor(rows=[{"1": 1}], columns=["1"]),
    ]

    result = runner.invoke(["git", "execute", "@my_repo/branches/main/"])
    assert result.exit_code == 0, result.output

    event = _last_event(mock_connect.mocked_ctx, TelemetryEvent.CMD_EXECUTION_RESULT)
    assert event[CLITelemetryField.COMMAND.value] == ["git", "execute"]
    spans = CompletedSpans.from_message(event).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.validate"),
        span("cmd.stage.execute.process"),
        span(
            "cmd.stage.execute.resolve.temp_stage",
            parent="cmd.stage.execute.resolve",
        ),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_absent("cmd.stage.execute.provision")
    spans.assert_clean()


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._bootstrap_snowpark_execution_environment")
@mock.patch(f"{STAGE_MANAGER}.snowpark_session")
def test_git_execute_with_python_emits_full_tree(
    mock_snowpark_session,
    mock_bootstrap,
    mock_execute,
    mock_connect,
    mock_cursor,
    runner,
):
    mock_execute.side_effect = [
        mock_cursor(rows=[("created",)], columns=["status"]),
        mock_cursor(rows=[("copied",)], columns=["status"]),
        mock_cursor(rows=[{"name": "/s1.sql"}, {"name": "/p1.py"}], columns=["name"]),
        mock_cursor(rows=[{"1": 1}], columns=["1"]),
    ]
    mock_bootstrap.return_value.return_value = "ok"

    result = runner.invoke(["git", "execute", "@my_repo/branches/main/"])
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.validate"),
        span("cmd.stage.execute.provision"),
        span("cmd.stage.execute.process"),
        span(
            "cmd.stage.execute.resolve.temp_stage",
            parent="cmd.stage.execute.resolve",
        ),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_clean()


def test_stage_execute_invalid_stage_path_fails_in_resolve(mock_connect, runner):
    result = runner.invoke(["stage", "execute", "@"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(span("cmd.stage.execute.resolve"))
    spans.assert_error("cmd.stage.execute.resolve", "CliError")
    spans.assert_absent("cmd.stage.execute.resolve.list")


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_git_execute_temp_stage_failure_recorded_on_temp_stage_and_resolve(
    mock_execute, mock_connect, runner
):
    mock_execute.side_effect = _privileges_error()

    result = runner.invoke(["git", "execute", "@my_repo/branches/main/"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span(
            "cmd.stage.execute.resolve.temp_stage",
            parent="cmd.stage.execute.resolve",
        ),
    )
    spans.assert_error("cmd.stage.execute.resolve", "ProgrammingError", code=3001)
    spans.assert_error(
        "cmd.stage.execute.resolve.temp_stage",
        "ProgrammingError",
        code=3001,
        parent="cmd.stage.execute.resolve",
    )
    spans.assert_absent("cmd.stage.execute.resolve.list")


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_execute_list_failure_recorded_on_list_and_resolve(
    mock_execute, mock_connect, runner
):
    mock_execute.side_effect = _privileges_error()

    result = runner.invoke(["stage", "execute", "@exe"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_error("cmd.stage.execute.resolve", "ProgrammingError", code=3001)
    spans.assert_error(
        "cmd.stage.execute.resolve.list",
        "ProgrammingError",
        code=3001,
        parent="cmd.stage.execute.resolve",
    )
    spans.assert_absent("cmd.stage.execute.validate")


@pytest.mark.parametrize(
    "stage_path, listed_rows",
    [
        ("@exe", []),
        ("@exe/missing/*", [{"name": "exe/s1.sql"}]),
        ("@exe/readme.txt", [{"name": "exe/readme.txt"}]),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_execute_no_matching_files_fails_in_resolve_list(
    mock_execute, mock_connect, mock_cursor, runner, stage_path, listed_rows
):
    mock_execute.return_value = mock_cursor(rows=listed_rows, columns=["name"])

    result = runner.invoke(["stage", "execute", stage_path])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_error("cmd.stage.execute.resolve", "CliError")
    spans.assert_error(
        "cmd.stage.execute.resolve.list",
        "CliError",
        parent="cmd.stage.execute.resolve",
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_execute_invalid_variable_fails_in_validate(
    mock_execute, mock_connect, mock_cursor, runner
):
    mock_execute.return_value = mock_cursor(
        rows=[{"name": "exe/s1.sql"}], columns=["name"]
    )

    result = runner.invoke(["stage", "execute", "@exe", "-D", "missing_equals"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.validate"),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_clean("cmd.stage.execute.resolve", "cmd.stage.execute.resolve.list")
    spans.assert_error("cmd.stage.execute.validate", "ClickException")
    spans.assert_absent("cmd.stage.execute.process")


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._bootstrap_snowpark_execution_environment")
def test_stage_execute_provision_failure_recorded_on_provision(
    mock_bootstrap, mock_execute, mock_connect, mock_cursor, runner
):
    mock_execute.return_value = mock_cursor(
        rows=[{"name": "exe/p1.py"}], columns=["name"]
    )
    mock_bootstrap.side_effect = _privileges_error()

    result = runner.invoke(["stage", "execute", "@exe"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.validate"),
        span("cmd.stage.execute.provision"),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_clean(
        "cmd.stage.execute.resolve",
        "cmd.stage.execute.resolve.list",
        "cmd.stage.execute.validate",
    )
    spans.assert_error("cmd.stage.execute.provision", "ProgrammingError", code=3001)
    spans.assert_absent("cmd.stage.execute.process")


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_execute_sql_failure_break_recorded_on_process(
    mock_execute, mock_connect, mock_cursor, runner
):
    mock_execute.side_effect = [
        mock_cursor(rows=[{"name": "exe/s1.sql"}], columns=["name"]),
        _privileges_error("Object does not exist", errno=2003),
    ]

    result = runner.invoke(["stage", "execute", "@exe", "--on-error", "break"])
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.validate"),
        span("cmd.stage.execute.process"),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_clean(
        "cmd.stage.execute.resolve",
        "cmd.stage.execute.resolve.list",
        "cmd.stage.execute.validate",
    )
    spans.assert_error("cmd.stage.execute.process", "ProgrammingError", code=2003)


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._bootstrap_snowpark_execution_environment")
@mock.patch(f"{STAGE_MANAGER}.snowpark_session")
def test_stage_execute_python_failure_break_recorded_on_process(
    mock_snowpark_session,
    mock_bootstrap,
    mock_execute,
    mock_connect,
    mock_cursor,
    runner,
):
    from snowflake.snowpark.exceptions import SnowparkSQLException

    mock_execute.return_value = mock_cursor(
        rows=[{"name": "exe/p1.py"}], columns=["name"]
    )
    mock_bootstrap.return_value.side_effect = SnowparkSQLException("boom")

    with pytest.raises(SnowparkSQLException):
        runner.invoke(["stage", "execute", "@exe", "--on-error", "break"])

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.validate"),
        span("cmd.stage.execute.provision"),
        span("cmd.stage.execute.process"),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_clean(
        "cmd.stage.execute.resolve",
        "cmd.stage.execute.resolve.list",
        "cmd.stage.execute.validate",
        "cmd.stage.execute.provision",
    )
    spans.assert_error("cmd.stage.execute.process", "SnowparkSQLException")


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._bootstrap_snowpark_execution_environment")
@mock.patch(f"{STAGE_MANAGER}.snowpark_session")
def test_stage_execute_continue_on_error_completes_process_cleanly(
    mock_snowpark_session,
    mock_bootstrap,
    mock_execute,
    mock_connect,
    mock_cursor,
    runner,
):
    from snowflake.snowpark.exceptions import SnowparkSQLException

    mock_execute.side_effect = [
        mock_cursor(
            rows=[{"name": "exe/s1.sql"}, {"name": "exe/p1.py"}],
            columns=["name"],
        ),
        _privileges_error("SQL error", errno=2003),
    ]
    mock_bootstrap.return_value.side_effect = SnowparkSQLException("Python error")

    result = runner.invoke(["stage", "execute", "@exe", "--on-error", "continue"])
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(EXECUTE_PREFIX)
    spans.assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.validate"),
        span("cmd.stage.execute.provision"),
        span("cmd.stage.execute.process"),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
    )
    spans.assert_clean()


def test_stage_execute_externalbrowser_nests_connection_under_resolve_list(
    mock_connect, mock_cursor, runner
):
    mock_connect.mocked_ctx.cs = mock_cursor(
        rows=[{"name": "exe/s1.sql"}], columns=["name"]
    )

    result = runner.invoke(
        ["stage", "execute", "@exe", "--authenticator", "externalbrowser"]
    )
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.under("cmd.stage.execute.resolve").assert_exactly(
        span("cmd.stage.execute.resolve"),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
        span("core.connection.open", parent="cmd.stage.execute.resolve.list"),
        span("core.connection.resolve_params", parent="core.connection.open"),
        span("core.connection.authenticate", parent="core.connection.open"),
    )
    spans.under("cmd.stage.execute.resolve").assert_clean()


def test_git_execute_externalbrowser_nests_connection_under_temp_stage(
    mock_connect, mock_cursor, runner
):
    mock_connect.mocked_ctx.cs = mock_cursor(
        rows=[{"name": "/s1.sql"}], columns=["name"]
    )

    result = runner.invoke(
        [
            "git",
            "execute",
            "@my_repo/branches/main/",
            "--authenticator",
            "externalbrowser",
        ]
    )
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.under("cmd.stage.execute.resolve").assert_exactly(
        span("cmd.stage.execute.resolve"),
        span(
            "cmd.stage.execute.resolve.temp_stage",
            parent="cmd.stage.execute.resolve",
        ),
        span("cmd.stage.execute.resolve.list", parent="cmd.stage.execute.resolve"),
        span(
            "core.connection.open",
            parent="cmd.stage.execute.resolve.temp_stage",
        ),
        span("core.connection.resolve_params", parent="core.connection.open"),
        span("core.connection.authenticate", parent="core.connection.open"),
    )
    spans.under("cmd.stage.execute.resolve").assert_clean()


@pytest.mark.parametrize(
    "failure_phase",
    [None, "temp_stage", "list", "validate", "provision", "process"],
)
def test_execute_canary_not_in_events(mock_connect, mock_cursor, runner, failure_phase):
    if failure_phase == "temp_stage":
        with mock.patch(
            f"{STAGE_MANAGER}.execute_query",
            side_effect=_privileges_error(f"Denied temp stage for {CANARY}"),
        ):
            result = runner.invoke(
                ["git", "execute", f"@{CANARY}/branches/main/", "-D", f"k={CANARY}"]
            )
        assert result.exit_code != 0, result.output
        CompletedSpans.from_error(mock_connect.mocked_ctx).assert_error(
            "cmd.stage.execute.resolve.temp_stage", "ProgrammingError", code=3001
        )
    elif failure_phase == "list":
        with mock.patch(
            f"{STAGE_MANAGER}.execute_query",
            side_effect=_privileges_error(f"Denied LS on {CANARY}"),
        ):
            result = runner.invoke(
                ["stage", "execute", f"@{CANARY}", "-D", f"k={CANARY}"]
            )
        assert result.exit_code != 0, result.output
        CompletedSpans.from_error(mock_connect.mocked_ctx).assert_error(
            "cmd.stage.execute.resolve.list", "ProgrammingError", code=3001
        )
    elif failure_phase == "validate":
        with mock.patch(
            f"{STAGE_MANAGER}.execute_query",
            return_value=mock_cursor(
                rows=[{"name": f"{CANARY}/{CANARY}.sql"}], columns=["name"]
            ),
        ):
            result = runner.invoke(["stage", "execute", f"@{CANARY}", "-D", CANARY])
        assert result.exit_code != 0, result.output
        CompletedSpans.from_error(mock_connect.mocked_ctx).assert_error(
            "cmd.stage.execute.validate", "ClickException"
        )
    elif failure_phase == "provision":
        with (
            mock.patch(
                f"{STAGE_MANAGER}.execute_query",
                return_value=mock_cursor(
                    rows=[{"name": f"{CANARY}/{CANARY}.py"}], columns=["name"]
                ),
            ),
            mock.patch(
                f"{STAGE_MANAGER}._bootstrap_snowpark_execution_environment",
                side_effect=CliError(f"Missing snowpark for {CANARY}"),
            ),
        ):
            result = runner.invoke(
                ["stage", "execute", f"@{CANARY}", "-D", f"k={CANARY}"]
            )
        assert result.exit_code != 0, result.output
        CompletedSpans.from_error(mock_connect.mocked_ctx).assert_error(
            "cmd.stage.execute.provision", "CliError"
        )
    elif failure_phase == "process":
        with mock.patch(
            f"{STAGE_MANAGER}.execute_query",
            side_effect=[
                mock_cursor(
                    rows=[{"name": f"{CANARY}/{CANARY}.sql"}], columns=["name"]
                ),
                _privileges_error(f"Failed SQL in {CANARY}", errno=2003),
            ],
        ):
            result = runner.invoke(
                ["stage", "execute", f"@{CANARY}", "-D", f"k={CANARY}"]
            )
        assert result.exit_code != 0, result.output
        CompletedSpans.from_error(mock_connect.mocked_ctx).assert_error(
            "cmd.stage.execute.process", "ProgrammingError", code=2003
        )
    else:
        with (
            mock.patch(
                f"{STAGE_MANAGER}.execute_query",
                side_effect=[
                    mock_cursor(
                        rows=[
                            {"name": f"{CANARY}/{CANARY}.sql"},
                            {"name": f"{CANARY}/{CANARY}.py"},
                        ],
                        columns=["name"],
                    ),
                    mock_cursor(rows=[{"1": 1}], columns=["1"]),
                ],
            ),
            mock.patch(
                f"{STAGE_MANAGER}._bootstrap_snowpark_execution_environment"
            ) as mock_bootstrap,
            mock.patch(f"{STAGE_MANAGER}.snowpark_session"),
        ):
            mock_bootstrap.return_value.return_value = "ok"
            result = runner.invoke(
                ["stage", "execute", f"@{CANARY}", "-D", f"k='{CANARY}'"]
            )
        assert result.exit_code == 0, result.output
        CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(
            EXECUTE_PREFIX
        ).assert_clean()

    _assert_canary_absent(mock_connect.mocked_ctx)
