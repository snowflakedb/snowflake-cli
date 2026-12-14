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
import yaml
from snowflake.cli._plugins.dbt.constants import (
    PROFILES_FILENAME,
    SUPPORTED_DBT_VERSIONS_QUERY,
)
from snowflake.cli.api.cli_global_context import get_cli_context_manager
from snowflake.cli.api.metrics import CLIMetrics, CLIMetricsSpan
from snowflake.connector import ProgrammingError

from tests_common.span_assert import CompletedSpans, span

CANARY = "canary_secret_xyz123"
PREFIX = "cmd.dbt.deploy."
PUT_RECURSIVE = "snowflake.cli._plugins.stage.manager.StageManager.put_recursive"
TEMPLATED_ROLE = "{{ env_var('DBT_ROLE') }}"
SUPPORTED_VERSION = "1.9.4"
INVALID_V2_YML = "definition_version: '2'\nnot_a_field: true\n"

VALIDATE = "cmd.dbt.deploy.validate"
ROLE = "cmd.dbt.deploy.validate.role"
DBT_VERSION = "cmd.dbt.deploy.validate.dbt_version"
UPLOAD = "cmd.dbt.deploy.upload"
STAGE = "cmd.dbt.deploy.upload.stage"
PROVISION = "cmd.dbt.deploy.provision"
DESCRIBE = "cmd.dbt.deploy.provision.describe"

DESCRIBE_COLUMNS = [
    "default_target",
    "default_environment",
    "external_access_integrations",
    "dbt_version",
    "default_writeback",
    "auto_compile",
]


def _privileges_error() -> ProgrammingError:
    return ProgrammingError(msg="Insufficient privileges", errno=3001)


def _not_found_error() -> ProgrammingError:
    return ProgrammingError(
        msg="DBT PROJECT 'P' does not exist or not authorized.", errno=2003
    )


class _Sql:
    """Answers or fails each query on the mocked connection by its prefix."""

    def __init__(self, ctx, mock_cursor):
        self._ctx = ctx
        self._mock_cursor = mock_cursor
        self._responses: dict[str, object] = {}
        ctx.execute_string = self._execute
        self.answer("select current_role()", [("MOCKROLE",)], ["role"])
        self.answer(
            SUPPORTED_DBT_VERSIONS_QUERY,
            [(json.dumps([{"dbt_version": SUPPORTED_VERSION}]),)],
            ["versions"],
        )
        self.fail("describe dbt project", _not_found_error())

    def answer(self, prefix: str, rows: list, columns: list) -> None:
        self._responses[prefix.lower()] = self._mock_cursor(rows, columns)

    def fail(self, prefix: str, error: BaseException) -> None:
        self._responses[prefix.lower()] = error

    def _execute(self, query: str, **kwargs):
        self._ctx.queries.append(query)
        self._ctx.kwargs.append(kwargs)
        lowered = query.strip().lower()
        for prefix, response in self._responses.items():
            if lowered.startswith(prefix):
                if isinstance(response, BaseException):
                    raise response
                return (response,)
        return (self._ctx.cs,)


def _uploaded(*_args, **_kwargs):
    yield {"source": "m.sql", "target": "m.sql", "status": "UPLOADED"}


def _failing_upload(*_args, **_kwargs):
    yield from ()
    raise _privileges_error()


def _write_project(
    directory: Path,
    *,
    role: str = "test_role",
    profile: str = "dev",
    target: str = "local",
) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "dbt_project.yml").write_text(
        yaml.dump({"profile": profile}), encoding="utf-8"
    )
    profiles = {
        profile: {
            "target": target,
            "outputs": {
                target: {
                    "database": "testdb",
                    "role": role,
                    "schema": "test_schema",
                    "type": "snowflake",
                }
            },
        }
    }
    (directory / PROFILES_FILENAME).write_text(yaml.dump(profiles), encoding="utf-8")
    (directory / "models").mkdir(exist_ok=True)
    (directory / "models" / "m.sql").write_text("select 1", encoding="utf-8")
    return directory


def _messages(mocked_ctx) -> list[dict]:
    batch = mocked_ctx._telemetry.try_add_log_to_batch  # noqa: SLF001
    return [call.args[0].to_dict()["message"] for call in batch.call_args_list]


def _deploy(runner, project: Path, *args: str, name: str = "TEST_PIPELINE"):
    return runner.invoke(["dbt", "deploy", name, f"--source={project}", *args])


@pytest.fixture(autouse=True)
def _fresh_metrics():
    get_cli_context_manager().metrics = CLIMetrics()
    yield


@pytest.fixture
def sql(mock_connect, mock_cursor):
    return _Sql(mock_connect.mocked_ctx, mock_cursor)


@pytest.fixture
def mock_upload():
    with mock.patch(PUT_RECURSIVE, side_effect=_uploaded) as _fixture:
        yield _fixture


@pytest.fixture
def project(tmp_path) -> Path:
    return _write_project(tmp_path / "project")


# ── Success paths ─────────────────────────────────────────────────────


def test_create_emits_every_phase_and_step(
    sql, mock_upload, mock_connect, runner, project
):
    result = _deploy(runner, project)
    assert result.exit_code == 0, result.output
    assert any(
        q.startswith("CREATE DBT PROJECT") for q in mock_connect.mocked_ctx.queries
    )

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(UPLOAD),
        span(PROVISION),
        span(ROLE, parent=VALIDATE),
        span(STAGE, parent=UPLOAD),
        span(DESCRIBE, parent=PROVISION),
    )
    spans.assert_clean()


def test_alter_of_existing_project_emits_the_same_tree(
    sql, mock_upload, mock_connect, runner, project
):
    sql.answer(
        "describe dbt project",
        [("local", None, None, SUPPORTED_VERSION, "false", "true")],
        DESCRIBE_COLUMNS,
    )

    result = _deploy(runner, project)
    assert result.exit_code == 0, result.output
    assert any(
        q.startswith("ALTER DBT PROJECT") and "ADD VERSION" in q
        for q in mock_connect.mocked_ctx.queries
    )

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(UPLOAD),
        span(PROVISION),
        span(ROLE, parent=VALIDATE),
        span(STAGE, parent=UPLOAD),
        span(DESCRIBE, parent=PROVISION),
    )
    spans.assert_clean()


def test_force_skips_describe(sql, mock_upload, mock_connect, runner, project):
    result = _deploy(runner, project, "--force")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(UPLOAD),
        span(PROVISION),
        span(ROLE, parent=VALIDATE),
        span(STAGE, parent=UPLOAD),
    )
    spans.assert_clean()


def test_dbt_version_adds_version_step(sql, mock_upload, mock_connect, runner, project):
    result = _deploy(runner, project, f"--dbt-version={SUPPORTED_VERSION}")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(UPLOAD),
        span(PROVISION),
        span(ROLE, parent=VALIDATE),
        span(DBT_VERSION, parent=VALIDATE),
        span(STAGE, parent=UPLOAD),
        span(DESCRIBE, parent=PROVISION),
    )
    spans.assert_clean()


def test_templated_role_skips_role_step(
    sql, mock_upload, mock_connect, runner, tmp_path
):
    project = _write_project(tmp_path / "project", role=TEMPLATED_ROLE)

    result = _deploy(runner, project)
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(UPLOAD),
        span(PROVISION),
        span(STAGE, parent=UPLOAD),
        span(DESCRIBE, parent=PROVISION),
    )
    spans.assert_clean()


# ── Failure paths ─────────────────────────────────────────────────────


def test_missing_dbt_project_fails_validate(
    sql, mock_upload, mock_connect, runner, tmp_path
):
    empty = tmp_path / "empty"
    empty.mkdir()

    result = _deploy(runner, empty)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(span(VALIDATE))
    spans.assert_error(VALIDATE, "CliError")


def test_denied_role_keeps_server_error_on_role_step(
    sql, mock_upload, mock_connect, runner, project
):
    sql.fail("use role", _privileges_error())

    result = _deploy(runner, project)
    assert result.exit_code == 1, result.output
    assert "Role 'test_role' does not exist or is not accessible." in result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(span(VALIDATE), span(ROLE, parent=VALIDATE))
    spans.assert_error(ROLE, "ProgrammingError", code=3001)
    spans.assert_error(VALIDATE, "CliError")


def test_failed_version_read_keeps_server_error_on_version_step(
    sql, mock_upload, mock_connect, runner, project
):
    sql.fail(SUPPORTED_DBT_VERSIONS_QUERY, _privileges_error())

    result = _deploy(runner, project, f"--dbt-version={SUPPORTED_VERSION}")
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(ROLE, parent=VALIDATE),
        span(DBT_VERSION, parent=VALIDATE),
    )
    spans.assert_error(DBT_VERSION, "ProgrammingError", code=3001)
    spans.assert_error(VALIDATE, "CliError")
    spans.assert_clean(ROLE)


def test_unsupported_version_fails_validate_after_a_clean_read(
    sql, mock_upload, mock_connect, runner, project
):
    result = _deploy(runner, project, "--dbt-version=0.0.1")
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(ROLE, parent=VALIDATE),
        span(DBT_VERSION, parent=VALIDATE),
    )
    spans.assert_error(VALIDATE, "CliArgumentError")
    spans.assert_clean(ROLE, DBT_VERSION)


def test_failed_temporary_stage_fails_stage_step(
    sql, mock_upload, mock_connect, runner, project
):
    sql.fail("create temporary stage", _privileges_error())

    result = _deploy(runner, project)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(UPLOAD),
        span(ROLE, parent=VALIDATE),
        span(STAGE, parent=UPLOAD),
    )
    spans.assert_error(STAGE, "ProgrammingError", code=3001)
    spans.assert_error(UPLOAD, "ProgrammingError", code=3001)
    spans.assert_clean(VALIDATE, ROLE)
    mock_upload.assert_not_called()


def test_failed_file_upload_fails_upload_after_a_clean_stage(
    sql, mock_connect, runner, project
):
    with mock.patch(PUT_RECURSIVE, side_effect=_failing_upload):
        result = _deploy(runner, project)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(UPLOAD),
        span(ROLE, parent=VALIDATE),
        span(STAGE, parent=UPLOAD),
    )
    spans.assert_error(UPLOAD, "ProgrammingError", code=3001)
    spans.assert_clean(VALIDATE, ROLE, STAGE)


def test_failed_describe_fails_describe_step(
    sql, mock_upload, mock_connect, runner, project
):
    sql.fail("describe dbt project", _privileges_error())

    result = _deploy(runner, project)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(UPLOAD),
        span(PROVISION),
        span(ROLE, parent=VALIDATE),
        span(STAGE, parent=UPLOAD),
        span(DESCRIBE, parent=PROVISION),
    )
    spans.assert_error(DESCRIBE, "ProgrammingError", code=3001)
    spans.assert_error(PROVISION, "ProgrammingError", code=3001)
    spans.assert_clean(VALIDATE, ROLE, UPLOAD, STAGE)


def test_failed_create_fails_provision_after_a_clean_describe(
    sql, mock_upload, mock_connect, runner, project
):
    sql.fail("create dbt project", _privileges_error())

    result = _deploy(runner, project)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(UPLOAD),
        span(PROVISION),
        span(ROLE, parent=VALIDATE),
        span(STAGE, parent=UPLOAD),
        span(DESCRIBE, parent=PROVISION),
    )
    spans.assert_error(PROVISION, "ProgrammingError", code=3001)
    spans.assert_clean(VALIDATE, ROLE, UPLOAD, STAGE, DESCRIBE)


def test_failed_add_version_fails_provision(
    sql, mock_upload, mock_connect, runner, project
):
    sql.answer(
        "describe dbt project",
        [("local", None, None, SUPPORTED_VERSION, "false", "true")],
        DESCRIBE_COLUMNS,
    )
    sql.fail("alter dbt project", _privileges_error())

    result = _deploy(runner, project)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(UPLOAD),
        span(PROVISION),
        span(ROLE, parent=VALIDATE),
        span(STAGE, parent=UPLOAD),
        span(DESCRIBE, parent=PROVISION),
    )
    spans.assert_error(PROVISION, "ProgrammingError", code=3001)
    spans.assert_clean(VALIDATE, ROLE, UPLOAD, STAGE, DESCRIBE)


# ── Canary ────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "fail_at",
    [None, "use role", "create temporary stage", "upload", "describe dbt project"],
)
def test_canary_values_are_not_in_events(sql, mock_connect, runner, tmp_path, fail_at):
    project = _write_project(
        tmp_path / CANARY, role=CANARY, profile=CANARY, target=CANARY
    )
    if fail_at not in (None, "upload"):
        sql.fail(fail_at, _privileges_error())
    upload = _failing_upload if fail_at == "upload" else _uploaded

    with mock.patch(PUT_RECURSIVE, side_effect=upload):
        result = _deploy(
            runner, project, f"--default-target={CANARY}", name=CANARY.upper()
        )
    assert (result.exit_code == 0) == (fail_at is None), result.output

    dumped = json.dumps(_messages(mock_connect.mocked_ctx))
    assert PREFIX in dumped
    assert CANARY.lower() not in dumped.lower()


# ── Path D (design §6.6, test 3) ──────────────────────────────────────


@pytest.mark.parametrize(
    "role, args, first_query_span",
    [
        pytest.param(TEMPLATED_ROLE, [], STAGE, id="templated_role"),
        pytest.param("test_role", [], ROLE, id="literal_role"),
        pytest.param(
            TEMPLATED_ROLE,
            [f"--dbt-version={SUPPORTED_VERSION}"],
            DBT_VERSION,
            id="dbt_version",
        ),
    ],
)
def test_path_d_broken_project_is_not_reloaded_under_lazy_connection(
    sql,
    mock_upload,
    mock_connect,
    runner,
    tmp_path,
    temporary_directory,
    role,
    args,
    first_query_span,
):
    Path("snowflake.yml").write_text(INVALID_V2_YML, encoding="utf-8")
    project = _write_project(tmp_path / "project", role=role)

    result = _deploy(runner, project, "--authenticator", "externalbrowser", *args)
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx)
    spans.assert_parent("core.connection.open", first_query_span)
    spans.assert_parent("core.connection.authenticate", "core.connection.open")
    assert max(s[CLIMetricsSpan.SPAN_DEPTH_KEY] for s in spans) == 4

    loads = spans.named("core.project.load")
    loads.assert_len(exactly=1)
    loads.assert_each(parent=None, error="SchemaValidationError")
    (load,) = loads
    children = {
        s[CLIMetricsSpan.NAME_KEY]
        for s in spans
        if s[CLIMetricsSpan.PARENT_ID_KEY] == load[CLIMetricsSpan.ID_KEY]
    }
    assert {"core.project.read", "core.project.render"} <= children
