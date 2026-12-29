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

"""These tests verify that the CLI runs work as expected."""

from __future__ import annotations

import json
import os
import platform
import sys
import typing as t
from pathlib import Path
from unittest import mock

import pytest
import snowflake.connector
from click import Command
from snowflake.cli import __about__
from snowflake.cli.__about__ import CLIInstallationSource
from snowflake.cli._app.cli_app import _connector_version
from typer.core import TyperArgument, TyperOption


@pytest.mark.parametrize(
    "argv, expected",
    [
        (["--config-file", "custom.toml", "stage", "copy"], True),
        (["--config-file=custom.toml", "--no-auto-upgrade", "stage", "copy"], True),
        (["--config-file", "stage", "copy"], False),
        (["stage", "list-files"], False),
        (["sql", "-q", "stage", "copy"], False),
    ],
)
def test_stage_copy_command_detection(argv, expected):
    from snowflake.cli._app.main_typer import _is_stage_copy

    assert _is_stage_copy(argv) is expected


@pytest.mark.parametrize("pattern", ["*.txt", "sites/**"])
def test_copy_keeps_local_glob_in_sys_argv(app_factory, tmp_path, monkeypatch, pattern):
    from snowflake.cli._plugins.stage import commands

    monkeypatch.chdir(tmp_path)
    directory = tmp_path / Path(pattern).parent
    directory.mkdir(exist_ok=True)
    for name in ("one.txt", "two.txt"):
        (directory / name).touch()
    # Explicit args (including CliRunner) bypass Click's Windows expansion.
    monkeypatch.setattr(sys, "argv", ["snow", "stage", "copy", pattern, "@stage"])
    app = app_factory.create_or_get_app()
    with mock.patch.object(
        commands, "_put", return_value=commands.CollectionResult([])
    ) as put:
        app(standalone_mode=False)

    put.assert_called_once()
    assert put.call_args.kwargs["source_path"] == Path(pattern)
    assert put.call_args.kwargs["destination_path"] == "@stage"


def test_help_option(runner):
    result = runner.invoke(["--help"])
    assert result.exit_code == 0


def test_streamlit_help(runner):
    result = runner.invoke(["streamlit", "--help"], catch_exceptions=False)
    assert result.exit_code == 0, result.output


@pytest.mark.filterwarnings("ignore:Bad owner or permissions")
@mock.patch("snowflake.connector.connect")
@mock.patch.dict(os.environ, {}, clear=True)
def test_custom_config_path(mock_conn, runner, mock_cursor):
    config_file = Path(__file__).parent / "test.toml"
    mock_conn.return_value.execute_stream.return_value = [
        None,
        mock_cursor(["row"], []),
    ]
    result = runner.invoke_with_config_file(
        config_file,
        ["object", "list", "warehouse"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    mock_conn.assert_called_once_with(
        application="SNOWCLI.OBJECT.LIST",
        database="db_for_test",
        schema="test_public",
        role="test_role",
        warehouse="xs",
        password="dummy_password",
        application_name="snowcli",
    )


@mock.patch.dict(os.environ, {"SNOWFLAKE_HOME": "FooBar"}, clear=True)
def test_info_callback(runner, config_manager):
    result = runner.invoke(["--info"])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload == [
        {"key": "version", "value": "0.0.0-test_patched"},
        {"key": "default_config_file_path", "value": str(config_manager.file_path)},
        {"key": "python_version", "value": sys.version},
        {"key": "system_info", "value": platform.platform()},
        {"key": "installation_source", "value": "pypi"},
        {
            "key": "feature_flags",
            "value": {"dummy_flag": True, "wrong_type_flag": "UNKNOWN"},
        },
        {"key": "SNOWFLAKE_HOME", "value": "FooBar"},
        {
            "key": "snowflake_connector_python_version",
            "value": snowflake.connector.__version__,
        },
    ]


@mock.patch.dict(os.environ, {"SNOWFLAKE_HOME": "FooBar"}, clear=True)
def test_info_callback_direct_install(runner, config_manager, monkeypatch):
    monkeypatch.setattr(
        __about__, "INSTALLATION_SOURCE", CLIInstallationSource.SNOWFLAKE_MANAGED
    )
    result = runner.invoke(["--info"])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert {"key": "installation_source", "value": "direct-install"} in payload


def test_connector_version_unknown_when_import_fails():
    with mock.patch.dict(sys.modules, {"snowflake.connector": None}):
        assert _connector_version() == "unknown"


@mock.patch.dict(os.environ, {"SNOWFLAKE_HOME": "FooBar"}, clear=True)
def test_info_callback_unknown_connector_version_when_missing(runner, config_manager):
    with mock.patch.object(snowflake.connector, "__version__", None):
        result = runner.invoke(["--info"])
        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        assert payload[-1] == {
            "key": "snowflake_connector_python_version",
            "value": "unknown",
        }


def test_version_callback_has_no_installation_source(runner):
    result = runner.invoke(["--version"])
    assert result.exit_code == 0, result.output
    assert result.output.startswith("Snowflake CLI version: 0.0.0-test_patched")
    assert "snowflake-managed" not in result.output
    assert "direct-install" not in result.output
    assert "(pypi)" not in result.output
    assert "(binary)" not in result.output


def test_docs_callback(runner):
    result = runner.invoke(["--docs"])
    assert result.exit_code == 0, result.output


def test_structure_callback_emits_json_catalog(runner):
    result = runner.invoke(["--structure"])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["name"] == "snow"
    assert payload["help"]

    command_names = {command["name"] for command in payload["commands"]}
    assert {"connection", "sql", "app"} <= command_names
    assert "docs" not in command_names

    root_flags = {
        flag for option in payload.get("options", []) for flag in option["flags"]
    }
    assert "--structure" in root_flags
    assert "--info" in root_flags
    assert "--docs" not in root_flags

    connection = next(
        command for command in payload["commands"] if command["name"] == "connection"
    )
    list_cmd = next(
        command for command in connection["commands"] if command["name"] == "list"
    )
    list_flags = {flag for option in list_cmd["options"] for flag in option["flags"]}
    assert "--format" in list_flags
    format_option = next(
        option for option in list_cmd["options"] if option["name"] == "format"
    )
    assert format_option["choices"] == ["TABLE", "JSON", "JSON_EXT", "CSV", "PLAIN"]
    assert list_cmd["help"]

    dbt = next(command for command in payload["commands"] if command["name"] == "dbt")
    deploy = next(command for command in dbt["commands"] if command["name"] == "deploy")
    auto_compile = next(
        option for option in deploy["options"] if option["name"] == "auto_compile"
    )
    assert auto_compile["flags"] == ["--auto-compile", "--no-auto-compile"]


def test_all_commands_have_proper_documentation(runner, get_click_context):
    # invoke any command to populate app context (plugins registration)
    runner.invoke("--help")

    errors = []

    def _check(command: Command, path: t.Optional[t.List] = None):
        path = path or []
        if hasattr(command, "commands"):
            for command_name, command_info in command.commands.items():
                _check(command_info, [*path, command_name])
        else:
            # This is end command
            if not command.help:
                errors.append(
                    f"Command `snow {' '.join(path)}` is missing help in docstring"
                )

            long_options = []
            for param in command.params:
                is_argument = isinstance(param, TyperArgument)

                long_options = [opt for opt in param.opts if opt.startswith("--")]
                if not is_argument and len(long_options) == 0:
                    errors.append(
                        f"Command `snow {' '.join(path)}` is missing --long option for `{param.name}` option"
                    )

                if not param.help:  # type: ignore
                    if is_argument:
                        errors.append(
                            f"Command `snow {' '.join(path)}` is missing help for `{param.name}` argument"
                        )
                    else:
                        errors.append(
                            f"Command `snow {' '.join(path)}` is missing help for `{param.name}` option"
                        )

    _check(get_click_context().command)

    assert len(errors) == 0, "\n".join(errors)


def test_if_there_are_no_option_duplicates(runner, get_click_context):
    runner.invoke("--help")

    duplicates = {}

    def _check(command: Command, path: t.Optional[t.List] = None):
        path = path or ["snow"]

        if duplicated_params := check_options_for_duplicates(command.params):
            duplicates[" ".join(path)] = duplicated_params

        if hasattr(command, "commands"):
            for command_name, command_info in command.commands.items():
                _check(command_info, [*path, command_name])

    def check_options_for_duplicates(params: t.List[TyperOption]) -> t.Set[str]:
        flags = [flag for param in params for flag in param.opts]
        return set([flag for flag in flags if (flags.count(flag) > 1)])

    _check(get_click_context().command)

    assert duplicates == {}, "\n".join(duplicates)


def test_apply_stdout_encoding_from_env_valid(monkeypatch):
    """_apply_stdout_encoding_from_env applies a valid codec without warnings."""
    monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_STDOUT", "utf-8")
    mock_stdout = mock.MagicMock()
    monkeypatch.setattr("sys.stdout", mock_stdout)

    from snowflake.cli._app.__main__ import _apply_stdout_encoding_from_env

    _apply_stdout_encoding_from_env()

    mock_stdout.reconfigure.assert_called_once_with(encoding="utf-8")


def test_apply_stdout_encoding_from_env_invalid_skips(monkeypatch):
    """_apply_stdout_encoding_from_env silently skips reconfigure for invalid codecs."""
    monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_STDOUT", "not-a-real-encoding")
    mock_stdout = mock.MagicMock()
    monkeypatch.setattr("sys.stdout", mock_stdout)

    from snowflake.cli._app.__main__ import _apply_stdout_encoding_from_env

    _apply_stdout_encoding_from_env()

    mock_stdout.reconfigure.assert_not_called()


def test_apply_stdout_encoding_from_env_unset_is_noop(monkeypatch):
    """_apply_stdout_encoding_from_env does nothing when the env var is absent."""
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_STDOUT", raising=False)
    mock_stdout = mock.MagicMock()
    monkeypatch.setattr("sys.stdout", mock_stdout)

    from snowflake.cli._app.__main__ import _apply_stdout_encoding_from_env

    _apply_stdout_encoding_from_env()

    mock_stdout.reconfigure.assert_not_called()


@pytest.mark.skip("Causes fails in specific tests order - SNOW-1057111")
def test_fail_command_when_default_config_has_too_wide_permissions(
    snowflake_home: Path,
    runner,
):
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(0o777)

    result = runner.super_invoke(["sql", "-q", "select 1"])

    assert result.exit_code == 1, result.output
    assert result.output.__contains__("Error")
    assert result.output.__contains__("Configuration file")
