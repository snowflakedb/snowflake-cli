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
import json
import logging
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from textwrap import dedent
from unittest import mock

import pytest
from snowflake.cli._plugins.sql.manager import SqlManager
from snowflake.cli._plugins.sql.snowsql_templating import transpile_snowsql_templates
from snowflake.cli._plugins.sql.statement_reader import CompiledStatement
from snowflake.cli.api.cli_global_context import (
    get_cli_context,
    get_cli_context_manager,
)
from snowflake.cli.api.constants import ObjectType
from snowflake.cli.api.exceptions import (
    CliArgumentError,
    CliSqlError,
    ShowSpecificObjectMultipleRowsError,
    SnowflakeSQLExecutionError,
)
from snowflake.cli.api.identifiers import FQN
from snowflake.cli.api.output.formats import OutputFormat
from snowflake.cli.api.project.util import identifier_to_show_like_pattern
from snowflake.cli.api.rendering.sql_templates import SQLTemplateSyntaxConfig
from snowflake.cli.api.sql_execution import SqlExecutionMixin, VerboseCursor
from snowflake.connector.cursor import DictCursor

from tests.testing_utils.result_assertions import assert_that_result_is_usage_error


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_execute_query(mock_execute, runner, mock_cursor):
    mock_execute.return_value = (mock_cursor(["row"], []) for _ in range(1))

    result = runner.invoke(["sql", "-q", "query"])

    assert result.exit_code == 0
    mock_execute.assert_called_once_with("query", cursor_class=VerboseCursor)


def _plain_sql_cursor(mock_execute, mock_cursor):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))


def _assert_plain_select_output(output: str) -> None:
    assert "n\n1\n" in output
    assert "|" not in output
    assert "+" not in output


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_set_output_format_plain(mock_execute, mock_connect, runner, mock_cursor):
    _plain_sql_cursor(mock_execute, mock_cursor)
    manager = get_cli_context_manager()
    previous = manager.output_format
    try:
        result = runner.invoke(
            ["sql", "-q", "!set output_format=plain;\nselect 1 as n;"]
        )
        assert result.exit_code == 0, result.output
        _assert_plain_select_output(result.output)
        mock_execute.assert_called_once_with(
            "select 1 as n;", cursor_class=VerboseCursor
        )
    finally:
        manager.output_format = previous


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_set_output_format_plain_applies_to_two_selects(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.side_effect = [
        (mock_cursor([("1", "alice")], ["ID", "NAME"]) for _ in range(1)),
        (mock_cursor([("2", "bob")], ["ID", "NAME"]) for _ in range(1)),
    ]
    manager = get_cli_context_manager()
    previous = manager.output_format
    try:
        result = runner.invoke(
            ["sql", "-q", "!set output_format=plain;\nselect 1 as a;\nselect 2 as b;"]
        )
        assert result.exit_code == 0, result.output
        assert "ID  NAME \n1   alice\n" in result.output
        assert "ID  NAME\n2   bob \n" in result.output
        assert "|" not in result.output
        assert "+" not in result.output
    finally:
        manager.output_format = previous


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_set_output_format_change_between_two_selects(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.side_effect = [
        (mock_cursor([(1,)], ["a"]) for _ in range(1)),
        (mock_cursor([(2,)], ["b"]) for _ in range(1)),
    ]
    manager = get_cli_context_manager()
    previous = manager.output_format
    try:
        result = runner.invoke(
            [
                "sql",
                "-q",
                (
                    "!set output_format=plain;\nselect 1 as a;\n"
                    "!set output_format=table;\nselect 2 as b;"
                ),
            ]
        )
        assert result.exit_code == 0, result.output
        assert "a\n1\n" in result.output
        assert "+---+\n| b |\n|---|\n| 2 |\n+---+\n" in result.output
    finally:
        manager.output_format = previous


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_format_plain_flag_matches_set_command(
    mock_execute, mock_connect, runner, mock_cursor
):
    manager = get_cli_context_manager()
    previous = manager.output_format
    try:
        mock_execute.return_value = (
            mock_cursor([("1", "alice")], ["ID", "NAME"]) for _ in range(1)
        )
        flag_result = runner.invoke(
            ["sql", "-q", "select 1 as n;", "--format", "PLAIN"]
        )
        assert flag_result.exit_code == 0, flag_result.output
        assert "ID  NAME \n1   alice\n" in flag_result.output
        assert "|" not in flag_result.output

        manager.output_format = previous
        mock_execute.return_value = (
            mock_cursor([("1", "alice")], ["ID", "NAME"]) for _ in range(1)
        )
        set_result = runner.invoke(
            ["sql", "-q", "!set output_format=plain;\nselect 1 as n;"]
        )
        assert set_result.exit_code == 0, set_result.output
        assert "ID  NAME \n1   alice\n" in set_result.output
        assert flag_result.output == set_result.output
    finally:
        manager.output_format = previous


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_set_after_single_select_does_not_rewrite_that_result(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    manager = get_cli_context_manager()
    previous = manager.output_format
    try:
        manager.output_format = OutputFormat.TABLE
        result = runner.invoke(["sql", "-q", "select 1 as n;\n!set output_format=json"])
        assert result.exit_code == 0, result.output
        assert "+---+\n| n |\n|---|\n| 1 |\n+---+\n" in result.output
        assert '"n":' not in result.output
        assert get_cli_context().output_format is OutputFormat.JSON
        mock_execute.assert_called_once_with(
            "select 1 as n;", cursor_class=VerboseCursor
        )
    finally:
        manager.output_format = previous


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_spool_tees_query_result(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    previous = manager.output_format
    try:
        result = runner.invoke(
            ["sql", "-q", f'!spool "{spool}"\nselect 1 as n;\n!spool off']
        )
        assert result.exit_code == 0, result.output
        assert "n" in result.output
        assert "1" in result.output
        contents = spool.read_text(encoding="utf-8")
        assert "n" in contents
        assert "1" in contents
    finally:
        manager.close_spool()
        manager.output_format = previous


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_spool_before_during_after(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.side_effect = [
        (mock_cursor([(1,)], ["n"]) for _ in range(1)),
        (mock_cursor([(2,)], ["n"]) for _ in range(1)),
        (mock_cursor([(3,)], ["n"]) for _ in range(1)),
    ]
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    try:
        result = runner.invoke(
            [
                "sql",
                "-q",
                (
                    f'select 1 as n;\n!spool "{spool}"\n'
                    "select 2 as n;\n!spool off\nselect 3 as n;"
                ),
            ]
        )
        assert result.exit_code == 0, result.output
        assert "1" in result.output
        assert "2" in result.output
        assert "3" in result.output
        contents = spool.read_text(encoding="utf-8")
        assert "| 2 |" in contents
        assert "| 1 |" not in contents
        assert "| 3 |" not in contents
    finally:
        manager.close_spool()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_spool_with_plain_output_format(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    previous = manager.output_format
    try:
        result = runner.invoke(
            [
                "sql",
                "-q",
                f'!set output_format=plain\n!spool "{spool}"\nselect 1 as n;\n!spool off',
            ]
        )
        assert result.exit_code == 0, result.output
        contents = spool.read_text(encoding="utf-8")
        assert "n" in contents
        assert "1" in contents
        assert "+-" not in contents
        assert "| n |" not in contents
    finally:
        manager.close_spool()
        manager.output_format = previous


@pytest.mark.parametrize(
    "quiet_statement,expect_terminal",
    [
        (None, True),
        ("!set quiet=false", True),
        ("!set quiet=true", False),
    ],
)
@pytest.mark.parametrize("with_spool", [False, True])
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_quiet_on_off_with_and_without_spool(
    mock_execute,
    mock_connect,
    runner,
    mock_cursor,
    tmp_path,
    quiet_statement,
    expect_terminal,
    with_spool,
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    spool = tmp_path / "out.txt"
    lines = []
    if with_spool:
        lines.append(f'!spool "{spool}"')
    if quiet_statement is not None:
        lines.append(quiet_statement)
    lines.append("select 1 as n;")
    if with_spool:
        lines.append("!spool off")
    result = runner.invoke(["sql", "-q", "\n".join(lines)])
    assert result.exit_code == 0, result.output
    if expect_terminal:
        assert "| 1 |" in result.output
    else:
        assert "| 1 |" not in result.output
    if with_spool:
        contents = spool.read_text(encoding="utf-8")
        assert "| 1 |" in contents


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_file_tees_query_result(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    try:
        result = runner.invoke(
            ["sql", "-q", "select 1 as n", "-o", f"output_file={spool}"]
        )
        assert result.exit_code == 0, result.output
        assert "| 1 |" in result.output
        contents = spool.read_text(encoding="utf-8")
        assert "| n |" in contents
        assert "| 1 |" in contents
    finally:
        manager.close_spool()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_file_with_filename(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    spool = tmp_path / "out.txt"
    sql_file = tmp_path / "query.sql"
    sql_file.write_text("select 1 as n;\n")
    manager = get_cli_context_manager()
    try:
        result = runner.invoke(
            ["sql", "-f", str(sql_file), "-o", f"output_file={spool}"]
        )
        assert result.exit_code == 0, result.output
        assert "| 1 |" in result.output
        contents = spool.read_text(encoding="utf-8")
        assert "| 1 |" in contents
    finally:
        manager.close_spool()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_file_normalizes_key_and_quotes(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    try:
        result = runner.invoke(
            ["sql", "-q", "select 1 as n", "-o", f' OUTPUT_FILE = "{spool}" ']
        )
        assert result.exit_code == 0, result.output
        contents = spool.read_text(encoding="utf-8")
        assert "| 1 |" in contents
    finally:
        manager.close_spool()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_file_off_is_literal_filename(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path, monkeypatch
):
    """SnowSQL treats off as a filename, not as a request to stop spooling."""
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    monkeypatch.chdir(tmp_path)
    manager = get_cli_context_manager()
    try:
        result = runner.invoke(["sql", "-q", "select 1 as n", "-o", "output_file=off"])
        assert result.exit_code == 0, result.output
        contents = (tmp_path / "off").read_text(encoding="utf-8")
        assert "| 1 |" in contents
    finally:
        manager.close_spool()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_file_empty_does_not_spool(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    spool = tmp_path / "out.txt"
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", "output_file="])
    assert result.exit_code == 0, result.output
    assert "| 1 |" in result.output
    assert not spool.exists()
    assert get_cli_context().spool_path is None


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_output_file_ignores_environment_variable(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    spool = tmp_path / "from-env.txt"
    result = runner.invoke(
        ["sql", "-q", "select 1 as n"],
        env={"SNOWFLAKE_CLI_OUTPUT_FILE": str(spool)},
    )
    assert result.exit_code == 0, result.output
    assert "| 1 |" in result.output
    assert not spool.exists()
    assert get_cli_context().spool_path is None


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_file_last_wins(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    first = tmp_path / "first.txt"
    second = tmp_path / "second.txt"
    manager = get_cli_context_manager()
    try:
        result = runner.invoke(
            [
                "sql",
                "-q",
                "select 1 as n",
                "-o",
                f"output_file={first}",
                "-o",
                f"output_file={second}",
            ]
        )
        assert result.exit_code == 0, result.output
        assert not first.exists()
        contents = second.read_text(encoding="utf-8")
        assert "| 1 |" in contents
    finally:
        manager.close_spool()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_unknown_key_runs_no_sql(mock_execute, mock_connect, runner):
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", "header=false"])
    assert result.exit_code != 0
    assert "Unknown option 'header'." in result.output
    assert "log_file" in result.output
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_log_file_writes_logs_without_changing_config(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    cfg = tmp_path / "config.toml"
    default_logs = tmp_path / "default_logs"
    cfg.write_text(
        f'[cli.logs]\nsave_logs = false\npath = "{default_logs.as_posix()}"\nlevel = "info"\n',
        encoding="utf-8",
    )
    cfg.chmod(0o600)
    original_cfg = cfg.read_text(encoding="utf-8")

    def _execute_and_log(*args, **kwargs):
        logging.getLogger("snowflake.cli._plugins.sql").info("sql run marker")
        return (mock_cursor([(1,)], ["n"]) for _ in range(1))

    mock_execute.side_effect = _execute_and_log

    log_file = tmp_path / "run_logs" / "job.log"
    result = runner.invoke_with_config_file(
        str(cfg),
        ["sql", "-q", "select 1 as n", "-o", f"log_file={log_file}"],
    )
    assert result.exit_code == 0, result.output
    assert "| 1 |" in result.output
    assert log_file.is_file()
    assert "sql run marker" in log_file.read_text(encoding="utf-8")
    assert not default_logs.exists()
    assert cfg.read_text(encoding="utf-8") == original_cfg


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_log_file_only_affects_that_invocation(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    cfg = tmp_path / "config.toml"
    default_logs = tmp_path / "default_logs"
    cfg.write_text(
        f'[cli.logs]\nsave_logs = false\npath = "{default_logs.as_posix()}"\nlevel = "info"\n',
        encoding="utf-8",
    )
    cfg.chmod(0o600)

    def _execute_and_log(query, *args, **kwargs):
        logging.getLogger("snowflake.cli._plugins.sql").info("executed: %s", query)
        return (mock_cursor([(1,)], ["n"]) for _ in range(1))

    mock_execute.side_effect = _execute_and_log

    log_file = tmp_path / "once.log"
    first = runner.invoke_with_config_file(
        str(cfg),
        ["sql", "-q", "select 1", "-o", f"log_file={log_file}"],
    )
    assert first.exit_code == 0, first.output
    assert "executed: select 1" in log_file.read_text(encoding="utf-8")

    second = runner.invoke_with_config_file(
        str(cfg),
        ["sql", "-q", "select 2"],
    )
    assert second.exit_code == 0, second.output
    assert "executed: select 2" not in log_file.read_text(encoding="utf-8")
    assert not default_logs.exists()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_log_file_with_filename_and_debug(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    def _execute_and_log(*args, **kwargs):
        logging.getLogger("snowflake.cli._plugins.sql").debug("debug marker")
        return (mock_cursor([(1,)], ["n"]) for _ in range(1))

    mock_execute.side_effect = _execute_and_log
    sql_file = tmp_path / "query.sql"
    sql_file.write_text("select 1 as n;", encoding="utf-8")
    log_file = tmp_path / "debug.log"

    result = runner.invoke(
        ["sql", "-f", str(sql_file), "--debug", "-o", f"log_file={log_file}"]
    )
    assert result.exit_code == 0, result.output
    assert "debug marker" in log_file.read_text(encoding="utf-8")


@pytest.mark.parametrize("option_arg", ['LOG_FILE="{path}"', "Log_File='{path}'"])
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_log_file_normalizes_key_and_quotes(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path, option_arg
):
    def _execute_and_log(*args, **kwargs):
        logging.getLogger("snowflake.cli._plugins.sql").info("quoted marker")
        return (mock_cursor([(1,)], ["n"]) for _ in range(1))

    mock_execute.side_effect = _execute_and_log
    log_file = tmp_path / "my run.log"

    result = runner.invoke(
        ["sql", "-q", "select 1 as n", "-o", option_arg.format(path=log_file)]
    )
    assert result.exit_code == 0, result.output
    assert "quoted marker" in log_file.read_text(encoding="utf-8")


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_log_file_off_is_literal_filename(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)

    def _execute_and_log(*args, **kwargs):
        logging.getLogger("snowflake.cli._plugins.sql").info("literal off marker")
        return (mock_cursor([(1,)], ["n"]) for _ in range(1))

    mock_execute.side_effect = _execute_and_log

    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", "log_file=off"])
    assert result.exit_code == 0, result.output
    assert "literal off marker" in (tmp_path / "off").read_text(encoding="utf-8")


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_log_file_empty_keeps_configured_location(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    unused = tmp_path / "unused.log"

    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            f"log_file={unused}",
            "-o",
            "log_file=",
        ]
    )
    assert result.exit_code == 0, result.output
    assert not unused.exists()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_log_file_last_wins(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    def _execute_and_log(*args, **kwargs):
        logging.getLogger("snowflake.cli._plugins.sql").info("last wins marker")
        return (mock_cursor([(1,)], ["n"]) for _ in range(1))

    mock_execute.side_effect = _execute_and_log
    first = tmp_path / "first.log"
    second = tmp_path / "second.log"

    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            f"log_file={first}",
            "-o",
            f"log_file={second}",
        ]
    )
    assert result.exit_code == 0, result.output
    assert not first.exists()
    assert "last wins marker" in second.read_text(encoding="utf-8")


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_log_file_not_created_when_another_option_is_invalid(
    mock_execute, mock_connect, runner, tmp_path
):
    log_file = tmp_path / "should-not-exist.log"
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            f"log_file={log_file}",
            "-o",
            "wrap=maybe",
        ]
    )
    assert result.exit_code != 0
    assert not log_file.exists()
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_log_file_directory_fails_before_sql_or_spool(
    mock_execute, mock_connect, runner, tmp_path
):
    spool = tmp_path / "spool.txt"
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            f"output_file={spool}",
            "-o",
            f"log_file={tmp_path}",
        ]
    )
    assert result.exit_code != 0
    unwrapped = " ".join(line.strip("| ") for line in result.output.splitlines())
    assert "Cannot write log file" in unwrapped
    assert "path is a directory" in unwrapped
    assert not spool.exists()
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_log_file_with_output_file_and_json_format(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    def _execute_and_log(*args, **kwargs):
        logging.getLogger("snowflake.cli._plugins.sql").info("json+spool marker")
        return (mock_cursor([(1,)], ["n"]) for _ in range(1))

    mock_execute.side_effect = _execute_and_log
    log_file = tmp_path / "run.log"
    spool = tmp_path / "out.json"
    manager = get_cli_context_manager()
    try:
        result = runner.invoke(
            [
                "sql",
                "-q",
                "select 1 as n",
                "-o",
                f"log_file={log_file}",
                "-o",
                f"output_file={spool}",
                "-o",
                "output_format=json",
            ]
        )
        assert result.exit_code == 0, result.output
        assert json.loads(result.output) == [{"n": 1}]
        assert json.loads(spool.read_text(encoding="utf-8")) == [{"n": 1}]
        assert "json+spool marker" in log_file.read_text(encoding="utf-8")
    finally:
        manager.close_spool()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_missing_equals_runs_no_sql(mock_execute, mock_connect, runner):
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", "x"])
    assert result.exit_code != 0
    assert "Invalid option 'x'. Use -o <option>=<value>." in result.output
    mock_execute.assert_not_called()


@pytest.mark.parametrize(
    "value,expect_terminal",
    [
        ("true", False),
        ("TRUE", False),
        ("yes", False),
        ("on", False),
        ("1", False),
        (" true ", False),
        ("false", True),
        ("False", True),
        ("no", True),
        ("off", True),
        ("0", True),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_quiet_accepts_set_quiet_values(
    mock_execute, mock_connect, runner, mock_cursor, value, expect_terminal
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", f"quiet={value}"])
    assert result.exit_code == 0, result.output
    assert ("| 1 |" in result.output) is expect_terminal
    assert get_cli_context().quiet is not expect_terminal


@pytest.mark.parametrize("value", ["", "maybe", "truee"])
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_quiet_invalid_value_runs_no_sql(
    mock_execute, mock_connect, runner, value
):
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", f"quiet={value}"])
    assert result.exit_code != 0
    assert f"Invalid value for quiet: {value!r}. Use true or false." in result.output
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_quiet_invalid_value_opens_no_spool(
    mock_execute, mock_connect, runner, tmp_path
):
    """All -o entries are validated before any of them is applied."""
    spool = tmp_path / "out.txt"
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            f"output_file={spool}",
            "-o",
            "quiet=maybe",
        ]
    )
    assert result.exit_code != 0
    assert "Invalid value for quiet: 'maybe'. Use true or false." in result.output
    assert not spool.exists()
    assert get_cli_context().spool_path is None
    mock_execute.assert_not_called()


@pytest.mark.parametrize(
    "first,last,expect_terminal",
    [("true", "false", True), ("false", "true", False)],
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_quiet_last_wins(
    mock_execute, mock_connect, runner, mock_cursor, first, last, expect_terminal
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            f"quiet={first}",
            "-o",
            f"quiet={last}",
        ]
    )
    assert result.exit_code == 0, result.output
    assert ("| 1 |" in result.output) is expect_terminal


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_quiet_still_writes_output_file(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    try:
        result = runner.invoke(
            [
                "sql",
                "-q",
                "select 1 as n",
                "-o",
                "QUIET=true",
                "-o",
                f"output_file={spool}",
            ]
        )
        assert result.exit_code == 0, result.output
        assert "| 1 |" not in result.output
        contents = spool.read_text(encoding="utf-8")
        assert "| 1 |" in contents
    finally:
        manager.close_spool()


@pytest.mark.parametrize(
    "value,expected_format",
    [
        ("json", OutputFormat.JSON),
        ("JSON", OutputFormat.JSON),
        (" csv ", OutputFormat.CSV),
        ("table", OutputFormat.TABLE),
        ("plain", OutputFormat.PLAIN),
        ("json_ext", OutputFormat.JSON_EXT),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_format_accepts_set_output_format_names(
    mock_execute, mock_connect, runner, mock_cursor, value, expected_format
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(
        ["sql", "-q", "select 1 as n", "-o", f"output_format={value}"]
    )
    assert result.exit_code == 0, result.output
    assert get_cli_context().output_format == expected_format
    assert ("| 1 |" in result.output) is (expected_format == OutputFormat.TABLE)


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_format_csv_prints_csv(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", "output_format=csv"])
    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == ["n", "1"]


@pytest.mark.parametrize("value", ["", "html"])
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_format_invalid_value_runs_no_sql(
    mock_execute, mock_connect, runner, tmp_path, value
):
    spool = tmp_path / "out.txt"
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            f"output_file={spool}",
            "-o",
            f"output_format={value}",
        ]
    )
    assert result.exit_code != 0
    assert f"Invalid output format: {value!r}. Must be one of:" in result.output
    assert not spool.exists()
    assert get_cli_context().spool_path is None
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_format_last_wins(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            "output_format=json",
            "-o",
            "output_format=table",
        ]
    )
    assert result.exit_code == 0, result.output
    assert get_cli_context().output_format == OutputFormat.TABLE
    assert "| 1 |" in result.output


@pytest.mark.parametrize("flag_value", ["json", "table"])
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_format_conflicts_with_format_flag(
    mock_execute, mock_connect, runner, tmp_path, flag_value
):
    """Any explicit --format conflicts, even when both values are the same."""
    spool = tmp_path / "out.txt"
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "--format",
            flag_value,
            "-o",
            f"output_file={spool}",
            "-o",
            "output_format=json",
        ]
    )
    assert result.exit_code != 0
    assert "--format cannot be combined with -o output_format." in result.output
    assert not spool.exists()
    assert get_cli_context().spool_path is None
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_format_invalid_value_is_reported_before_conflict(
    mock_execute, mock_connect, runner
):
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "--format",
            "json",
            "-o",
            "output_format=html",
        ]
    )
    assert result.exit_code != 0
    assert "Invalid output format: 'html'" in result.output
    assert "cannot be combined" not in result.output
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_format_flag_alone_is_unchanged(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(["sql", "-q", "select 1 as n", "--format", "csv"])
    assert result.exit_code == 0, result.output
    assert get_cli_context().output_format == OutputFormat.CSV


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_format_overrides_config_key(
    mock_execute, mock_connect, runner, mock_cursor, config_file, monkeypatch
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    monkeypatch.delenv("SNOWFLAKE_CLI_OUTPUT_FORMAT", raising=False)
    config = (
        '[connections.default]\npassword = "dummy"\n\n[cli]\noutput_format = "JSON"\n'
    )
    with config_file(config) as cfg:
        result = runner.invoke_with_config_file(
            cfg, ["sql", "-q", "select 1 as n", "-o", "output_format=table"]
        )
    assert result.exit_code == 0, result.output
    assert get_cli_context().output_format == OutputFormat.TABLE
    assert "| 1 |" in result.output


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_format_overrides_environment_variable(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(
        ["sql", "-q", "select 1 as n", "-o", "output_format=table"],
        env={"SNOWFLAKE_CLI_OUTPUT_FORMAT": "json"},
    )
    assert result.exit_code == 0, result.output
    assert get_cli_context().output_format == OutputFormat.TABLE
    assert "| 1 |" in result.output


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_set_output_format_still_changes_format_after_option(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(
        [
            "sql",
            "-q",
            "!set output_format=table\nselect 1 as n;",
            "-o",
            "output_format=json",
        ]
    )
    assert result.exit_code == 0, result.output
    assert get_cli_context().output_format == OutputFormat.TABLE
    assert "| 1 |" in result.output


_TIMING_WARNING = "no effect with -q, -f or -i"


def _collapse_whitespace(text: str) -> str:
    """Undo Rich line wrapping so a long warning can be matched as one line."""
    return " ".join(text.split())


@pytest.mark.parametrize("option", ["timing", "timing_in_output_file"])
@pytest.mark.parametrize(
    "value,expected", [("false", False), ("NO", False), ("off", False), ("0", False)]
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_timing_false_is_accepted_silently_in_one_shot(
    mock_execute, mock_connect, runner, mock_cursor, option, value, expected
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", f"{option}={value}"])
    assert result.exit_code == 0, result.output
    assert "| 1 |" in result.output
    assert _TIMING_WARNING not in result.output
    assert getattr(get_cli_context(), option) is expected


@pytest.mark.parametrize("option", ["timing", "timing_in_output_file"])
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_timing_true_warns_in_one_shot(
    mock_execute, mock_connect, runner, mock_cursor, option
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", f"{option}=yes"])
    assert result.exit_code == 0, result.output
    assert f"-o {option}=true has {_TIMING_WARNING}" in _collapse_whitespace(
        result.output
    )
    assert "| 1 |" in result.output
    mock_execute.assert_called_once()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_timing_warning_names_both_options(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            "timing=true",
            "-o",
            "timing_in_output_file=true",
        ]
    )
    assert result.exit_code == 0, result.output
    assert (
        f"-o timing=true and -o timing_in_output_file=true have {_TIMING_WARNING}"
        in _collapse_whitespace(result.output)
    )


@pytest.mark.parametrize("option", ["timing", "timing_in_output_file"])
@pytest.mark.parametrize("value", ["", "maybe"])
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_timing_invalid_value_runs_no_sql(
    mock_execute, mock_connect, runner, tmp_path, option, value
):
    spool = tmp_path / "out.txt"
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            f"output_file={spool}",
            "-o",
            f"{option}={value}",
        ]
    )
    assert result.exit_code != 0
    assert f"Invalid value for {option}: {value!r}. Use true or false." in result.output
    assert not spool.exists()
    mock_execute.assert_not_called()


@pytest.mark.parametrize("option", ["timing", "timing_in_output_file"])
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_timing_last_wins(
    mock_execute, mock_connect, runner, mock_cursor, option
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            f"{option}=true",
            "-o",
            f"{option}=false",
        ]
    )
    assert result.exit_code == 0, result.output
    assert getattr(get_cli_context(), option) is False
    assert _TIMING_WARNING not in result.output


@pytest.mark.parametrize(
    "value,expected",
    [
        ("true", True),
        ("YES", True),
        ("on", True),
        ("1", True),
        ("false", False),
        ("NO", False),
        ("off", False),
        ("0", False),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_wrap_accepts_snowsql_booleans(
    mock_execute, mock_connect, runner, mock_cursor, value, expected
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", f"wrap={value}"])
    assert result.exit_code == 0, result.output
    assert "| 1 |" in result.output
    assert get_cli_context().wrap is expected


@pytest.mark.parametrize("value", ["", "maybe"])
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_wrap_invalid_value_runs_no_sql(
    mock_execute, mock_connect, runner, tmp_path, value
):
    spool = tmp_path / "out.txt"
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            f"output_file={spool}",
            "-o",
            f"wrap={value}",
        ]
    )
    assert result.exit_code != 0
    assert f"Invalid value for wrap: {value!r}. Use true or false." in result.output
    assert not spool.exists()
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_wrap_last_wins(mock_execute, mock_connect, runner, mock_cursor):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1 as n",
            "-o",
            "wrap=false",
            "-o",
            "wrap=true",
        ]
    )
    assert result.exit_code == 0, result.output
    assert get_cli_context().wrap is True


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_wrap_defaults_to_true(mock_execute, mock_connect, runner, mock_cursor):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(["sql", "-q", "select 1 as n"])
    assert result.exit_code == 0, result.output
    assert get_cli_context().wrap is True


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_wrap_config_toml_and_precedence(
    mock_execute, mock_connect, runner, mock_cursor, config_file, monkeypatch
):
    with config_file("[cli]\nwrap = false\n") as cfg:
        mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
        from_cfg = runner.invoke_with_config_file(
            str(cfg), ["sql", "-q", "select 1 as n"]
        )
        assert from_cfg.exit_code == 0, from_cfg.output
        assert get_cli_context().wrap is False

        monkeypatch.setenv("SNOWFLAKE_CLI_WRAP", "true")
        mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
        from_env = runner.invoke_with_config_file(
            str(cfg), ["sql", "-q", "select 1 as n"]
        )
        assert from_env.exit_code == 0, from_env.output
        assert get_cli_context().wrap is True

        mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
        from_opt = runner.invoke_with_config_file(
            str(cfg), ["sql", "-q", "select 1 as n", "-o", "wrap=false"]
        )
        assert from_opt.exit_code == 0, from_opt.output
        assert get_cli_context().wrap is False


@pytest.mark.parametrize("env_value", ["", "maybe"])
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_wrap_invalid_env_var_runs_no_sql(
    mock_execute, mock_connect, runner, tmp_path, monkeypatch, env_value
):
    spool = tmp_path / "out.txt"
    monkeypatch.setenv("SNOWFLAKE_CLI_WRAP", env_value)
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", f"output_file={spool}"])
    assert result.exit_code != 0
    assert (
        f"Invalid value for SNOWFLAKE_CLI_WRAP: {env_value!r}. Use true or false."
        in result.output
    )
    assert not spool.exists()
    mock_execute.assert_not_called()


@pytest.mark.parametrize(
    "toml_value,expected_fragment",
    [
        ('"maybe"', "Invalid value for cli.wrap in config.toml: 'maybe'."),
        ("123", "Invalid value for cli.wrap in config.toml: 123."),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_wrap_invalid_config_value_runs_no_sql(
    mock_execute,
    mock_connect,
    runner,
    config_file,
    tmp_path,
    toml_value,
    expected_fragment,
):
    spool = tmp_path / "out.txt"
    with config_file(f"[cli]\nwrap = {toml_value}\n") as cfg:
        result = runner.invoke_with_config_file(
            str(cfg), ["sql", "-q", "select 1 as n", "-o", f"output_file={spool}"]
        )
    assert result.exit_code != 0
    assert expected_fragment in result.output
    assert not spool.exists()
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_set_wrap_false_disables_tty_cell_wrapping(
    mock_execute, mock_connect, runner, mock_cursor, monkeypatch
):
    from rich.console import Console
    from snowflake.cli._app import printing

    long_value = "W" * 80
    mock_execute.return_value = (
        mock_cursor([(1, long_value)], ["ID", "TXT"]) for _ in range(1)
    )
    monkeypatch.setattr(printing, "_stdout_is_terminal", lambda: True)
    monkeypatch.setattr(
        printing,
        "_render_console_for_table",
        lambda: Console(
            width=40,
            height=25,
            soft_wrap=True,
            markup=False,
            force_terminal=False,
            legacy_windows=False,
            color_system=None,
            no_color=True,
        ),
    )

    result = runner.invoke(
        ["sql", "-q", "!set wrap=false\nselect 1 as ID, 'w' as TXT;"]
    )
    assert result.exit_code == 0, result.output
    assert get_cli_context().wrap is False
    assert f"| 1  | {long_value} |" in result.output


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_file_unwritable_path(
    mock_execute, mock_connect, runner, tmp_path
):
    spool = tmp_path / "missing" / "out.txt"
    result = runner.invoke(["sql", "-q", "select 1 as n", "-o", f"output_file={spool}"])
    assert result.exit_code != 0
    assert "Cannot write spool file" in result.output
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_option_output_file_spool_off_stops_writing(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.side_effect = [
        (mock_cursor([(1,)], ["n"]) for _ in range(1)),
        (mock_cursor([(2,)], ["n"]) for _ in range(1)),
    ]
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    try:
        result = runner.invoke(
            [
                "sql",
                "-q",
                "select 1 as n;\n!spool off\nselect 2 as n;",
                "-o",
                f"output_file={spool}",
            ]
        )
        assert result.exit_code == 0, result.output
        assert "| 1 |" in result.output
        assert "| 2 |" in result.output
        contents = spool.read_text(encoding="utf-8")
        assert "| 1 |" in contents
        assert "| 2 |" not in contents
    finally:
        manager.close_spool()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_set_output_file_then_spool_off_keeps_only_first_result(
    mock_execute, mock_connect, runner, mock_cursor, tmp_path
):
    mock_execute.side_effect = [
        (mock_cursor([(1,)], ["n"]) for _ in range(1)),
        (mock_cursor([(2,)], ["n"]) for _ in range(1)),
    ]
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    try:
        result = runner.invoke(
            [
                "sql",
                "-q",
                f"!set output_file={spool}\nselect 1 as n;\n!spool off\nselect 2 as n;",
            ]
        )
        assert result.exit_code == 0, result.output
        assert "| 1 |" in result.output
        assert "| 2 |" in result.output
        contents = spool.read_text(encoding="utf-8")
        assert "| 1 |" in contents
        assert "| 2 |" not in contents
    finally:
        manager.close_spool()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_quiet_empty_is_rejected_and_query_does_not_run(
    mock_execute, mock_connect, runner, mock_cursor
):
    """An empty quiet= is not the unset default: the batch fails before SQL."""
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(["sql", "-q", "!set quiet=\nselect 1 as n;"])
    assert result.exit_code != 0
    assert "Invalid value for quiet: ''" in result.output
    assert "| 1 |" not in result.output
    mock_execute.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_silent_still_prints_result_table(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    result = runner.invoke(["sql", "--silent", "-q", "select 1 as n;"])
    assert result.exit_code == 0, result.output
    assert "| 1 |" in result.output


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_set_echo_does_not_prefix_one_shot(
    mock_execute, mock_connect, runner, mock_cursor
):
    mock_execute.return_value = (mock_cursor([(1,)], ["n"]) for _ in range(1))
    manager = get_cli_context_manager()
    previous = manager.echo
    try:
        result = runner.invoke(["sql", "-q", "!set echo=true\nselect 1 as n;"])
        assert result.exit_code == 0, result.output
        assert "select 1 as n;" not in result.output
        assert get_cli_context().echo_enabled is True
    finally:
        manager.echo = previous


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_execute_file(mock_execute, runner, mock_cursor, named_temporary_file):
    mock_execute.return_value = (mock_cursor(["row"], []) for _ in range(1))
    query = "query from file"

    with named_temporary_file() as tmp_file:
        tmp_file.write_text(query)
        result = runner.invoke(["sql", "-f", tmp_file])

    assert result.exit_code == 0
    mock_execute.assert_called_once_with(query, cursor_class=VerboseCursor)


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_execute_multiple_file(mock_execute, runner, mock_cursor):
    mock_execute.return_value = (mock_cursor(["row"], []) for _ in range(1))
    query = "query from file"

    with TemporaryDirectory() as tmp_dir:
        f1 = Path(tmp_dir).joinpath("f1.sql")
        f2 = Path(tmp_dir).joinpath("f2.sql")

        f1.write_text(query)
        f2.write_text(query)
        result = runner.invoke(["sql", "-f", f1, "-f", f2])

    assert result.exit_code == 0
    mock_execute.assert_has_calls(
        [mock.call(f"{query}", cursor_class=VerboseCursor)] * 2
    )


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_execute_from_stdin(mock_execute, runner, mock_cursor):
    mock_execute.return_value = (mock_cursor(["row"], []) for _ in range(1))
    query = "query from input"

    result = runner.invoke(["sql", "-i"], input=query)

    assert result.exit_code == 0
    mock_execute.assert_called_once_with(query, cursor_class=VerboseCursor)


@mock.patch("snowflake.cli._plugins.sql.repl.PromptSession")
@mock.patch("snowflake.cli._plugins.sql.repl.Repl._execute")
def test_sql_repl_if_no_query_file_or_stdin(
    mock_execute,
    mock_prompt_session,
    runner,
    os_agnostic_snapshot,
    mock_cursor,
):
    mock_execute.return_value = (1, (mock_cursor(["row"], []) for _ in range(2)))
    mock_prompt = mock.MagicMock()
    mock_prompt.prompt.side_effect = iter(("exit", "y"))
    mock_prompt_session.return_value = mock_prompt

    result = runner.invoke(["sql"])
    assert result.exit_code == 0, result.output
    os_agnostic_snapshot.assert_match(result.output)


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Skipping on Windows without console.",
)
def test_sql_fails_if_query_and_stdin_and_file_provided(runner):
    with NamedTemporaryFile("r") as tmp_file:
        result = runner.invoke(["sql", "-i", "-q", "foo", "-f", tmp_file.name])
        assert_that_result_is_usage_error(
            result,
            "Parameters '--query' and '--stdin' are incompatible and cannot be used simultaneously.",
        )


@pytest.mark.parametrize("inputs", [(("-i",), "stdin"), (("-q", "foo"), "query")])
def test_sql_fails_if_other_input_and_file_provided(runner, inputs):
    with NamedTemporaryFile("r") as tmp_file:
        result = runner.invoke(["sql", *(inputs[0]), "-f", tmp_file.name])
        assert_that_result_is_usage_error(
            result,
            f"Parameters '--filename' and '--{inputs[1]}' are incompatible and cannot be used simultaneously.",
        )


def test_sql_fails_if_query_and_stdin_provided(runner):
    result = runner.invoke(["sql", "-q", "fooo", "-i"])
    assert_that_result_is_usage_error(
        result,
        "Parameters '--stdin' and '--query' are incompatible and cannot be used simultaneously. ",
    )


@mock.patch("snowflake.cli._app.snow_connector.connect_to_snowflake")
def test_sql_overrides_connection_configuration(mock_conn, runner, mock_cursor):
    mock_conn.return_value.execute_string.return_value = [mock_cursor(["row"], [])]

    result = runner.invoke(
        [
            "sql",
            "-q",
            "select 1",
            "--connection",
            "connectionName",
            "--accountname",
            "accountnameValue",
            "--username",
            "usernameValue",
            "--dbname",
            "dbnameValue",
            "--schemaname",
            "schemanameValue",
            "--rolename",
            "rolenameValue",
            "--warehouse",
            "warehouseValue",
            "--password",
            "passFromTest",
            "--diag-log-path",
            "/tmp",
        ],
        catch_exceptions=False,
    )

    assert result.exit_code == 0, result.output
    mock_conn.assert_called_once_with(
        temporary_connection=False,
        enable_diag=False,
        diag_log_path=Path("/tmp").absolute(),
        connection_name="connectionName",
        account="accountnameValue",
        user="usernameValue",
        password="passFromTest",
        database="dbnameValue",
        schema="schemanameValue",
        role="rolenameValue",
        warehouse="warehouseValue",
    )


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin.execute_query")
def test_show_specific_object(mock_execute, mock_cursor):
    mock_columns = ["id", "created_on"]
    mock_row_dict = {c: r for c, r in zip(mock_columns, ["EXAMPLE_ID", "dummy"])}
    cursor = mock_cursor(rows=[mock_row_dict], columns=mock_columns)
    mock_execute.return_value = cursor
    result = SqlExecutionMixin().show_specific_object(
        "objects", "example_id", name_col="id"
    )
    mock_execute.assert_called_once_with(
        r"show objects like 'EXAMPLE\\_ID'", cursor_class=DictCursor
    )
    assert result == mock_row_dict


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin.execute_query")
def test_show_specific_object_in_clause(mock_execute, mock_cursor):
    mock_columns = ["name", "created_on"]
    mock_row_dict = {c: r for c, r in zip(mock_columns, ["AbcDef", "dummy"])}
    cursor = mock_cursor(rows=[mock_row_dict], columns=mock_columns)
    mock_execute.return_value = cursor
    result = SqlExecutionMixin().show_specific_object(
        "objects", '"AbcDef"', in_clause="in database mydb"
    )
    mock_execute.assert_called_once_with(
        r"show objects like 'AbcDef' in database mydb", cursor_class=DictCursor
    )
    assert result == mock_row_dict


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin.execute_query")
def test_show_specific_object_no_match(mock_execute, mock_cursor):
    mock_columns = ["id", "created_on"]
    mock_row_dict = {c: r for c, r in zip(mock_columns, ["OTHER_ID", "dummy"])}
    cursor = mock_cursor(rows=[mock_row_dict], columns=mock_columns)
    mock_execute.return_value = cursor
    result = SqlExecutionMixin().show_specific_object(
        "objects", "example_id", name_col="id"
    )
    mock_execute.assert_called_once_with(
        r"show objects like 'EXAMPLE\\_ID'", cursor_class=DictCursor
    )
    assert result is None


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin.execute_query")
def test_show_specific_object_sql_execution_error(mock_execute):
    cursor = mock.Mock(spec=DictCursor)
    cursor.rowcount = None
    mock_execute.return_value = cursor
    with pytest.raises(SnowflakeSQLExecutionError):
        SqlExecutionMixin().show_specific_object("objects", "example_id", name_col="id")
    mock_execute.assert_called_once_with(
        r"show objects like 'EXAMPLE\\_ID'", cursor_class=DictCursor
    )


@pytest.mark.parametrize(
    "fqn, expected_in_clause",
    [
        (
            FQN(None, None, "func(number, number)"),
            None,
        ),
        (FQN(None, None, "name"), None),
        (FQN(None, "schema", "name"), "in schema schema"),
        (FQN("db", "schema", "name"), "in schema db.schema"),
    ],
)
def test_qualified_name_to_in_clause(fqn, expected_in_clause):
    assert SqlExecutionMixin._qualified_name_to_in_clause(fqn) == (  # noqa: SLF001
        fqn.name,
        expected_in_clause,
    )


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin.execute_query")
@mock.patch(
    "snowflake.cli.api.sql_execution.SqlExecutionMixin._qualified_name_to_in_clause"
)
def test_show_specific_object_qualified_name(
    mock_qualified_name_to_in_clause, mock_execute_query, mock_cursor
):
    name = "db.schema.obj"
    unqualified_name = "obj"
    name_in_clause = "in schema db.schema"
    mock_columns = ["name", "created_on"]
    mock_row_dict = {c: r for c, r in zip(mock_columns, [unqualified_name, "date"])}
    cursor = mock_cursor(rows=[mock_row_dict], columns=mock_columns)
    mock_execute_query.return_value = cursor

    mock_qualified_name_to_in_clause.return_value = (unqualified_name, name_in_clause)
    SqlExecutionMixin().show_specific_object("objects", name)
    mock_execute_query.assert_called_once_with(
        f"show objects like {identifier_to_show_like_pattern(unqualified_name)} {name_in_clause}",
        cursor_class=DictCursor,
    )


@mock.patch(
    "snowflake.cli.api.sql_execution.SqlExecutionMixin._qualified_name_to_in_clause"
)
def test_show_specific_object_qualified_name_and_in_clause_error(
    mock_qualified_name_to_in_clause,
):
    object_name = "db.schema.name"
    mock_qualified_name_to_in_clause.return_value = ("name", "in schema db.schema")
    with pytest.raises(SqlExecutionMixin.InClauseWithQualifiedNameError):
        SqlExecutionMixin().show_specific_object(
            "objects", object_name, in_clause="in database db"
        )
    mock_qualified_name_to_in_clause.assert_called_once_with(
        FQN.from_string(object_name)
    )


@mock.patch("snowflake.cli.api.sql_execution.SqlExecutionMixin.execute_query")
def test_show_specific_object_multiple_rows(mock_execute_query):
    cursor = mock.Mock(spec=DictCursor)
    cursor.rowcount = 2
    mock_execute_query.return_value = cursor
    with pytest.raises(ShowSpecificObjectMultipleRowsError) as err:
        SqlExecutionMixin().show_specific_object("objects", "name", name_col="id")
    assert err.match("Received multiple rows")
    mock_execute_query.assert_called_once_with(
        r"show objects like 'NAME'", cursor_class=DictCursor
    )


@pytest.mark.parametrize(
    "_object",
    [
        ObjectType.WAREHOUSE,
        ObjectType.ROLE,
        ObjectType.DATABASE,
    ],
)
@mock.patch("snowflake.cli.api.sql_execution.SqlExecutionMixin.execute_query")
def test_use_command(mock_execute_query, _object):
    SqlExecutionMixin().use(object_type=_object, name="foo_name")
    mock_execute_query.assert_called_once_with(f"use {_object.value.sf_name} foo_name")


@pytest.mark.parametrize(
    "query",
    [
        "select &{ aaa }.&{ bbb }",
        "select &aaa.&bbb",
        "select &aaa.&{ bbb }",
        "select <% aaa %>.<% bbb %>",
    ],
)
@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager._execute_string")
def test_rendering_of_sql(mock_execute_query, query, runner):
    result = runner.invoke(["sql", "-q", query, "-D", "aaa=foo", "-D", "bbb=bar"])
    assert result.exit_code == 0, result.output
    mock_execute_query.assert_called_once_with(
        "select foo.bar", cursor_class=VerboseCursor
    )


@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager._execute_string")
def test_old_template_syntax_causes_warning(mock_execute_query, runner):
    result = runner.invoke(["sql", "-q", "select &{ aaa }", "-D", "aaa=foo"])
    assert result.exit_code == 0
    assert (
        "Warning: &{ ... } syntax is deprecated and will no longer be supported. Use <% ... %> syntax instead."
        in result.output
    )
    mock_execute_query.assert_called_once_with("select foo", cursor_class=VerboseCursor)


@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager._execute_string")
def test_mixed_template_syntax_error(mock_execute_query, runner):
    result = runner.invoke(
        ["sql", "-q", "select <% aaa %>.&{ bbb }", "-D", "aaa=foo", "-D", "bbb=bar"]
    )
    assert result.exit_code == 1
    assert "The SQL query mixes &{ ... } syntax and <% ... %> syntax." in result.output


@pytest.mark.parametrize(
    "query",
    [
        "select &{ foo }",
        "select &foo",
        "select <% foo %>",
    ],
)
def test_execution_fails_if_unknown_variable(runner, query):
    result = runner.invoke(["sql", "-q", query, "-D", "bbb=1"])
    assert result.exit_code == 1
    assert "SQL template rendering error: 'foo' is undefined" in result.output


@pytest.mark.parametrize(
    "query, extra_args",
    [
        ("select <% foo", []),
        ("select &{ foo", []),
        ("select <% 1 + %>", []),
        ("select <% foo | nonexistent_filter %>", []),
        ("select {{ foo", ["--enable-templating", "jinja"]),
        ("{% if x %}select 1;", ["--enable-templating", "jinja"]),
        ("select <% foo", ["--enable-templating", "all"]),
        ("select &{ foo", ["--enable-templating", "all"]),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_execution_fails_with_rendering_error_on_malformed_template(
    mock_execute, runner, query, extra_args
):
    result = runner.invoke(["sql", "-q", query, *extra_args])
    assert result.exit_code == 1
    assert "SQL template rendering error:" in result.output
    assert "An unexpected exception occurred" not in result.output
    mock_execute.assert_not_called()


@pytest.mark.parametrize(
    "content, extra_args",
    [
        ("select <% foo", []),
        ("select {{ foo", ["--enable-templating", "jinja"]),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_file_execution_fails_with_rendering_error_on_malformed_template(
    mock_execute, runner, tmp_path, content, extra_args
):
    sql_file = tmp_path / "bad.sql"
    sql_file.write_text(content, encoding="utf-8")
    result = runner.invoke(["sql", "-f", str(sql_file), *extra_args])
    assert result.exit_code == 1
    assert "SQL template rendering error:" in result.output
    assert "An unexpected exception occurred" not in result.output
    mock_execute.assert_not_called()


@pytest.mark.parametrize(
    "text, expected",
    [
        # Test escaping
        ("&&foo", "&foo"),
        ("select *  from &&foo join bar", "select *  from &foo join bar"),
        # Test basic usage
        ("&foo", "&{ foo }"),
        ("select *  from &foo join bar", "select *  from &{ foo } join bar"),
        # Test templating is ignored
        ("&{ foo }", "&{ foo }"),
        ("select *  from &{ foo } join bar", "select *  from &{ foo } join bar"),
    ],
)
def test_snowsql_compatibility(text, expected):
    assert transpile_snowsql_templates(text) == expected


@pytest.mark.parametrize("template_start,template_end", [("&{", "}"), ("<%", "%>")])
@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager._execute_string")
def test_uses_variables_from_snowflake_yml(
    mock_execute_query, project_directory, runner, template_start, template_end
):
    with project_directory("sql_templating"):
        result = runner.invoke(
            ["sql", "-q", f"select {template_start} ctx.env.sf_var {template_end}"]
        )

    assert result.exit_code == 0
    mock_execute_query.assert_called_once_with(
        "select foo_value", cursor_class=VerboseCursor
    )


@pytest.mark.parametrize(
    "template_start,template_end",
    [
        ("&{", "}"),
        ("<%", "%>"),
        ("{{", "}}"),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager._execute_string")
def test_uses_variables_from_command_line(
    mock_execute_query, runner, template_start, template_end
):
    args = [
        "sql",
        "-q",
        f"select {template_start} ctx.env.sf_foo {template_end}",
        "--env",
        "sf_foo=sf_boo",
        "--enable-templating",
        "ALL",
    ]

    result = runner.invoke(args)

    assert result.exit_code == 0
    mock_execute_query.assert_called_once_with(
        "select sf_boo", cursor_class=VerboseCursor
    )


@pytest.mark.parametrize("template_start,template_end", [("&{", "}"), ("<%", "%>")])
@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager._execute_string")
def test_uses_variables_from_snowflake_local_yml(
    mock_execute_query, project_directory, runner, template_start, template_end
):
    with project_directory("sql_templating"):
        result = runner.invoke(
            [
                "sql",
                "-q",
                f"select {template_start} ctx.env.sf_var_override {template_end}",
            ]
        )

    assert result.exit_code == 0
    mock_execute_query.assert_called_once_with(
        "select foo_value_override", cursor_class=VerboseCursor
    )


@pytest.mark.parametrize("template_start,template_end", [("&{", "}"), ("<%", "%>")])
@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager._execute_string")
def test_uses_variables_from_cli_are_added_outside_context(
    mock_execute_query, project_directory, runner, template_start, template_end
):
    with project_directory("sql_templating"):
        result = runner.invoke(
            [
                "sql",
                "-q",
                f"select {template_start} ctx.env.sf_var {template_end} {template_start} other {template_end}",
                "-D",
                "other=other_value",
            ]
        )

    assert result.exit_code == 0, result.output
    mock_execute_query.assert_called_once_with(
        "select foo_value other_value", cursor_class=VerboseCursor
    )


@pytest.mark.parametrize(
    "query,legacy,standard,jinja,expected_query",
    [
        ("{{ a }} &a &{ a } <% a %>", False, False, False, "{{ a }} &a &{ a } <% a %>"),
        ("{{ a }} &a &{ a } <% a %>", True, False, False, "{{ a }} foo foo <% a %>"),
        ("{{ a }} &a &{ a } <% a %>", False, True, False, "{{ a }} &a &{ a } foo"),
        ("{{ a }} &a &{ a } <% a %>", False, False, True, "foo &a &{ a } <% a %>"),
        ("{{ a }} &a &{ a } <% a %>", True, False, True, "foo foo foo <% a %>"),
        ("{{ a }} &a &{ a } <% a %>", False, True, True, "foo &a &{ a } foo"),
        ("{{ a }} &a &{ a }", True, True, False, "{{ a }} foo foo"),
        ("{{ a }} <% a %>", True, True, False, "{{ a }} foo"),
        ("{{ a }} &a &{ a }", True, True, True, "foo foo foo"),
        ("{{ a }} <% a %>", True, True, True, "foo foo"),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager._execute_string")
def test_supported_syntax_config(
    mock_execute_query, query, legacy, standard, jinja, expected_query
):
    manager = SqlManager()
    _, results = manager.execute(
        query=query,
        files=None,
        std_in=False,
        data={"a": "foo"},
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=legacy,
            enable_standard_syntax=standard,
            enable_jinja_syntax=jinja,
        ),
    )
    list(results)
    mock_execute_query.assert_called_once_with(expected_query, cursor_class=mock.ANY)


@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager._execute_string")
def test_jinja_block_with_semicolons_issue_2650(mock_execute_query):
    """Reproduces GitHub issue #2650: Jinja block statements containing
    semicolons are broken by split_statements before Jinja rendering.

    split_statements splits on `;` before Jinja rendering, so
    `{% if var == 'Jinja' %}select 1;{% endif %}` becomes two fragments:
      1) `{% if var == 'Jinja' %}select 1;`  (unclosed if)
      2) `{% endif %}`                        (orphaned endif)
    Each is rendered individually, causing TemplateSyntaxError.
    """
    manager = SqlManager()
    query = "{% if var == 'Jinja' %}select 1;{% endif %}"
    _, results = manager.execute(
        query=query,
        files=None,
        std_in=False,
        data={"var": "Jinja"},
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=False,
            enable_standard_syntax=False,
            enable_jinja_syntax=True,
        ),
    )
    list(results)
    mock_execute_query.assert_called_once_with("select 1;", cursor_class=mock.ANY)


@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager._execute_string")
def test_jinja_for_loop_with_semicolons(mock_execute_query):
    manager = SqlManager()
    query = "{% for i in range(3) %}select {{i}};{% endfor %}"
    _, results = manager.execute(
        query=query,
        files=None,
        std_in=False,
        data={},
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=False,
            enable_standard_syntax=False,
            enable_jinja_syntax=True,
        ),
    )
    list(results)
    assert mock_execute_query.call_count == 3
    mock_execute_query.assert_any_call("select 0;", cursor_class=mock.ANY)
    mock_execute_query.assert_any_call("select 1;", cursor_class=mock.ANY)
    mock_execute_query.assert_any_call("select 2;", cursor_class=mock.ANY)


@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager._execute_string")
def test_jinja_if_else_with_semicolons(mock_execute_query):
    manager = SqlManager()
    query = "{% if x %}select 1;{% else %}select 2;{% endif %}"
    _, results = manager.execute(
        query=query,
        files=None,
        std_in=False,
        data={"x": True},
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=False,
            enable_standard_syntax=False,
            enable_jinja_syntax=True,
        ),
    )
    list(results)
    mock_execute_query.assert_called_once_with("select 1;", cursor_class=mock.ANY)


@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager._execute_string")
def test_jinja_blocks_mixed_with_standard_syntax(mock_execute_query):
    manager = SqlManager()
    query = "{% if x %}select <% name %>;{% endif %}"
    _, results = manager.execute(
        query=query,
        files=None,
        std_in=False,
        data={"x": True, "name": "Alice"},
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=False,
            enable_standard_syntax=True,
            enable_jinja_syntax=True,
        ),
    )
    list(results)
    mock_execute_query.assert_called_once_with("select Alice;", cursor_class=mock.ANY)


@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager._execute_string")
def test_jinja_if_false_produces_no_statements(mock_execute_query):
    manager = SqlManager()
    query = "{% if x %}select 1;{% endif %}"
    with pytest.raises(CliArgumentError):
        manager.execute(
            query=query,
            files=None,
            std_in=False,
            data={"x": False},
            template_syntax_config=SQLTemplateSyntaxConfig(
                enable_legacy_syntax=False,
                enable_standard_syntax=False,
                enable_jinja_syntax=True,
            ),
        )
    mock_execute_query.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_jinja_block_in_file_with_semicolons(
    mock_execute, runner, mock_cursor, named_temporary_file
):
    mock_execute.return_value = (mock_cursor(["row"], []) for _ in range(1))
    query = "{% if True %}select 42;{% endif %}"

    with named_temporary_file() as tmp_file:
        tmp_file.write_text(query)
        result = runner.invoke(
            ["sql", "-f", str(tmp_file), "--enable-templating", "jinja"]
        )

    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with("select 42;", cursor_class=VerboseCursor)


@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager._execute_string")
def test_jinja_if_false_no_statements_error_message(mock_execute_query):
    """Empty Jinja output should raise a clear error, not 'Use either query…'."""
    manager = SqlManager()
    query = "{% if x %}select 1;{% endif %}"
    with pytest.raises(CliArgumentError, match="No SQL statements found to execute"):
        manager.execute(
            query=query,
            files=None,
            std_in=False,
            data={"x": False},
            template_syntax_config=SQLTemplateSyntaxConfig(
                enable_legacy_syntax=False,
                enable_standard_syntax=False,
                enable_jinja_syntax=True,
            ),
        )
    mock_execute_query.assert_not_called()


@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager._execute_string")
def test_jinja_template_syntax_in_sql_comment_is_ignored(mock_execute_query):
    """Template-like syntax inside SQL comments must not be evaluated by Jinja."""
    manager = SqlManager()
    # The line comment contains {{ undefined_var }} which would raise an
    # UndefinedError if evaluated, but SQL comments are replaced with inert
    # placeholders before Jinja runs so their content is never evaluated.
    query = "-- {{ undefined_var }}\nSELECT 1;"
    mock_execute_query.return_value = iter([])
    _, results = manager.execute(
        query=query,
        files=None,
        std_in=False,
        data={},
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=False,
            enable_standard_syntax=False,
            enable_jinja_syntax=True,
        ),
    )
    list(results)
    mock_execute_query.assert_called_once_with("SELECT 1;", cursor_class=mock.ANY)


@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager._execute_string")
def test_standard_variable_containing_jinja_block(mock_execute_query):
    """Standard <% %> variables expand first; if the value contains Jinja syntax
    that Jinja then resolves in the same pass, the final SQL is correct.

    Rendering order: standard → Jinja (inside one snowflake_sql_jinja_render call).
    """
    manager = SqlManager()
    query = "<% snippet %>"
    mock_execute_query.return_value = iter([])
    _, results = manager.execute(
        query=query,
        files=None,
        std_in=False,
        data={"snippet": "{% if True %}select 1;{% endif %}"},
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=False,
            enable_standard_syntax=True,
            enable_jinja_syntax=True,
        ),
    )
    list(results)
    mock_execute_query.assert_called_once_with("select 1;", cursor_class=mock.ANY)


@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager._execute_string")
def test_jinja_undefined_var_in_block_gives_error(mock_execute_query, runner):
    result = runner.invoke(
        [
            "sql",
            "-q",
            "{% if undefined_var %}select 1;{% endif %}",
            "--enable-templating",
            "jinja",
        ]
    )
    assert result.exit_code == 1
    assert "SQL template rendering error: 'undefined_var' is undefined" in result.output
    assert "An unexpected exception occurred" not in result.output
    mock_execute_query.assert_not_called()

    manager = SqlManager()
    with pytest.raises(CliSqlError, match="SQL rendering error"):
        manager.execute(
            query="{% if undefined_var %}select 1;{% endif %}",
            files=None,
            std_in=False,
            data={},
            template_syntax_config=SQLTemplateSyntaxConfig(
                enable_legacy_syntax=False,
                enable_standard_syntax=False,
                enable_jinja_syntax=True,
            ),
        )
    mock_execute_query.assert_not_called()


@pytest.mark.parametrize(
    "flags,exp_legacy,exp_standard,exp_jinja",
    [
        ([], True, True, False),
        (["all"], True, True, True),
        (["none"], False, False, False),
        (["jinja"], False, False, True),
        (["legacy"], True, False, False),
        (["standard"], False, True, False),
        (["jinja", "standard"], False, True, True),
        (["legacy", "standard"], True, True, False),
        (["jinja", "legacy"], True, False, True),
        (["jinja", "legacy", "standard"], True, True, True),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager")
def test_command_enable_templating_flag(
    mock_manager, mock_cursor, runner, flags, exp_legacy, exp_standard, exp_jinja
):
    mock_manager().execute.return_value = (0, mock_cursor([], []))
    command = ["sql", "-q", "select 1"]
    for flag in flags:
        command += ["--enable-templating", flag]
    result = runner.invoke(command)
    assert result.exit_code == 0, result.output
    mock_manager().execute.assert_called_once_with(
        "select 1",
        [],
        False,
        data={},
        retain_comments=False,
        single_transaction=False,
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=exp_legacy,
            enable_standard_syntax=exp_standard,
            enable_jinja_syntax=exp_jinja,
        ),
        local_only=False,
    )


@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager")
def test_command_local_only_flag(mock_manager, mock_cursor, runner):
    """`--local-only` must be forwarded to SqlManager.execute."""
    mock_manager().execute.return_value = (0, mock_cursor([], []))
    result = runner.invoke(["sql", "-q", "select 1", "--local-only"])
    assert result.exit_code == 0, result.output
    _, kwargs = mock_manager().execute.call_args
    assert kwargs["local_only"] is True


@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager")
def test_command_local_only_default_false(mock_manager, mock_cursor, runner):
    """Without `--local-only` the flag must default to False (URL fetches allowed)."""
    mock_manager().execute.return_value = (0, mock_cursor([], []))
    result = runner.invoke(["sql", "-q", "select 1"])
    assert result.exit_code == 0, result.output
    _, kwargs = mock_manager().execute.call_args
    assert kwargs["local_only"] is False


@pytest.mark.parametrize(
    "env_val,expected",
    [
        ("1", True),
        ("true", True),
        ("True", True),
        ("0", False),
        ("false", False),
        ("False", False),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager")
def test_local_only_env_var(mock_manager, mock_cursor, runner, env_val, expected):
    """SNOWFLAKE_CLI_SQL_LOCAL_ONLY env var controls the default for --local-only."""
    mock_manager().execute.return_value = (0, mock_cursor([], []))
    result = runner.invoke(
        ["sql", "-q", "select 1"],
        env={"SNOWFLAKE_CLI_SQL_LOCAL_ONLY": env_val},
    )
    assert result.exit_code == 0, result.output
    _, kwargs = mock_manager().execute.call_args
    assert kwargs["local_only"] is expected


def test_local_only_env_var_invalid_value(runner):
    """An unrecognised SNOWFLAKE_CLI_SQL_LOCAL_ONLY value must cause a non-zero exit."""
    result = runner.invoke(
        ["sql", "-q", "select 1"],
        env={"SNOWFLAKE_CLI_SQL_LOCAL_ONLY": "maybe"},
    )
    assert result.exit_code != 0
    assert "Expected boolean value for cli.sql_local_only" in result.output


@pytest.mark.parametrize(
    "config_value,expected",
    [
        ("true", True),
        ("1", True),
        ("false", False),
        ("0", False),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager")
def test_local_only_config_value(
    mock_manager, mock_cursor, runner, config_file, config_value, expected
):
    """cli.sql_local_only in the config file controls the default for --local-only."""
    mock_manager().execute.return_value = (0, mock_cursor([], []))
    config = dedent(
        f"""\
        [connections.default]
        database = "db_for_test"
        schema = "test_public"
        role = "test_role"
        warehouse = "xs"
        password = "dummy_password"

        [cli]
        sql_local_only = "{config_value}"
        """
    )
    with config_file(config) as cfg:
        result = runner.invoke_with_config_file(cfg, ["sql", "-q", "select 1"])

    assert result.exit_code == 0, result.output
    _, kwargs = mock_manager().execute.call_args
    assert kwargs["local_only"] is expected


@pytest.mark.parametrize(
    "flags,error",
    [(["all", "legacy"], []), (["none", "jinja"], [])],
)
def test_command_enable_templating_flag_errors(runner, flags, error):
    command = ["sql", "-q", "select 1"]
    for flag in flags:
        command += ["--enable-templating", flag]
    result = runner.invoke(command)
    assert result.exit_code == 2, result.output
    assert (
        "ALL and NONE template syntax options should not be used with other"
        in result.output
    )


@pytest.mark.parametrize(
    "option,expected",
    [
        ("--retain-comments", ["SELECT 42;", "-- Commented line\n    SELECT 1;"]),
        ("", ["SELECT 42;", "SELECT 1;"]),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_comments_are_handled_correctly_from_file(
    mock_execute, runner, mock_cursor, named_temporary_file, option, expected
):
    mock_execute.return_value = (mock_cursor(["row"], []) for _ in range(1))
    query = """
    SELECT 42;
    -- Commented line
    SELECT 1;
    """

    arguments = ["sql", "-f", query]
    if option:
        arguments.append(option)

    with named_temporary_file() as tmp_file:
        tmp_file.write_text(query)
        arguments = ["sql", "-f", tmp_file]
        if option:
            arguments.append(option)

        result = runner.invoke(arguments)

    assert result.exit_code == 0

    expected_calls = [
        mock.call(query, cursor_class=VerboseCursor) for query in expected
    ]
    assert mock_execute.mock_calls == expected_calls


@pytest.mark.parametrize(
    "option,expected",
    [
        (
            "--retain-comments",
            ["SELECT 42;", "-- Commented line\n    SELECT 1;"],
        ),
        ("", ["SELECT 42;", "SELECT 1;"]),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_comments_are_handled_correctly_from_query(
    mock_execute, runner, mock_cursor, named_temporary_file, option, expected
):
    mock_execute.return_value = (mock_cursor(["row"], []) for _ in range(1))
    query = """
    SELECT 42;
    -- Commented line
    SELECT 1;
    --another comment;
    --with two lines;
    """

    arguments = ["sql", "-q", query]
    if option:
        arguments.append(option)

    result = runner.invoke(arguments)

    assert result.exit_code == 0
    expected_calls = [
        mock.call(exp_query, cursor_class=VerboseCursor) for exp_query in expected
    ]
    assert mock_execute.mock_calls == expected_calls


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_retain_comments_with_jinja_enabled(
    mock_execute, runner, mock_cursor, named_temporary_file
):
    """--retain-comments must preserve SQL comments even when Jinja rendering is on.

    Regression test for https://github.com/snowflakedb/snowflake-cli/issues/2650 —
    comments must survive the Jinja pre-render step so that split_statements can
    honour the remove_comments=False flag and pass them through to Snowflake.
    """
    mock_execute.return_value = (mock_cursor(["row"], []) for _ in range(2))
    query = "SELECT 42;\n-- optimizer hint\nSELECT 1;"

    with named_temporary_file() as tmp_file:
        tmp_file.write_text(query)
        result = runner.invoke(
            ["sql", "-f", tmp_file, "--retain-comments", "--enable-templating", "jinja"]
        )

    assert result.exit_code == 0, result.output
    executed_sql = " ".join(call.args[0] for call in mock_execute.mock_calls)
    assert "-- optimizer hint" in executed_sql


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_no_template_with_invalid_snowflake_yml(
    mock_execute, mock_cursor, runner, temporary_directory, snapshot
):
    mock_execute.return_value = (mock_cursor(["1"], ["1"]) for _ in range(1))
    snowflake_yml_path = Path(temporary_directory) / "snowflake.yml"
    snowflake_yml_path.write_text(
        """
        invalid
        snowflake
        yml
        """
    )
    result = runner.invoke(["sql", "-q", "select 1"])
    assert result.exit_code == 0, result.output
    assert result.output == snapshot


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_sql_with_old_template_and_invalid_snowflake_yml(
    mock_execute, mock_cursor, runner, temporary_directory, snapshot
):
    mock_execute.return_value = (mock_cursor(["row"], []) for _ in range(1))
    snowflake_yml_path = Path(temporary_directory) / "snowflake.yml"
    snowflake_yml_path.write_text(
        """
        invalid
        snowflake
        yml
        """
    )
    result = runner.invoke(["sql", "-q", "select <% foo %>"])
    assert result.exit_code == 1, result.output
    assert result.output == snapshot


def test_async_query_uses_execute_async():
    """Verifies that async statements use cursor.execute_async() instead of
    cursor.execute(_no_results=True), so the query ID is tracked by the
    connector and connection.close() won't cancel in-flight async queries."""
    mock_cursor = mock.MagicMock()
    mock_cursor.sfqid = "test-query-id-123"

    mock_conn = mock.MagicMock()
    mock_conn.cursor.return_value = mock_cursor

    manager = SqlManager(connection=mock_conn)
    stmts = [
        CompiledStatement(statement="INSERT INTO t VALUES ('v')", execute_async=True),
    ]

    # _execute_compiled_statements is a generator; consume it
    list(
        manager._execute_compiled_statements(  # noqa: SLF001
            stmts, cursor_class=VerboseCursor
        )
    )

    mock_conn.cursor.assert_called_once_with(cursor_class=VerboseCursor)
    mock_cursor.execute_async.assert_called_once_with("INSERT INTO t VALUES ('v')")
    mock_cursor.execute.assert_not_called()


@mock.patch("snowflake.cli.api.sql_execution.BaseSqlExecutor._execute_string")
def test_sql_dry_run_query_and_file_and_stdin(
    mock_execute_string, runner, temporary_directory
):
    res_q = runner.invoke(
        ["sql", "--dry-run", "-D", "v=42", "-q", "select <% v %>;", "--format", "json"]
    )
    assert res_q.exit_code == 0, res_q.output
    assert "select 42;" in res_q.output

    sql_file = Path(temporary_directory) / "q.sql"
    sql_file.write_text("select '&v';")
    res_f = runner.invoke(
        [
            "sql",
            "--dry-run",
            "-D",
            "v=file_val",
            "-f",
            str(sql_file),
            "--format",
            "json",
        ]
    )
    assert res_f.exit_code == 0, res_f.output
    assert "select 'file_val';" in res_f.output

    res_i = runner.invoke(
        ["sql", "--dry-run", "-D", "v=stdin_val", "-i", "--format", "json"],
        input="select '<% v %>';",
    )
    assert res_i.exit_code == 0, res_i.output
    assert "select 'stdin_val';" in res_i.output

    mock_execute_string.assert_not_called()


def test_sql_dry_run_with_repl_errors(runner):
    result = runner.invoke(["sql", "--dry-run"])
    assert result.exit_code != 0
    assert "dry run cannot be used with REPL" in result.output
