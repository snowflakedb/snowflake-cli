import csv
import io
import json
import os
from textwrap import dedent
from types import SimpleNamespace
from unittest import mock

import pytest
from prompt_toolkit.buffer import Buffer
from prompt_toolkit.completion import ThreadedCompleter
from prompt_toolkit.formatted_text import FormattedText
from prompt_toolkit.keys import Keys
from snowflake.cli._plugins.sql.completion.completer import SqlReplCompleter
from snowflake.cli._plugins.sql.manager import SqlManager
from snowflake.cli._plugins.sql.repl import Repl, _print_sql_elapsed
from snowflake.cli._plugins.sql.repl_commands import EditCommand
from snowflake.cli.api.cli_global_context import (
    get_cli_context,
    get_cli_context_manager,
)
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.output.formats import OutputFormat

from tests.sql.conftest import run_repl, sql_output_settings


def test_execute_returns_expected_results_count_with_cursors(repl):
    expected_results_cnt, cursors = repl._execute("select 1;")  # noqa: SLF001

    assert expected_results_cnt == 1
    assert list(cursors)


def test_repl_input_handling(repl, capsys, os_agnostic_snapshot):
    user_inputs = iter(("select 1;", "exit", "y"))

    with (
        mock.patch.object(
            repl.session,
            "prompt",
            side_effect=user_inputs,
        ),
        mock.patch(
            "snowflake.cli._plugins.sql.repl.time.monotonic",
            side_effect=(0.0, 0.123),
        ),
    ):
        repl.run()

    output = capsys.readouterr().out
    os_agnostic_snapshot.assert_match(output)


def test_repl_prints_one_elapsed_footer_per_input(repl, capsys, mock_cursor):
    """One input holding several statements is timed as a whole, not per statement."""
    cursors = [
        mock_cursor(rows=[("1",)], columns=["1"]),
        mock_cursor(rows=[("2",)], columns=["2"]),
    ]

    with (
        mock.patch.object(repl, "_initialize_connection"),
        mock.patch.object(repl, "_execute", return_value=(len(cursors), cursors)),
        mock.patch(
            "snowflake.cli._plugins.sql.repl.time.monotonic", side_effect=(0.0, 0.5)
        ),
        mock.patch.object(
            repl.session,
            "prompt",
            side_effect=iter(("select 1; select 2;", "exit", "y")),
        ),
    ):
        repl.run()

    output = capsys.readouterr().out
    assert output.count("Time Elapsed") == 1
    assert "Time Elapsed: 0.500s" in output


def test_repl_prints_elapsed_after_result_rendering_error(repl, capsys):
    """Statements ran before rendering blew up, so the timing is still reported."""
    with mock.patch(
        "snowflake.cli._plugins.sql.repl.print_result",
        side_effect=Exception("query failed"),
    ):
        run_repl(repl, ("select 1;", "exit", "y"))

    output = capsys.readouterr().out
    assert "Error occurred: query failed" in output
    assert "Time Elapsed: 0.500s" in output
    assert output.index("query failed") < output.index("Time Elapsed")


def test_repl_prints_elapsed_after_execution_error(repl, capsys):
    """Statements ran until execution blew up, so the warning is printed and then the timing."""

    def failing_cursors():
        raise Exception("execution failed")
        yield

    with mock.patch.object(repl, "_execute", return_value=(1, failing_cursors())):
        run_repl(repl, ("select 1;", "exit", "y"))

    output = capsys.readouterr().out
    assert "Error occurred: execution failed" in output
    assert "Time Elapsed: 0.500s" in output
    assert output.index("execution failed") < output.index("Time Elapsed")


def test_repl_skips_elapsed_when_compilation_fails(repl, capsys):
    """Compilation fails before a results count exists — nothing was timed."""
    run_repl(repl, ("select <% missing %>;", "exit", "y"))

    output = capsys.readouterr().out
    assert "Error occurred: SQL rendering error" in output
    assert "Time Elapsed" not in output


def test_repl_skips_elapsed_when_no_statements_found(repl, capsys):
    """A comment-only submission compiles to nothing — no query time to report."""
    run_repl(repl, ("-- just a comment", "exit", "y"))

    output = capsys.readouterr().out
    assert "Error occurred: No SQL statements found to execute." in output
    assert "Time Elapsed" not in output


def test_repl_skips_elapsed_for_empty_input(repl, capsys):
    """Empty and whitespace-only submissions are skipped before timing starts — nothing was timed."""
    run_repl(repl, ("", "   ", "exit", "y"))

    output = capsys.readouterr().out
    assert "Time Elapsed" not in output


def test_repl_skips_elapsed_for_repl_command_only_input(compiling_repl, capsys):
    """A `!command` runs no SQL, so there is no query time to report."""
    run_repl(compiling_repl, ("!queries help", "exit", "y"))

    assert "Time Elapsed" not in capsys.readouterr().out


def test_repl_set_output_format_plain_applies_to_query_on_same_line(
    compiling_repl, capsys
):
    manager = get_cli_context_manager()
    previous = manager.output_format
    manager.output_format = OutputFormat.TABLE
    try:
        run_repl(
            compiling_repl,
            ("!set output_format=plain;\nselect 1;", "exit", "y"),
        )
        output = capsys.readouterr().out
    finally:
        manager.output_format = previous

    assert "1\n1\n" in output
    assert "| 1 |" not in output


def _restore_echo(previous: bool) -> None:
    get_cli_context_manager().echo = previous


def test_repl_echo_defaults_off(compiling_repl, capsys):
    previous = get_cli_context_manager().echo
    try:
        run_repl(compiling_repl, ("select 1;", "exit", "y"))
        output = capsys.readouterr().out
    finally:
        _restore_echo(previous)

    assert "select 1;" not in output
    assert "| 1 |" in output


def test_repl_echo_prints_statement_before_result(compiling_repl, capsys):
    previous = get_cli_context_manager().echo
    try:
        run_repl(compiling_repl, ("!set echo=true\nselect 1;", "exit", "y"))
        output = capsys.readouterr().out
    finally:
        _restore_echo(previous)

    assert output.index("select 1;") < output.index("| 1 |")


def test_repl_echo_false_stops_later_statements(compiling_repl, capsys):
    previous = get_cli_context_manager().echo
    try:
        run_repl(
            compiling_repl,
            ("!set echo=true\nselect 1;", "!set echo=false\nselect 2;", "exit", "y"),
            monotonic_values=(0.0, 0.5, 1.0, 1.5),
        )
        output = capsys.readouterr().out
    finally:
        _restore_echo(previous)

    assert output.count("select 1;") == 1
    assert "select 2;" not in output


def test_repl_echo_empty_value_leaves_default(compiling_repl, capsys):
    previous = get_cli_context_manager().echo
    try:
        run_repl(compiling_repl, ("!set echo=", "select 1;", "exit", "y"))
        output = capsys.readouterr().out
        assert get_cli_context_manager().echo is previous
    finally:
        _restore_echo(previous)

    assert "Invalid value for 'echo'" in output
    assert "select 1;" not in output


def test_repl_echo_skips_repl_commands(compiling_repl, capsys):
    previous = get_cli_context_manager().echo
    try:
        run_repl(compiling_repl, ("!set echo=true\n!queries help", "exit", "y"))
        output = capsys.readouterr().out
    finally:
        _restore_echo(previous)

    assert "!queries" not in output
    assert "FILTER" in output


def test_repl_echo_async_statement_before_query_id(compiling_repl, capsys):
    previous = get_cli_context_manager().echo
    try:
        run_repl(compiling_repl, ("!set echo=true\nselect 1;>", "exit", "y"))
        output = capsys.readouterr().out
    finally:
        _restore_echo(previous)

    assert output.index("select 1") < output.index("01b0-async")
    assert "select 1;>" not in output


def test_repl_echo_tees_statement_into_spool(compiling_repl, capsys, tmp_path):
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    previous = manager.echo
    try:
        run_repl(
            compiling_repl,
            (f'!spool "{spool}"\n!set echo=true\nselect 1;', "exit", "y"),
        )
        output = capsys.readouterr().out
        contents = spool.read_text(encoding="utf-8")
    finally:
        _restore_echo(previous)
        manager.close_spool()

    assert output.index("select 1;") < output.index("| 1 |")
    assert contents.index("select 1;") < contents.index("| 1 |")


def _json_documents(text: str) -> list:
    decoder = json.JSONDecoder()
    index = 0
    documents = []
    while index < len(text):
        while index < len(text) and text[index].isspace():
            index += 1
        if index >= len(text):
            break
        document, index = decoder.raw_decode(text, index)
        documents.append(document)
    return documents


@pytest.mark.parametrize(
    "output_format",
    (OutputFormat.JSON, OutputFormat.JSON_EXT, OutputFormat.CSV),
)
def test_repl_echo_leaves_structured_output_parseable(
    compiling_repl, capsys, tmp_path, output_format
):
    """Echo must not land inside a JSON array or ahead of a CSV header."""
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    previous_echo = manager.echo
    previous_format = manager.output_format
    try:
        run_repl(
            compiling_repl,
            (
                f'!spool "{spool}"',
                f"!set output_format={output_format.value}",
                "!set echo=true",
                "select 1;",
                "exit",
                "y",
            ),
            monotonic_values=tuple(i * 0.5 for i in range(8)),
        )
        output = capsys.readouterr().out
        contents = spool.read_text(encoding="utf-8")
    finally:
        _restore_echo(previous_echo)
        manager.output_format = previous_format
        manager.close_spool()

    assert "select 1;" not in output
    assert "select 1;" not in contents
    if output_format == OutputFormat.CSV:
        rows = [row for row in csv.reader(io.StringIO(contents)) if row]
        assert rows == [["1"], ["1"]]
    else:
        assert _json_documents(contents)[-1] == [[{"1": "1"}]]


def test_repl_echo_off_spool_has_result_only(compiling_repl, capsys, tmp_path):
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    previous = manager.echo
    try:
        run_repl(compiling_repl, (f'!spool "{spool}"\nselect 1;', "exit", "y"))
        contents = spool.read_text(encoding="utf-8")
    finally:
        _restore_echo(previous)
        manager.close_spool()

    assert "select 1;" not in contents
    assert "| 1 |" in contents


def test_repl_skips_elapsed_for_async_only_input(compiling_repl, capsys):
    """An async statement only schedules work — the REPL never waits for it."""
    run_repl(compiling_repl, ("select 1;>", "exit", "y"))

    output = capsys.readouterr().out
    assert "01b0-async" in output
    assert "Time Elapsed" not in output


def test_repl_prints_one_elapsed_footer_for_mixed_sync_and_command_input(
    compiling_repl, capsys
):
    """One synchronous statement alongside a `!command` yields one footer."""
    run_repl(compiling_repl, ("select 1; !queries help;", "exit", "y"))

    output = capsys.readouterr().out
    assert output.count("Time Elapsed") == 1
    assert "Time Elapsed: 0.500s" in output


def test_repl_prints_one_elapsed_footer_for_mixed_sync_and_async_input(
    compiling_repl, capsys
):
    """A sync statement plus an async one still yields one footer — only sync waits."""
    run_repl(compiling_repl, ("select 1; select 2;>", "exit", "y"))

    output = capsys.readouterr().out
    assert "01b0-async" in output
    assert output.count("Time Elapsed") == 1
    assert "Time Elapsed: 0.500s" in output


def test_repl_times_only_the_query_that_survives_an_interrupt(
    repl, capsys, mock_cursor
):
    """Ctrl-C mid-query reports no time, and the next query is still timed."""
    cursors = [mock_cursor(rows=[("2",)], columns=["2"])]

    with mock.patch.object(
        repl, "_execute", side_effect=(KeyboardInterrupt, (len(cursors), cursors))
    ) as mocked_execute:
        run_repl(
            repl,
            ("select 1;", "select 2;", "exit", "y"),
            # The interrupted submission only consumes its start reading, so a
            # footer timed from it would read 10.000s rather than 0.250s.
            monotonic_values=(0.0, 10.0, 10.25),
        )

    output = capsys.readouterr().out
    assert mocked_execute.call_count == 2
    assert output.count("Time Elapsed") == 1
    assert "Time Elapsed: 0.250s" in output


def test_repl_prints_independent_elapsed_footers_for_successive_queries(repl, capsys):
    """Each submission gets its own clock; the second does not inherit the first."""
    run_repl(
        repl,
        ("select 1;", "select 2;", "exit", "y"),
        monotonic_values=(0.0, 0.1, 1.0, 1.4),
    )

    output = capsys.readouterr().out
    assert output.count("Time Elapsed") == 2
    assert "Time Elapsed: 0.100s" in output
    assert "Time Elapsed: 0.400s" in output
    assert output.index("Time Elapsed: 0.100s") < output.index("Time Elapsed: 0.400s")


def test_repl_skips_elapsed_when_rendering_is_interrupted(repl, capsys, mock_cursor):
    """Ctrl-C during result printing is not Exception, so no footer for that query."""
    cursors = [mock_cursor(rows=[("2",)], columns=["2"])]

    with (
        mock.patch(
            "snowflake.cli._plugins.sql.repl.print_result",
            side_effect=(KeyboardInterrupt, None),
        ),
        mock.patch.object(repl, "_execute", return_value=(len(cursors), cursors)),
    ):
        run_repl(
            repl,
            ("select 1;", "select 2;", "exit", "y"),
            monotonic_values=(0.0, 10.0, 10.25),
        )

    output = capsys.readouterr().out
    assert output.count("Time Elapsed") == 1
    assert "Time Elapsed: 0.250s" in output


def test_repl_skips_elapsed_on_ctrl_d(repl, capsys):
    """Ctrl-D at the prompt is EOFError, so the loop prints no elapsed footer."""
    with (
        mock.patch.object(repl, "_initialize_connection"),
        mock.patch.object(repl.session, "prompt", side_effect=EOFError),
    ):
        repl.run()

    output = capsys.readouterr().out
    assert "Time Elapsed" not in output
    assert "Leaving REPL" in output


@pytest.mark.parametrize(
    "user_inputs",
    (
        pytest.param(("exit", "y"), id="exit"),
        pytest.param(("quit", "y"), id="quit"),
        pytest.param(("exit", "n", "exit", "y"), id="hesistate on exit"),
        pytest.param(("quit", "n", "quit", "y"), id="hesistate on quit"),
    ),
)
def test_exit_sequence(user_inputs, repl, os_agnostic_snapshot, capsys):
    user_inputs = iter(user_inputs)

    with mock.patch.object(
        repl.session,
        "prompt",
        side_effect=user_inputs,
    ):
        repl.run()

    output = capsys.readouterr().out
    os_agnostic_snapshot.assert_match(output)


def test_repl_clears_cached_failure_after_query_error(repl):
    """A transient connect failure mid-REPL must not poison the cache for
    the remainder of the session — otherwise every subsequent query would
    re-raise the cached exception until the user relaunches `snow sql`.
    """
    cache = get_cli_context_manager().connection_cache
    with (
        mock.patch.object(repl, "_initialize_connection"),
        mock.patch.object(cache, "clear_failures") as mock_clear_failures,
        mock.patch.object(
            repl, "_execute", side_effect=Exception("transient connect blip")
        ),
        mock.patch.object(
            repl.session, "prompt", side_effect=iter(("select 1;", "exit", "y"))
        ),
    ):
        repl.run()

    mock_clear_failures.assert_called_once()


def test_repl_full_app(runner, os_agnostic_snapshot, mock_cursor):
    user_inputs = iter(("exit", "y"))
    mocked_cursor = [
        mock_cursor(
            rows=[("1",)],
            columns=("1",),
        ),
    ]

    repl_prompt = "snowflake.cli._plugins.sql.repl.PromptSession"
    repl_execute = "snowflake.cli._plugins.sql.repl.Repl._execute"

    with mock.patch(repl_prompt) as mock_prompt:
        mock_instance = mock.MagicMock()
        mock_instance.prompt.side_effect = user_inputs
        mock_prompt.return_value = mock_instance

        with mock.patch(repl_execute, return_value=(1, mocked_cursor)):
            result = runner.invoke(("sql",))
            assert result.exit_code == 0
            os_agnostic_snapshot.assert_match(result.output)


class TestEditCommand:
    """Test cases for the !edit REPL command."""

    @pytest.fixture
    def mock_connection(self):
        """Mock Snowflake connection."""
        return mock.Mock()

    @pytest.fixture
    def edit_command(self):
        """Create EditCommand instance."""
        return EditCommand()

    @pytest.fixture
    def edit_command_with_content(self):
        """Create EditCommand instance with SQL content."""
        return EditCommand(sql_content="SELECT * FROM users;")

    @pytest.fixture
    def setup_repl_context(self, repl):
        """Set up REPL context for testing."""
        context_manager = get_cli_context_manager()

        original_is_repl = context_manager.is_repl
        original_repl_instance = context_manager.repl_instance

        context_manager.is_repl = True
        context_manager.repl_instance = repl

        yield

        context_manager.is_repl = original_is_repl
        context_manager.repl_instance = original_repl_instance

    def test_edit_command_requires_repl_mode(self, edit_command, mock_connection):
        """Test that !edit command raises error when not in REPL mode."""
        context_manager = get_cli_context_manager()
        context_manager.is_repl = False

        with pytest.raises(CliError, match="can only be used in interactive mode"):
            edit_command.execute(mock_connection)

    def test_edit_command_requires_editor_env_var(
        self, edit_command, mock_connection, setup_repl_context
    ):
        """Test that !edit command raises error when EDITOR env var is not set."""
        with mock.patch.dict(os.environ, {}, clear=True):
            with pytest.raises(CliError, match="No editor is set"):
                edit_command.execute(mock_connection)

    @mock.patch("click.edit")
    def test_edit_command_with_provided_content(
        self,
        mock_click_edit,
        edit_command_with_content,
        mock_connection,
        setup_repl_context,
        repl,
    ):
        """Test !edit command with provided SQL content."""
        mock_click_edit.return_value = "SELECT * FROM updated_users;"

        with mock.patch.dict(os.environ, {"EDITOR": "vim"}):
            edit_command_with_content.execute(mock_connection)

        mock_click_edit.assert_called_once_with(
            text="SELECT * FROM users;",
            editor="vim",
            extension=".sql",
            require_save=False,
        )
        assert repl.next_input == "SELECT * FROM updated_users;"

    @mock.patch("click.edit")
    def test_edit_command_with_history_fallback(
        self, mock_click_edit, edit_command, mock_connection, setup_repl_context, repl
    ):
        """Test !edit command falls back to history when no content provided."""
        repl.history.get_strings.return_value = [
            "!queries",
            "SELECT * FROM products;",
            "SELECT * FROM users;",
        ]
        mock_click_edit.return_value = "SELECT * FROM updated_history;"

        with mock.patch.dict(os.environ, {"EDITOR": "nano"}):
            edit_command.execute(mock_connection)

        mock_click_edit.assert_called_once_with(
            text="SELECT * FROM users;",
            editor="nano",
            extension=".sql",
            require_save=False,
        )
        assert repl.next_input == "SELECT * FROM updated_history;"

    @mock.patch("click.edit")
    def test_edit_command_skips_repl_commands_in_history(
        self, mock_click_edit, edit_command, mock_connection, setup_repl_context, repl
    ):
        """Test !edit command skips REPL commands when searching history."""
        repl.history.get_strings.return_value = [
            "!edit",
            "!queries",
            "SELECT * FROM actual_sql;",
            "!result",
        ]
        mock_click_edit.return_value = "SELECT * FROM edited_sql;"

        with mock.patch.dict(os.environ, {"EDITOR": "code"}):
            edit_command.execute(mock_connection)

        mock_click_edit.assert_called_once_with(
            text="SELECT * FROM actual_sql;",
            editor="code",
            extension=".sql",
            require_save=False,
        )

    @mock.patch("click.edit")
    def test_edit_command_empty_history(
        self, mock_click_edit, edit_command, mock_connection, setup_repl_context, repl
    ):
        """Test !edit command with empty history."""
        repl.history.get_strings.return_value = []
        mock_click_edit.return_value = "SELECT 1;"

        with mock.patch.dict(os.environ, {"EDITOR": "vim"}):
            edit_command.execute(mock_connection)

        mock_click_edit.assert_called_once_with(
            text="", editor="vim", extension=".sql", require_save=False
        )

    @mock.patch("click.edit")
    def test_edit_command_editor_returns_none(
        self, mock_click_edit, edit_command, mock_connection, setup_repl_context, repl
    ):
        """Test !edit command when editor is closed without changes."""
        mock_click_edit.return_value = None

        with mock.patch.dict(os.environ, {"EDITOR": "vim"}):
            edit_command.execute(mock_connection)

        assert repl.next_input is None

    @mock.patch("click.edit")
    def test_edit_command_editor_returns_empty_string(
        self, mock_click_edit, edit_command, mock_connection, setup_repl_context, repl
    ):
        """Test !edit command when editor returns empty content."""
        mock_click_edit.return_value = "   \n\n  "

        with mock.patch.dict(os.environ, {"EDITOR": "vim"}):
            edit_command.execute(mock_connection)

        assert repl.next_input is None

    @mock.patch("click.edit")
    def test_edit_command_strips_whitespace(
        self, mock_click_edit, edit_command, mock_connection, setup_repl_context, repl
    ):
        """Test !edit command strips leading/trailing whitespace."""
        mock_click_edit.return_value = "\n\n  SELECT * FROM test;  \n\n"

        with mock.patch.dict(os.environ, {"EDITOR": "vim"}):
            edit_command.execute(mock_connection)

        assert repl.next_input == "SELECT * FROM test;"

    def test_edit_command_from_args_with_content(self):
        """Test EditCommand.from_args with SQL content."""
        result = EditCommand.from_args("SELECT * FROM table;")

        assert result.command is not None
        assert result.command.sql_content == "SELECT * FROM table;"
        assert result.error_message is None

    def test_edit_command_from_args_no_content(self):
        """Test EditCommand.from_args with no content."""
        result = EditCommand.from_args("")

        assert result.command is not None
        assert result.command.sql_content == ""
        assert result.error_message is None

    def test_edit_command_from_args_multiple_words(self):
        """Test EditCommand.from_args with multiple words."""
        result = EditCommand.from_args("SELECT col1, col2 FROM table WHERE id > 1;")

        assert result.command is not None
        assert (
            result.command.sql_content == "SELECT col1, col2 FROM table WHERE id > 1;"
        )

    def test_edit_command_from_args_with_equals_in_sql(self):
        """Test EditCommand.from_args with SQL containing equals (should work with custom parser)."""
        result = EditCommand.from_args("SELECT col1, col2 FROM table WHERE id = 1;")

        # This should now work because EditCommand has custom parsing that doesn't treat '=' as key=value
        assert result.command is not None
        assert (
            result.command.sql_content == "SELECT col1, col2 FROM table WHERE id = 1;"
        )
        assert result.error_message is None

    @mock.patch("click.edit")
    def test_edit_command_integration_with_repl_prompt(
        self, mock_click_edit, edit_command, mock_connection, setup_repl_context, repl
    ):
        """Test integration: !edit command sets next input which is used by repl_prompt."""
        mock_click_edit.return_value = "SELECT * FROM integration_test;"

        with mock.patch.dict(os.environ, {"EDITOR": "vim"}):
            edit_command.execute(mock_connection)

        # Verify that next_input was set correctly
        assert repl.next_input == "SELECT * FROM integration_test;"

        # Mock the session.prompt to return the default text
        with mock.patch.object(repl.session, "prompt") as mock_prompt:
            mock_prompt.return_value = "SELECT * FROM integration_test;"
            repl.repl_prompt("test > ")

        # Verify prompt was called with the correct default
        mock_prompt.assert_called_once()
        call_kwargs = mock_prompt.call_args[1]
        assert call_kwargs["default"] == "SELECT * FROM integration_test;"

        # Verify _next_input is cleared after use
        assert repl.next_input is None


class TestReplPasteHandling:
    """Test cases for REPL paste handling functionality."""

    @pytest.fixture
    def mock_app_buffer(self):
        """Create a mock application with a buffer for testing key bindings."""
        buffer = Buffer()
        app = mock.MagicMock()
        app.current_buffer = buffer
        return app, buffer

    def _find_bracketed_paste_handler(self, key_bindings):
        """Find the bracketed paste handler from key bindings."""
        for binding in key_bindings.bindings:
            if binding.keys == (Keys.BracketedPaste,):
                return binding.handler
        raise AssertionError("BracketedPaste handler not found")

    def _find_enter_handler(self, key_bindings):
        """Find the Enter key handler from key bindings."""
        for binding in key_bindings.bindings:
            if binding.keys == (Keys.Enter,) and hasattr(binding, "filter"):
                return binding.handler
        raise AssertionError("Enter handler not found")

    def _find_control_j_handler(self, key_bindings):
        """Find the Control+J handler from key bindings."""
        for binding in key_bindings.bindings:
            if binding.keys == (Keys.ControlJ,):
                return binding.handler
        raise AssertionError("ControlJ handler not found")

    def test_bracketed_paste_strips_trailing_newlines(self, repl, mock_app_buffer):
        """Test that bracketed paste strips trailing newlines from pasted content."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        sql_with_trailing_newlines = "SELECT * FROM table;\n\n\n"
        paste_event = mock.MagicMock()
        paste_event.app = app
        paste_event.data = sql_with_trailing_newlines

        paste_handler = self._find_bracketed_paste_handler(key_bindings)
        paste_handler(paste_event)

        expected_clean_sql = "SELECT * FROM table;"
        assert buffer.text == expected_clean_sql
        assert not buffer.text.endswith("\n")

    def test_bracketed_paste_handles_mixed_line_endings(self, repl, mock_app_buffer):
        """Test that bracketed paste handles both \\n and \\r\\n line endings."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        sql_with_mixed_endings = "SELECT 1;\r\nSELECT 2;\n\r\n\n"
        paste_event = mock.MagicMock()
        paste_event.app = app
        paste_event.data = sql_with_mixed_endings

        paste_handler = self._find_bracketed_paste_handler(key_bindings)
        paste_handler(paste_event)

        expected_normalized_sql = "SELECT 1;\nSELECT 2;"
        assert buffer.text == expected_normalized_sql
        assert not buffer.text.endswith(("\n", "\r"))

    def test_bracketed_paste_preserves_internal_newlines(self, repl, mock_app_buffer):
        """Test that internal newlines in pasted content are preserved."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        multiline_sql_with_trailing_newlines = (
            "SELECT\n  column1,\n  column2\nFROM table;\n\n"
        )
        paste_event = mock.MagicMock()
        paste_event.app = app
        paste_event.data = multiline_sql_with_trailing_newlines

        paste_handler = self._find_bracketed_paste_handler(key_bindings)
        paste_handler(paste_event)

        expected_multiline_sql = "SELECT\n  column1,\n  column2\nFROM table;"
        assert buffer.text == expected_multiline_sql

    def test_bracketed_paste_handles_carriage_return_only(self, repl, mock_app_buffer):
        """Test that bracketed paste handles \\r (carriage return only) line endings."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        sql_with_cr_endings = "SELECT 1;\rSELECT 2;\r\r"
        paste_event = mock.MagicMock()
        paste_event.app = app
        paste_event.data = sql_with_cr_endings

        paste_handler = self._find_bracketed_paste_handler(key_bindings)
        paste_handler(paste_event)

        expected_normalized_sql = "SELECT 1;\nSELECT 2;"
        assert buffer.text == expected_normalized_sql

    def test_enter_key_with_semicolon_at_meaningful_end(self, repl, mock_app_buffer):
        """Test Enter key behavior when cursor is at meaningful content end with semicolon."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        sql_with_trailing_whitespace = "SELECT 1;   \n  "
        meaningful_content = "SELECT 1;"
        buffer.text = sql_with_trailing_whitespace
        buffer.cursor_position = len(meaningful_content)
        buffer.validate_and_handle = mock.MagicMock()

        enter_event = mock.MagicMock()
        enter_event.app = app

        enter_handler = self._find_enter_handler(key_bindings)
        enter_handler(enter_event)

        buffer.validate_and_handle.assert_called_once()

    def test_enter_key_without_semicolon_adds_newline(self, repl, mock_app_buffer):
        """Test Enter key adds newline when no semicolon at meaningful content end."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        incomplete_sql = "SELECT 1"
        buffer.text = incomplete_sql
        buffer.cursor_position = len(buffer.text)

        enter_event = mock.MagicMock()
        enter_event.app = app

        enter_handler = self._find_enter_handler(key_bindings)
        enter_handler(enter_event)

        expected_sql_with_newline = "SELECT 1\n"
        assert buffer.text == expected_sql_with_newline

    def test_enter_key_with_cursor_in_middle_submits(self, repl, mock_app_buffer):
        """Test Enter key submits a semicolon-terminated buffer from any cursor."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        complete_sql = "SELECT 1;"
        cursor_in_middle_position = 3
        buffer.text = complete_sql
        buffer.cursor_position = cursor_in_middle_position
        buffer.validate_and_handle = mock.MagicMock()

        enter_event = mock.MagicMock()
        enter_event.app = app

        enter_handler = self._find_enter_handler(key_bindings)
        enter_handler(enter_event)

        buffer.validate_and_handle.assert_called_once()
        assert buffer.text == complete_sql

    def test_enter_key_with_cursor_on_earlier_line_submits(self, repl, mock_app_buffer):
        """Test Enter key submits a multiline buffer with the cursor on an earlier line."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        multiline_sql = "SELECT 1,\n  2\nFROM dual;"
        buffer.text = multiline_sql
        buffer.cursor_position = len("SELECT 1,")
        buffer.validate_and_handle = mock.MagicMock()

        enter_event = mock.MagicMock()
        enter_event.app = app

        enter_handler = self._find_enter_handler(key_bindings)
        enter_handler(enter_event)

        buffer.validate_and_handle.assert_called_once()
        assert buffer.text == multiline_sql

    def test_enter_key_with_incomplete_input_in_middle_adds_newline(
        self, repl, mock_app_buffer
    ):
        """Test Enter key inserts a newline at the cursor for incomplete input."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        incomplete_sql = "SELECT 1"
        buffer.text = incomplete_sql
        buffer.cursor_position = 3

        enter_event = mock.MagicMock()
        enter_event.app = app

        enter_handler = self._find_enter_handler(key_bindings)
        enter_handler(enter_event)

        assert buffer.text == "SEL\nECT 1"

    def test_control_j_adds_newline_to_semicolon_terminated_input(
        self, repl, mock_app_buffer
    ):
        """Test Ctrl+J inserts a newline instead of submitting complete input."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        complete_sql = "SELECT 1;"
        buffer.text = complete_sql
        buffer.cursor_position = len(complete_sql)
        buffer.validate_and_handle = mock.MagicMock()

        control_j_event = mock.MagicMock()
        control_j_event.app = app

        control_j_handler = self._find_control_j_handler(key_bindings)
        control_j_handler(control_j_event)

        assert buffer.text == "SELECT 1;\n"
        buffer.validate_and_handle.assert_not_called()

    def test_enter_key_handles_exit_keywords(self, repl, mock_app_buffer):
        """Test Enter key handles exit keywords correctly."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        exit_command = "exit"
        buffer.text = exit_command
        buffer.cursor_position = len(buffer.text)
        buffer.validate_and_handle = mock.MagicMock()

        enter_event = mock.MagicMock()
        enter_event.app = app

        enter_handler = self._find_enter_handler(key_bindings)
        enter_handler(enter_event)

        buffer.validate_and_handle.assert_called_once()

    @pytest.mark.parametrize("exit_keyword", ["exit", "quit", "EXIT", "QUIT"])
    def test_enter_key_handles_all_exit_keywords(
        self, exit_keyword, repl, mock_app_buffer
    ):
        """Test Enter key handles all exit keywords case-insensitively."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        buffer.text = exit_keyword
        buffer.cursor_position = len(buffer.text)
        buffer.validate_and_handle = mock.MagicMock()

        enter_event = mock.MagicMock()
        enter_event.app = app

        enter_handler = self._find_enter_handler(key_bindings)
        enter_handler(enter_event)

        buffer.validate_and_handle.assert_called_once()

    def test_paste_and_enter_integration(self, repl, mock_app_buffer):
        """Test integration of paste handling followed by Enter key."""
        app, buffer = mock_app_buffer
        key_bindings = repl._setup_key_bindings()  # noqa: SLF001

        sql_query_with_trailing_newlines = "SELECT * FROM users WHERE id = 1;\n\n\n"
        paste_event = mock.MagicMock()
        paste_event.app = app
        paste_event.data = sql_query_with_trailing_newlines

        paste_handler = self._find_bracketed_paste_handler(key_bindings)
        paste_handler(paste_event)

        expected_clean_query = "SELECT * FROM users WHERE id = 1;"
        assert buffer.text == expected_clean_query

        buffer.cursor_position = len(buffer.text)
        buffer.validate_and_handle = mock.MagicMock()

        enter_event = mock.MagicMock()
        enter_event.app = app

        enter_handler = self._find_enter_handler(key_bindings)
        enter_handler(enter_event)

        buffer.validate_and_handle.assert_called_once()


@pytest.mark.parametrize(
    "command_args, env_var, config_value, ask_yn_called",
    [
        # test command arg
        (["--no-prompt-exit-repl"], {}, {}, False),
        # test env var
        ([], {"SNOWFLAKE_CLI_NO_PROMPT_EXIT_REPL": "true"}, {}, False),
        # test config value
        ([], {}, {"no_prompt_exit_repl": "true"}, False),
        # test default
        ([], {}, {}, True),
    ],
)
@mock.patch("snowflake.cli.api.config.get_config_section")
@mock.patch("snowflake.cli._plugins.sql.repl.Repl.ask_yn")
@mock.patch("snowflake.cli._plugins.sql.repl.Repl.repl_prompt")
@mock.patch("snowflake.cli._plugins.sql.repl.Repl._initialize_connection")
def test_no_prompt_exit_repl(
    mock__initialize_connection,
    mock_repl_prompt,
    mock_ask_yn,
    mock_get_config_section,
    runner,
    command_args,
    env_var,
    config_value,
    ask_yn_called,
):
    mock_repl_prompt.side_effect = EOFError
    mock_ask_yn.return_value = True
    mock_get_config_section.return_value = config_value

    with mock.patch.dict(os.environ, env_var):
        runner.invoke(["sql", *command_args])

    assert mock_ask_yn.called is ask_yn_called


def test_repl_keeps_historical_default_prompt(repl):
    repl.session.prompt = mock.Mock(return_value="exit")
    repl.repl_prompt()
    assert repl.session.prompt.call_args.args[0] == " > "


def test_repl_prompt_disables_complete_while_typing(repl):
    repl.session.prompt = mock.Mock(return_value="exit")
    repl.repl_prompt()
    assert repl.session.prompt.call_args.kwargs["complete_while_typing"] is False


def test_repl_uses_sql_repl_completer_when_auto_completion_enabled(repl):
    repl.session.prompt = mock.Mock(return_value="exit")
    repl.repl_prompt()
    completer = repl.session.prompt.call_args.kwargs["completer"]
    assert isinstance(completer, ThreadedCompleter)
    assert isinstance(completer.completer, SqlReplCompleter)


def test_repl_prompt_shows_fetch_spinner_while_catalog_fetches(repl):
    repl.session.prompt = mock.Mock(return_value="exit")
    repl.repl_prompt()
    rprompt = repl.session.prompt.call_args.kwargs["rprompt"]
    assert rprompt() == []
    with repl._fetch_indicator.running():  # noqa: SLF001
        assert "fetching names" in rprompt()[0][1]
    assert rprompt() == []


def test_repl_uses_no_completer_when_auto_completion_disabled():
    repl = Repl(SqlManager(), auto_completion=False)
    repl.session.prompt = mock.Mock(return_value="exit")
    repl.repl_prompt()
    assert repl.session.prompt.call_args.kwargs["completer"] is None
    assert repl.session.prompt.call_args.kwargs["complete_while_typing"] is False
    assert repl.session.prompt.call_args.kwargs["rprompt"] is None


@pytest.mark.parametrize(
    "env_var, config_value, expected",
    [
        ({}, {}, True),
        ({}, {"auto_completion": "false"}, False),
        ({"SNOWFLAKE_CLI_AUTO_COMPLETION": "false"}, {}, False),
        ({"SNOWFLAKE_CLI_AUTO_COMPLETION": "true"}, {"auto_completion": "false"}, True),
    ],
)
@mock.patch("snowflake.cli.api.config.get_config_section")
@mock.patch("snowflake.cli._plugins.sql.repl.Repl")
def test_auto_completion_config_is_passed_to_repl(
    mock_repl_cls,
    mock_get_config_section,
    runner,
    env_var,
    config_value,
    expected,
):
    mock_repl_cls.return_value.run.return_value = None
    mock_get_config_section.return_value = config_value

    with mock.patch.dict(os.environ, env_var):
        result = runner.invoke(["sql"])

    assert result.exit_code == 0
    assert mock_repl_cls.call_args.kwargs["auto_completion"] is expected


def _config_with_prompt_format(prompt_format: str | None) -> str:
    config = dedent(
        """\
        [connections.default]
        database = "db_for_test"
        schema = "test_public"
        role = "test_role"
        warehouse = "xs"
        password = "dummy_password"
        """
    )
    if prompt_format is not None:
        config += f"\n[cli]\nprompt_format = {prompt_format}\n"
    return config


@pytest.mark.parametrize(
    "command_args, config_prompt_format, env_prompt_format, expected",
    [
        (["--prompt-format", "[user]>"], None, None, "[user]>"),
        ([], '"[database]>"', None, "[database]>"),
        (["--prompt-format", "[user]>"], '"[database]>"', None, "[user]>"),
        ([], None, None, None),
        # This option deliberately has no environment variable, so the
        # environment must never win over config.toml or supply a value.
        ([], '"[database]>"', "[schema]>", "[database]>"),
        ([], None, "[schema]>", None),
        (["--prompt-format", "[user]>"], None, "[schema]>", "[user]>"),
    ],
)
@mock.patch("snowflake.cli._plugins.sql.repl.Repl")
def test_prompt_format_sources(
    mock_repl_cls,
    runner,
    config_file,
    monkeypatch,
    command_args,
    config_prompt_format,
    env_prompt_format,
    expected,
):
    mock_repl_cls.return_value.run.return_value = None
    if env_prompt_format is None:
        monkeypatch.delenv("SNOWFLAKE_CLI_PROMPT_FORMAT", raising=False)
    else:
        monkeypatch.setenv("SNOWFLAKE_CLI_PROMPT_FORMAT", env_prompt_format)

    with config_file(_config_with_prompt_format(config_prompt_format)) as cfg:
        result = runner.invoke_with_config_file(cfg, ["sql", *command_args])

    assert result.exit_code == 0, result.output
    assert mock_repl_cls.call_args.kwargs["prompt_format"] == expected


def _connection_for_prompt(**overrides):
    values = dict(
        user="alice",
        host="host.example",
        account="acct",
        role="SYSADMIN",
        warehouse="WH",
        database="DB1",
        schema="PUBLIC",
    )
    values.update(overrides)
    return SimpleNamespace(**values)


def test_repl_expands_configured_prompt_format(mock_cursor):
    mocked_cursor = [
        mock_cursor(rows=[("1",)], columns=["1"]),
    ]
    connection = _connection_for_prompt()
    with mock.patch.object(SqlManager, "_execute_string", return_value=mocked_cursor):
        repl = Repl(
            SqlManager(connection=connection), prompt_format="[user]@[database]>"
        )
        repl.session.prompt = mock.Mock(side_effect=["exit", "y"])
        repl.run()
    prompt_messages = [call.args[0] for call in repl.session.prompt.call_args_list]
    assert "alice@DB1>" in prompt_messages


@pytest.mark.parametrize(
    "attribute, statement, updated_value",
    [
        ("database", "USE DATABASE DB2;", "DB2"),
        ("warehouse", "USE WAREHOUSE WH2;", "WH2"),
        ("role", "USE ROLE SECURITYADMIN;", "SECURITYADMIN"),
        ("schema", "USE SCHEMA PRIVATE;", "PRIVATE"),
    ],
)
def test_next_repl_prompt_reflects_use_statement(
    mock_cursor, attribute, statement, updated_value
):
    mocked_cursor = [
        mock_cursor(rows=[("1",)], columns=["1"]),
    ]
    connection = _connection_for_prompt()
    original = getattr(connection, attribute)

    def execute_and_update_connection(sql_text, **kwargs):
        if "use " in sql_text.lower():
            setattr(connection, attribute, updated_value)
        return mocked_cursor

    with mock.patch.object(
        SqlManager, "_execute_string", side_effect=execute_and_update_connection
    ):
        repl = Repl(SqlManager(connection=connection), prompt_format=f"[{attribute}]>")
        repl.session.prompt = mock.Mock(side_effect=[statement, "exit", "y"])
        repl.run()

    prompt_messages = [call.args[0] for call in repl.session.prompt.call_args_list]
    assert prompt_messages[0] == f"{original}>"
    assert prompt_messages[1] == f"{updated_value}>"


def test_repl_prompt_uses_connection_from_latest_successful_query(mock_cursor):
    first = _connection_for_prompt(database="OLD")
    second = _connection_for_prompt(database="NEW")

    class _Manager:
        def __init__(self):
            self.connection = first
            self._calls = 0

        def execute(self, **kwargs):
            self._calls += 1
            if self._calls > 1:
                self.connection = second
            return 1, iter([mock_cursor(rows=[("1",)], columns=["1"])])

    repl = Repl(_Manager(), prompt_format="[database]>")
    repl.session.prompt = mock.Mock(side_effect=["select 1;", "exit", "y"])
    repl.run()

    prompt_messages = [call.args[0] for call in repl.session.prompt.call_args_list]
    assert prompt_messages[0] == "OLD>"
    assert prompt_messages[1] == "NEW>"


def test_prompt_format_rejects_non_string_config(runner, config_file):
    config = dedent(
        """\
        [connections.default]
        database = "db_for_test"
        schema = "test_public"
        role = "test_role"
        warehouse = "xs"
        password = "dummy_password"

        [cli]
        prompt_format = true
        """
    )
    with config_file(config) as cfg:
        result = runner.invoke_with_config_file(cfg, ["sql"])

    assert result.exit_code != 0
    assert "Expected a string for cli.prompt_format" in result.output


@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager")
def test_prompt_format_invalid_config_ignored_for_one_shot_inputs(
    mock_manager, runner, config_file, named_temporary_file
):
    mock_manager().execute.return_value = (0, [])
    config = dedent(
        """\
        [connections.default]
        database = "db_for_test"
        schema = "test_public"
        role = "test_role"
        warehouse = "xs"
        password = "dummy_password"

        [cli]
        prompt_format = true
        """
    )
    with named_temporary_file() as sql_file:
        sql_file.write_text("select 1")
        with config_file(config) as cfg:
            query_result = runner.invoke_with_config_file(
                cfg, ["sql", "-q", "select 1"]
            )
            file_result = runner.invoke_with_config_file(
                cfg, ["sql", "-f", str(sql_file)]
            )
            stdin_result = runner.invoke_with_config_file(
                cfg, ["sql", "--stdin"], input="select 1"
            )

    assert query_result.exit_code == 0, query_result.output
    assert file_result.exit_code == 0, file_result.output
    assert stdin_result.exit_code == 0, stdin_result.output


@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager")
def test_prompt_format_flag_ignored_for_one_shot_query(mock_manager, runner):
    mock_manager().execute.return_value = (0, [])
    result = runner.invoke(
        ["sql", "-q", "select 1", "--prompt-format", "[#ff00ff][user]>"]
    )
    assert result.exit_code == 0, result.output
    assert "not supported in this version" not in result.output


@mock.patch("snowflake.cli._plugins.sql.repl.PromptSession")
@mock.patch("snowflake.cli._plugins.sql.repl.Repl._execute")
def test_prompt_format_uses_cli_connection_name(
    mock_execute, mock_prompt_session, runner, mock_cursor
):
    mock_execute.return_value = (1, iter([mock_cursor(["1"], ["1"])]))
    mock_prompt = mock.MagicMock()
    mock_prompt.prompt.side_effect = iter(("exit", "y"))
    mock_prompt_session.return_value = mock_prompt

    result = runner.invoke(["sql", "-c", "full", "--prompt-format", "[connection]>"])

    assert result.exit_code == 0, result.output
    assert mock_prompt.prompt.call_args_list[0].args[0] == "full>"


@pytest.mark.parametrize(
    "colour_token, expected_style",
    [("[#ff00ff]", "fg:#ff00ff"), ("[bg:#00ff00]", "bg:#00ff00")],
)
@mock.patch("snowflake.cli._plugins.sql.repl.PromptSession")
@mock.patch("snowflake.cli._plugins.sql.repl.Repl._execute")
def test_prompt_format_renders_colour_without_warning(
    mock_execute,
    mock_prompt_session,
    runner,
    mock_cursor,
    colour_token,
    expected_style,
):
    mock_execute.return_value = (1, iter([mock_cursor(["1"], ["1"])]))
    mock_prompt = mock.MagicMock()
    mock_prompt.prompt.side_effect = iter(("exit", "y"))
    mock_prompt_session.return_value = mock_prompt

    result = runner.invoke(
        ["sql", "-c", "full", "--prompt-format", f"{colour_token}[connection]>"]
    )

    assert result.exit_code == 0, result.output
    assert colour_token not in result.output
    first_prompt_call = mock_prompt.prompt.call_args_list[0]
    assert first_prompt_call.args[0] == FormattedText([(expected_style, "full>")])
    assert first_prompt_call.kwargs["lexer"] is not None


def test_coloured_prompt_reflects_use_statement(mock_cursor):
    mocked_cursor = [mock_cursor(rows=[("1",)], columns=["1"])]
    connection = _connection_for_prompt(database="DB1")

    def execute_and_update_connection(sql_text, **kwargs):
        if "use " in sql_text.lower():
            connection.database = "DB2"
        return mocked_cursor

    with mock.patch.object(
        SqlManager, "_execute_string", side_effect=execute_and_update_connection
    ):
        repl = Repl(
            SqlManager(connection=connection),
            prompt_format="[#ff00ff][database]>",
        )
        repl.session.prompt = mock.Mock(side_effect=["USE DATABASE DB2;", "exit", "y"])
        repl.run()

    prompt_messages = [call.args[0] for call in repl.session.prompt.call_args_list]
    assert prompt_messages[0] == FormattedText([("fg:#ff00ff", "DB1>")])
    assert prompt_messages[1] == FormattedText([("fg:#ff00ff", "DB2>")])


@mock.patch("snowflake.cli._plugins.sql.repl.PromptSession")
@mock.patch("snowflake.cli._plugins.sql.repl.Repl._execute")
def test_prompt_format_warns_and_drops_unknown_token_in_repl(
    mock_execute, mock_prompt_session, runner, mock_cursor
):
    mock_execute.return_value = (1, iter([mock_cursor(["1"], ["1"])]))
    mock_prompt = mock.MagicMock()
    mock_prompt.prompt.side_effect = iter(("exit", "y"))
    mock_prompt_session.return_value = mock_prompt

    result = runner.invoke(
        ["sql", "-c", "full", "--prompt-format", "[future-token][connection]>"]
    )

    assert result.exit_code == 0, result.output
    assert "[future-token]" in result.output
    assert mock_prompt.prompt.call_args_list[0].args[0] == "full>"


@mock.patch("snowflake.cli._plugins.sql.commands.SqlManager")
def test_prompt_format_unknown_token_warning_skipped_for_one_shot(mock_manager, runner):
    mock_manager().execute.return_value = (0, [])
    result = runner.invoke(
        ["sql", "-q", "select 1", "--prompt-format", "[future-token]>"]
    )
    assert result.exit_code == 0, result.output
    assert "future-token" not in result.output


@pytest.mark.parametrize(
    "output_format",
    (OutputFormat.TABLE, OutputFormat.PLAIN),
)
def test_print_sql_elapsed_human_formats_not_silent(output_format, capsys):
    with sql_output_settings(output_format, silent=False):
        _print_sql_elapsed(0.123)

    assert "Time Elapsed: 0.123s" in capsys.readouterr().out


@pytest.mark.parametrize(
    "output_format",
    (OutputFormat.JSON, OutputFormat.JSON_EXT, OutputFormat.CSV),
)
def test_print_sql_elapsed_skips_structured_formats(output_format, capsys):
    with sql_output_settings(output_format, silent=False):
        _print_sql_elapsed(0.123)

    assert "Time Elapsed" not in capsys.readouterr().out


@pytest.mark.parametrize(
    "output_format",
    (OutputFormat.TABLE, OutputFormat.PLAIN),
)
def test_print_sql_elapsed_human_formats_silent(output_format, capsys):
    with sql_output_settings(output_format, silent=True):
        _print_sql_elapsed(0.123)

    assert "Time Elapsed" not in capsys.readouterr().out


def _attach_spool(timing_in_output_file: bool, timing: bool = True) -> io.StringIO:
    manager = get_cli_context_manager()
    manager.timing = timing
    manager.timing_in_output_file = timing_in_output_file
    manager.spool_stream = io.StringIO()
    return manager.spool_stream


@pytest.mark.parametrize(
    "timing, timing_in_output_file, terminal, spooled",
    (
        (True, False, True, ""),
        (True, True, True, "Time Elapsed: 0.123s\n"),
        (False, True, False, ""),
    ),
)
def test_print_sql_elapsed_timing_flags(
    timing, timing_in_output_file, terminal, spooled, capsys
):
    spool = _attach_spool(timing_in_output_file, timing=timing)
    with sql_output_settings(OutputFormat.TABLE, silent=False):
        _print_sql_elapsed(0.123)

    assert ("Time Elapsed: 0.123s" in capsys.readouterr().out) is terminal
    assert spool.getvalue() == spooled


@pytest.mark.parametrize(
    "quiet, silent",
    ((True, False), (False, True), (True, True)),
)
def test_print_sql_elapsed_spool_ignores_quiet_and_silent(quiet, silent, capsys):
    spool = _attach_spool(timing_in_output_file=True)
    get_cli_context_manager().quiet = quiet
    with sql_output_settings(OutputFormat.TABLE, silent=silent):
        _print_sql_elapsed(0.123)

    assert "Time Elapsed" not in capsys.readouterr().out
    assert spool.getvalue() == "Time Elapsed: 0.123s\n"


@pytest.mark.parametrize(
    "output_format",
    (OutputFormat.JSON, OutputFormat.JSON_EXT, OutputFormat.CSV),
)
def test_print_sql_elapsed_structured_skips_spool(output_format, capsys):
    spool = _attach_spool(timing_in_output_file=True)
    with sql_output_settings(output_format, silent=False):
        _print_sql_elapsed(0.123)

    assert "Time Elapsed" not in capsys.readouterr().out
    assert spool.getvalue() == ""


def test_print_sql_elapsed_timing_in_output_file_without_spool(capsys):
    get_cli_context_manager().timing_in_output_file = True
    with sql_output_settings(OutputFormat.TABLE, silent=False):
        _print_sql_elapsed(0.123)

    assert capsys.readouterr().out.count("Time Elapsed: 0.123s") == 1


@pytest.mark.parametrize(
    "output_format",
    (OutputFormat.JSON, OutputFormat.JSON_EXT, OutputFormat.CSV),
)
def test_repl_skips_elapsed_for_structured_output(output_format, repl, capsys):
    """A footer would corrupt machine-readable output, so the loop prints none."""
    with sql_output_settings(output_format, silent=False):
        run_repl(repl, ("select 1;", "exit", "y"), monotonic_values=(0.0, 0.123))

    assert "Time Elapsed" not in capsys.readouterr().out


def test_repl_prints_elapsed_for_plain_output(repl, capsys):
    with sql_output_settings(OutputFormat.PLAIN, silent=False):
        run_repl(repl, ("select 1;", "exit", "y"), monotonic_values=(0.0, 0.123))

    assert "Time Elapsed: 0.123s" in capsys.readouterr().out


@pytest.mark.parametrize(
    "output_format",
    (OutputFormat.TABLE, OutputFormat.PLAIN),
)
def test_repl_skips_elapsed_when_silent(output_format, repl, capsys):
    """Silent mode hides the footer even though the table format allows it."""
    with sql_output_settings(output_format, silent=True):
        run_repl(repl, ("select 1;", "exit", "y"), monotonic_values=(0.0, 0.123))

    assert "Time Elapsed" not in capsys.readouterr().out


def test_repl_quiet_hides_result_and_elapsed_keeps_spool(
    compiling_repl, capsys, tmp_path
):
    spool = tmp_path / "out.txt"
    try:
        run_repl(
            compiling_repl,
            (f'!spool "{spool}"', "!set quiet=true", "select 1;", "exit", "y"),
            monotonic_values=(0.0, 0.5, 1.0, 1.5, 2.0, 2.5),
        )
        output = capsys.readouterr().out
        contents = spool.read_text(encoding="utf-8")
    finally:
        get_cli_context_manager().close_spool()

    assert "| 1 |" not in output
    assert "Time Elapsed" not in output
    assert "| 1 |" in contents


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_repl_option_output_file_spools_without_spool_command(
    mock_execute, mock_cursor, runner, tmp_path
):
    """-o output_file opens the spool before the REPL starts, with no !spool line."""
    mock_execute.side_effect = lambda *args, **kwargs: [
        mock_cursor(rows=[("1",)], columns=["1"])
    ]
    spool = tmp_path / "out.txt"
    prompts = iter(("select 1;", "exit"))
    manager = get_cli_context_manager()
    try:
        with mock.patch(
            "snowflake.cli._plugins.sql.repl.Repl._initialize_connection"
        ), mock.patch(
            "snowflake.cli._plugins.sql.repl.Repl.repl_prompt",
            side_effect=lambda *args, **kwargs: next(prompts, "exit"),
        ):
            result = runner.invoke(
                [
                    "sql",
                    "--no-prompt-exit-repl",
                    "-o",
                    f"output_file={spool}",
                ],
                env={"SNOWFLAKE_CLI_AUTO_COMPLETION": "false"},
            )
        assert result.exit_code == 0, result.output
        contents = spool.read_text(encoding="utf-8")
    finally:
        manager.close_spool()

    assert "| 1 |" in result.output
    assert "| 1 |" in contents
    assert "!spool" not in result.output


@mock.patch("snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string")
def test_repl_option_log_file_writes_repl_logs(
    mock_execute, mock_cursor, runner, tmp_path
):
    """-o log_file routes interactive REPL logs to the specified file."""
    import logging

    def _execute_and_log(*args, **kwargs):
        logging.getLogger("snowflake.cli._plugins.sql").info("repl log marker")
        return [mock_cursor(rows=[("1",)], columns=["1"])]

    mock_execute.side_effect = _execute_and_log
    log_file = tmp_path / "repl.log"
    prompts = iter(("select 1;", "exit"))
    with mock.patch(
        "snowflake.cli._plugins.sql.repl.Repl._initialize_connection"
    ), mock.patch(
        "snowflake.cli._plugins.sql.repl.Repl.repl_prompt",
        side_effect=lambda *args, **kwargs: next(prompts, "exit"),
    ):
        result = runner.invoke(
            [
                "sql",
                "--no-prompt-exit-repl",
                "-o",
                f"log_file={log_file}",
            ],
            env={"SNOWFLAKE_CLI_AUTO_COMPLETION": "false"},
        )
    assert result.exit_code == 0, result.output
    assert "| 1 |" in result.output
    assert "repl log marker" in log_file.read_text(encoding="utf-8")


def _run_spooled_repl(repl, spool, *inputs):
    monotonic_values = [0.0, 0.5] * (len(inputs) + 2)
    try:
        run_repl(
            repl,
            (f'!spool "{spool}"', *inputs, "exit", "y"),
            monotonic_values=monotonic_values,
        )
        return spool.read_text(encoding="utf-8")
    finally:
        get_cli_context_manager().close_spool()


def test_repl_default_spool_keeps_elapsed_on_terminal_only(
    compiling_repl, capsys, tmp_path
):
    contents = _run_spooled_repl(compiling_repl, tmp_path / "out.txt", "select 1;")

    assert "Time Elapsed: 0.500s" in capsys.readouterr().out
    assert "| 1 |" in contents
    assert "Time Elapsed" not in contents


def test_repl_timing_in_output_file_writes_elapsed_after_table(
    compiling_repl, capsys, tmp_path
):
    contents = _run_spooled_repl(
        compiling_repl,
        tmp_path / "out.txt",
        "!set timing_in_output_file=true",
        "select 1;",
    )

    assert capsys.readouterr().out.count("Time Elapsed: 0.500s") == 1
    assert contents.count("Time Elapsed") == 1
    assert contents.splitlines()[-1] == "Time Elapsed: 0.500s"
    assert contents.rindex("| 1 |") < contents.index("Time Elapsed")


def test_repl_quiet_with_timing_in_output_file_spools_elapsed(
    compiling_repl, capsys, tmp_path
):
    contents = _run_spooled_repl(
        compiling_repl,
        tmp_path / "out.txt",
        "!set timing_in_output_file=true",
        "!set quiet=true",
        "select 1;",
    )

    output = capsys.readouterr().out
    assert "| 1 |" not in output
    assert "Time Elapsed" not in output
    assert contents.splitlines()[-1] == "Time Elapsed: 0.500s"
    assert contents.rindex("| 1 |") < contents.index("Time Elapsed")


@pytest.mark.parametrize(
    "inputs, expected",
    (
        (("!set timing_in_output_file=",), False),
        (("!set timing_in_output_file=true", "!set timing_in_output_file="), True),
    ),
)
def test_repl_empty_timing_in_output_file_keeps_current_value(
    inputs, expected, compiling_repl, capsys, tmp_path
):
    contents = _run_spooled_repl(
        compiling_repl, tmp_path / "out.txt", *inputs, "select 1;"
    )

    assert "Invalid value for timing_in_output_file: ''" in capsys.readouterr().out
    assert get_cli_context().timing_in_output_file is expected
    assert ("Time Elapsed: 0.500s" in contents) is expected


def test_repl_reports_failed_elapsed_spool_write_once(repl, capsys):
    class FailingElapsedStream(io.StringIO):
        def write(self, s):
            if s.startswith("Time Elapsed"):
                raise OSError(28, "No space left on device")
            return super().write(s)

    manager = get_cli_context_manager()
    manager.timing_in_output_file = True
    manager.spool_stream = FailingElapsedStream()
    run_repl(repl, ("select 1;", "exit", "y"))

    output = capsys.readouterr().out
    assert output.count("Time Elapsed: 0.500s") == 1
    assert output.count("No space left on device") == 1


def test_repl_quiet_still_prints_errors(compiling_repl, capsys):
    run_repl(
        compiling_repl,
        ("!set quiet=true", "select <% missing %>;", "exit", "y"),
        monotonic_values=(0.0, 0.5, 1.0, 1.5),
    )

    output = capsys.readouterr().out
    assert "Error occurred: SQL rendering error" in output
    assert "| 1 |" not in output


def test_refresh_completion_catalog_disabled_says_so(capsys):
    repl = Repl(SqlManager(), auto_completion=False)
    repl.refresh_completion_catalog()
    assert "disabled" in capsys.readouterr().out.lower()


def test_refresh_completion_catalog_drops_when_enabled():
    from snowflake.cli._plugins.sql.completion.catalog import ObjectCatalog
    from snowflake.cli._plugins.sql.completion.context import CompletionKind

    class Provider:
        def __init__(self):
            self.calls = []

        def lookup(self, kind, path, prefix):
            self.calls.append((kind, path, prefix))
            return ["OLD"]

    repl = Repl(SqlManager(), auto_completion=True)
    assert repl._catalog is not None  # noqa: SLF001
    provider = Provider()
    repl._catalog = ObjectCatalog(provider)  # noqa: SLF001
    repl._sql_manager.on_compiled_success = repl._catalog.on_success  # noqa: SLF001
    repl._catalog.lookup(CompletionKind.TABLE, (), "OL")  # noqa: SLF001
    assert repl._catalog.lookup(CompletionKind.TABLE, (), "OL") == (  # noqa: SLF001
        "OLD",
    )  # noqa: SLF001
    assert repl._catalog.lookup(CompletionKind.TABLE, (), "") == ()  # noqa: SLF001
    assert len(provider.calls) == 1
    repl.refresh_completion_catalog()
    provider.calls.clear()
    assert repl._catalog.lookup(CompletionKind.TABLE, (), "") == ()  # noqa: SLF001
    assert provider.calls == []
    assert repl._catalog.lookup(CompletionKind.TABLE, (), "OL") == (  # noqa: SLF001
        "OLD",
    )  # noqa: SLF001
    assert provider.calls


def test_enabled_repl_wires_success_hook_to_catalog():
    repl = Repl(SqlManager(), auto_completion=True)
    hook = repl._sql_manager.on_compiled_success  # noqa: SLF001
    assert hook is not None
    assert hook.__self__ is repl._catalog  # noqa: SLF001


def test_disabled_session_constructs_no_metadata_provider():
    with mock.patch(
        "snowflake.cli._plugins.sql.repl.SnowflakeMetadataProvider"
    ) as provider_cls:
        repl = Repl(SqlManager(), auto_completion=False)
        repl.refresh_completion_catalog()
    provider_cls.assert_not_called()
    assert repl._completer is None  # noqa: SLF001
    assert repl._catalog is None  # noqa: SLF001


def test_disabled_repl_prompt_cannot_issue_show():
    executes = []

    class Cursor:
        def execute(self, *args, **kwargs):
            executes.append((args, kwargs))
            return self

        def close(self):
            return None

    with mock.patch(
        "snowflake.cli._plugins.sql.repl.SnowflakeMetadataProvider"
    ) as provider_cls:
        repl = Repl(SqlManager(), auto_completion=False)
        repl.session.prompt = mock.Mock(return_value="exit")
        repl.repl_prompt()
    provider_cls.assert_not_called()
    assert repl.session.prompt.call_args.kwargs["completer"] is None
    assert executes == []


def _accepted_payloads():
    from snowflake.cli._plugins.sql.completion.telemetry import build_completion_payload

    payloads = []

    def capture(**kwargs):
        payloads.append(build_completion_payload(**kwargs))

    return payloads, mock.patch(
        "snowflake.cli._plugins.sql.completion.telemetry.emit_completion",
        side_effect=capture,
    )


def _run_in_app(fn):
    import asyncio
    import inspect

    from prompt_toolkit.application import create_app_session
    from prompt_toolkit.application.current import get_app
    from prompt_toolkit.output import DummyOutput

    async def body():
        with create_app_session(output=DummyOutput()):
            get_app().loop = asyncio.get_running_loop()
            result = fn()
            if inspect.isawaitable(result):
                await result

    asyncio.run(body())


def test_apply_completion_emits_accepted_without_names():
    from prompt_toolkit.buffer import CompletionState
    from prompt_toolkit.completion import Completion
    from prompt_toolkit.document import Document

    payloads, patch = _accepted_payloads()
    suggestion = "TELEMETRY_SENTINEL_SUGGESTION"
    seen = {}

    def drive():
        repl = Repl(SqlManager(), auto_completion=True)
        repl._completer._last_slot = "object"  # noqa: SLF001
        repl._completer._last_kind = "table"  # noqa: SLF001
        buffer = repl.session.default_buffer
        document = Document("SEL")
        buffer.set_document(document, bypass_readonly=True)
        buffer.complete_state = CompletionState(
            document,
            completions=[Completion("SELECT", start_position=-3)],
        )
        with patch:
            buffer.complete_next()
            assert not [item for item in payloads if item.get("event") == "accepted"]
            buffer.apply_completion(Completion(suggestion, start_position=0))
        seen["text"] = buffer.text

    _run_in_app(drive)
    accepted = [item for item in payloads if item.get("event") == "accepted"]
    assert len(accepted) == 1
    assert suggestion not in __import__("json").dumps(accepted)
    assert suggestion in seen["text"]


def test_complete_next_emits_accepted_without_names():
    from prompt_toolkit.buffer import CompletionState
    from prompt_toolkit.completion import Completion
    from prompt_toolkit.document import Document

    payloads, patch = _accepted_payloads()
    seen = {}

    def drive():
        repl = Repl(SqlManager(), auto_completion=True)
        repl._completer._last_slot = "keyword"  # noqa: SLF001
        repl._completer._last_kind = "keyword"  # noqa: SLF001
        buffer = repl.session.default_buffer
        document = Document("SEL")
        buffer.set_document(document, bypass_readonly=True)
        buffer.complete_state = CompletionState(
            document,
            completions=[Completion("SELECT", start_position=-3)],
        )
        with patch:
            buffer.complete_next()
            assert not [item for item in payloads if item.get("event") == "accepted"]
            buffer.insert_text(" ")
        seen["text"] = buffer.text

    _run_in_app(drive)
    accepted = [item for item in payloads if item.get("event") == "accepted"]
    assert len(accepted) == 1
    assert accepted[0]["slot"] == "keyword"
    assert "SELECT" not in __import__("json").dumps(accepted)
    assert seen["text"] == "SELECT "


def test_unique_tab_insert_emits_one_accepted():
    import asyncio

    from prompt_toolkit.completion import Completer, Completion
    from prompt_toolkit.document import Document
    from prompt_toolkit.filters import to_filter

    class _SelectCompleter(Completer):
        def get_completions(self, document, complete_event):
            yield Completion("SELECT", start_position=-3)

    payloads, patch = _accepted_payloads()
    seen = {}

    async def drive():
        repl = Repl(SqlManager(), auto_completion=True)
        repl._completer._last_slot = "keyword"  # noqa: SLF001
        repl._completer._last_kind = "keyword"  # noqa: SLF001
        buffer = repl.session.default_buffer
        # Match session.prompt(complete_while_typing=False). A bare False is
        # not callable, and the PromptSession default (True) starts another
        # completion after the unique insert.
        buffer.complete_while_typing = to_filter(False)
        buffer.completer = _SelectCompleter()
        buffer.set_document(Document("SEL", cursor_position=3), bypass_readonly=True)
        with patch:
            buffer.start_completion(insert_common_part=True)
            for _ in range(100):
                if buffer.text == "SELECT":
                    break
                await asyncio.sleep(0.01)
        seen["text"] = buffer.text
        seen["state"] = buffer.complete_state

    _run_in_app(drive)
    accepted = [item for item in payloads if item.get("event") == "accepted"]
    assert seen["text"] == "SELECT"
    assert seen["state"] is None
    assert len(accepted) == 1
    assert accepted[0]["slot"] == "keyword"
    assert "SEL" not in __import__("json").dumps(accepted)


def test_browse_then_cancel_emits_no_accepted():
    from prompt_toolkit.buffer import CompletionState
    from prompt_toolkit.completion import Completion
    from prompt_toolkit.document import Document

    payloads, patch = _accepted_payloads()
    seen = {}

    def drive():
        repl = Repl(SqlManager(), auto_completion=True)
        buffer = repl.session.default_buffer
        document = Document("S")
        buffer.set_document(document, bypass_readonly=True)
        buffer.complete_state = CompletionState(
            document,
            completions=[
                Completion("SELECT", start_position=-1),
                Completion("SHOW", start_position=-1),
                Completion("SET", start_position=-1),
            ],
        )
        with patch:
            buffer.complete_next()
            buffer.complete_next()
            buffer.complete_next()
            buffer.cancel_completion()
        seen["text"] = buffer.text

    _run_in_app(drive)
    accepted = [item for item in payloads if item.get("event") == "accepted"]
    assert accepted == []
    assert seen["text"] == "S"


def test_selection_committed_by_submit_counts_once():
    from prompt_toolkit.buffer import CompletionState
    from prompt_toolkit.completion import Completion
    from prompt_toolkit.document import Document

    def _select(repl):
        buffer = repl.session.default_buffer
        document = Document("SEL")
        buffer.set_document(document, bypass_readonly=True)
        buffer.complete_state = CompletionState(
            document,
            completions=[Completion("SELECT", start_position=-3)],
        )
        buffer.complete_next()

    payloads, patch = _accepted_payloads()

    def drive():
        repl = Repl(SqlManager(), auto_completion=True)
        repl._completer._last_slot = "keyword"  # noqa: SLF001

        def accept(*_args, **_kwargs):
            _select(repl)
            return "SELECT;"

        repl.session.prompt = mock.Mock(side_effect=accept)
        with patch:
            assert repl.repl_prompt() == "SELECT;"

    _run_in_app(drive)
    accepted = [item for item in payloads if item.get("event") == "accepted"]
    assert len(accepted) == 1

    interrupted, interrupt_patch = _accepted_payloads()

    def drive_interrupt():
        repl = Repl(SqlManager(), auto_completion=True)

        def cancel(*_args, **_kwargs):
            _select(repl)
            raise KeyboardInterrupt

        repl.session.prompt = mock.Mock(side_effect=cancel)
        with interrupt_patch:
            with pytest.raises(KeyboardInterrupt):
                repl.repl_prompt()

    _run_in_app(drive_interrupt)
    assert [item for item in interrupted if item.get("event") == "accepted"] == []


def test_repl_loop_drains_completion_telemetry_before_prompt():
    with mock.patch("snowflake.cli._plugins.sql.completion.telemetry.drain") as drain:
        repl = Repl(SqlManager(), auto_completion=True, no_prompt_exit_repl=True)
        repl.repl_prompt = mock.Mock(side_effect=EOFError)
        with pytest.raises(EOFError):
            repl._repl_loop()  # noqa: SLF001
    drain.assert_called_once()

    with mock.patch("snowflake.cli._plugins.sql.completion.telemetry.drain") as drain:
        repl = Repl(SqlManager(), auto_completion=False, no_prompt_exit_repl=True)
        repl.repl_prompt = mock.Mock(side_effect=EOFError)
        with pytest.raises(EOFError):
            repl._repl_loop()  # noqa: SLF001
    drain.assert_not_called()


def _run_repl_with_options(runner, mock_cursor, *options, inputs=("select 1;", "exit")):
    prompts = iter(inputs)
    with mock.patch(
        "snowflake.cli._plugins.sql.manager.SqlExecutionMixin._execute_string",
        side_effect=lambda *args, **kwargs: [mock_cursor(rows=[("1",)], columns=["1"])],
    ), mock.patch(
        "snowflake.cli._plugins.sql.repl.Repl._initialize_connection"
    ), mock.patch(
        "snowflake.cli._plugins.sql.repl.Repl.repl_prompt",
        side_effect=lambda *args, **kwargs: next(prompts, "exit"),
    ):
        return runner.invoke(
            ["sql", "--no-prompt-exit-repl", *options],
            env={"SNOWFLAKE_CLI_AUTO_COMPLETION": "false"},
        )


def test_repl_option_timing_false_hides_elapsed(runner, mock_cursor):
    result = _run_repl_with_options(runner, mock_cursor, "-o", "timing=false")
    assert result.exit_code == 0, result.output
    assert "| 1 |" in result.output
    assert "Time Elapsed" not in result.output
    assert "no effect with -q" not in result.output


def test_repl_option_timing_true_prints_elapsed_without_warning(runner, mock_cursor):
    result = _run_repl_with_options(runner, mock_cursor, "-o", "timing=true")
    assert result.exit_code == 0, result.output
    assert "Time Elapsed" in result.output
    assert "no effect with -q" not in result.output


@pytest.mark.parametrize(
    "timing, quiet, terminal_elapsed, spooled_elapsed",
    (
        ("true", "false", True, True),
        ("true", "true", False, True),
        ("false", "false", False, False),
    ),
)
def test_repl_option_timing_in_output_file_with_output_file_and_quiet(
    runner, mock_cursor, tmp_path, timing, quiet, terminal_elapsed, spooled_elapsed
):
    spool = tmp_path / "out.txt"
    manager = get_cli_context_manager()
    try:
        result = _run_repl_with_options(
            runner,
            mock_cursor,
            "-o",
            f"output_file={spool}",
            "-o",
            "timing_in_output_file=true",
            "-o",
            f"timing={timing}",
            "-o",
            f"quiet={quiet}",
        )
        assert result.exit_code == 0, result.output
        contents = spool.read_text(encoding="utf-8")
    finally:
        manager.close_spool()

    assert ("Time Elapsed" in result.output) is terminal_elapsed
    assert "no effect with -q" not in result.output
    assert "| 1 |" in contents
    assert ("Time Elapsed" in contents) is spooled_elapsed


def test_repl_option_wrap_false_and_set_toggle(runner, mock_connect, mock_cursor):
    result = _run_repl_with_options(
        runner,
        mock_cursor,
        "-o",
        "wrap=false",
        inputs=("select 1;", "!set wrap=true", "select 1;", "exit"),
    )
    assert result.exit_code == 0, result.output
    assert get_cli_context().wrap is True


def test_repl_option_wrap_false_keeps_setting(runner, mock_connect, mock_cursor):
    result = _run_repl_with_options(
        runner,
        mock_cursor,
        "-o",
        "wrap=false",
        inputs=("select 1;", "!set wrap=", "exit"),
    )
    assert result.exit_code == 0, result.output
    assert "Invalid value for wrap: ''" in result.output
    assert get_cli_context().wrap is False
