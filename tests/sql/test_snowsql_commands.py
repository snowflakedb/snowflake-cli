import logging
from unittest import mock

import pytest
from snowflake.cli._plugins.sql.repl_commands import (
    AbortCommand,
    CompileCommandResult,
    QueriesCommand,
    RehashCommand,
    ReplCommand,
    ResultCommand,
    SetCommand,
    SpoolCommand,
    UnknownCommandError,
    compile_repl_command,
)
from snowflake.cli.api.cli_global_context import (
    get_cli_context,
    get_cli_context_manager,
)
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.output.formats import OutputFormat

from tests_common import IS_WINDOWS

_FAKE_QID = "00000000-0000-0000-0000-000000000000"

PRINT_RESULT = "snowflake.cli._plugins.sql.repl_commands.print_result"


def test_result_from_args():
    assert ResultCommand.from_args(["incorrect_id"], {}) == CompileCommandResult(
        error_message="Invalid query ID passed to 'result' command: incorrect_id"
    )
    assert ResultCommand.from_args([], {}) == CompileCommandResult(
        error_message="No arguments passed to 'result' command. Usage: `!result <query id>`"
    )
    assert ResultCommand.from_args([1, 2], {}) == CompileCommandResult(
        error_message="Too many arguments passed to 'result' command. Usage: `!result <query id>`"
    )
    assert ResultCommand.from_args([], {"unwanted": "kwarg"}) == CompileCommandResult(
        error_message="Invalid argument passed to 'result' command: unwanted=kwarg"
    )
    assert ResultCommand.from_args([_FAKE_QID], {}) == CompileCommandResult(
        command=ResultCommand(_FAKE_QID)
    )


def test_abort_from_args():
    assert AbortCommand.from_args(["incorrect_id"], {}) == CompileCommandResult(
        error_message="Invalid query ID passed to 'abort' command: incorrect_id"
    )
    assert AbortCommand.from_args([], {}) == CompileCommandResult(
        error_message="No arguments passed to 'abort' command. Usage: `!abort <query id>`"
    )
    assert AbortCommand.from_args([1, 2], {}) == CompileCommandResult(
        error_message="Too many arguments passed to 'abort' command. Usage: `!abort <query id>`"
    )
    assert AbortCommand.from_args([], {"unwanted": "kwarg"}) == CompileCommandResult(
        error_message="Invalid argument passed to 'abort' command: unwanted=kwarg"
    )
    assert AbortCommand.from_args([_FAKE_QID], {}) == CompileCommandResult(
        command=AbortCommand(_FAKE_QID)
    )


@mock.patch(PRINT_RESULT)
def test_result_execute(mock_print, mock_ctx):
    command = ResultCommand(_FAKE_QID)
    ctx = mock_ctx()
    command.execute(ctx)
    ctx.cursor().query_result.assert_called_once_with(_FAKE_QID)
    mock_print.assert_called_once()


@mock.patch(PRINT_RESULT)
def test_abort_execute(mock_print, mock_ctx):
    command = AbortCommand(_FAKE_QID)
    ctx = mock_ctx()
    command.execute(ctx)
    ctx.cursor().execute.assert_called_once_with(
        "SELECT SYSTEM$CANCEL_QUERY(%s)",
        ("00000000-0000-0000-0000-000000000000",),
    )
    mock_print.assert_called_once()


def test_queries_from_args():
    # default values
    assert QueriesCommand.from_args([], {}) == (
        CompileCommandResult(
            command=QueriesCommand(amount=25, from_current_session=True)
        )
    )

    # session is set only if kwargs are empty
    assert QueriesCommand.from_args([], {"amount": "3"}) == (
        CompileCommandResult(
            command=QueriesCommand(amount=3, from_current_session=False)
        )
    )

    # unless "session" arg is provided
    assert QueriesCommand.from_args(["session"], {"amount": "3"}) == (
        CompileCommandResult(
            command=QueriesCommand(amount=3, from_current_session=True)
        )
    )

    # help
    assert QueriesCommand.from_args(["help", "session"], {"amount": 3}) == (
        CompileCommandResult(command=QueriesCommand(help_mode=True))
    )

    # all arguments
    assert QueriesCommand.from_args(
        ["session"],
        {
            "warehouse": "warehouse",
            "user": "user",
            "amount": "3",
            "start": "1234",
            "end": "5678",
            "duration": "200",
            "type": "insert",
            "status": "running",
        },
    ) == (
        CompileCommandResult(
            command=QueriesCommand(
                help_mode=False,
                from_current_session=True,
                amount=3,
                user="user",
                warehouse="warehouse",
                start_timestamp_ms=1234,
                end_timestamp_ms=5678,
                duration="200",
                stmt_type="INSERT",
                status="RUNNING",
            )
        )
    )

    # start_date and end_date conversion
    assert QueriesCommand.from_args(
        [],
        {
            "start_date": "2025-05-05T00:00:00+00:00",
            "end_date": "2025-05-05T00:00:01+00:00",
        },
    ) == CompileCommandResult(
        command=QueriesCommand(
            start_timestamp_ms=1746403200000, end_timestamp_ms=1746403201000
        )
    )

    # errors
    assert QueriesCommand.from_args(["unknown_arg"], {}) == (
        CompileCommandResult(
            error_message="Invalid argument passed to 'queries' command: unknown_arg"
        )
    )
    assert QueriesCommand.from_args([], {"unknown": "kwarg"}) == (
        CompileCommandResult(
            error_message="Invalid argument passed to 'queries' command: unknown=kwarg"
        )
    )
    assert QueriesCommand.from_args([], {"amount": "text"}) == (
        CompileCommandResult(
            error_message="Invalid argument passed to 'amount' filter: text"
        )
    )
    assert QueriesCommand.from_args([], {"type": "invalid"}) == (
        CompileCommandResult(
            error_message="Invalid argument passed to 'type' filter: INVALID"
        )
    )
    assert QueriesCommand.from_args([], {"status": "invalid"}) == (
        CompileCommandResult(
            error_message="Invalid argument passed to 'status' filter: INVALID"
        )
    )
    assert QueriesCommand.from_args([], {"start": "23456aba"}) == (
        CompileCommandResult(
            error_message="Invalid argument passed to 'start' filter: 23456aba"
        )
    )
    assert QueriesCommand.from_args([], {"end": "23456aba"}) == (
        CompileCommandResult(
            error_message="Invalid argument passed to 'end' filter: 23456aba"
        )
    )
    assert QueriesCommand.from_args([], {"start_date": "not-a-date"}) == (
        CompileCommandResult(
            error_message="Invalid date format passed to 'start_date' filter: not-a-date"
        )
    )
    assert QueriesCommand.from_args([], {"end_date": "not-a-date"}) == (
        CompileCommandResult(
            error_message="Invalid date format passed to 'end_date' filter: not-a-date"
        )
    )
    assert QueriesCommand.from_args([], {"start": 123, "start_date": "2025-05-01"}) == (
        CompileCommandResult(
            error_message="'start_date' filter cannot be used with 'start' filter"
        )
    )
    assert QueriesCommand.from_args([], {"end": 123, "end_date": "2025-05-01"}) == (
        CompileCommandResult(
            error_message="'end_date' filter cannot be used with 'end' filter"
        )
    )
    assert QueriesCommand.from_args("Amount=3") == CompileCommandResult(
        command=QueriesCommand(amount=3, from_current_session=False)
    )
    assert QueriesCommand.from_args("amount=1 Amount=2") == CompileCommandResult(
        error_message="Duplicated argument 'amount'"
    )


@pytest.mark.parametrize(
    "status",
    ["RUNNING", "SUCCEEDED", "FAILED", "BLOCKED", "QUEUED", "ABORTED"],
)
def test_queries_status_values(status):
    assert QueriesCommand.from_args(
        [], {"status": status.capitalize()}
    ) == CompileCommandResult(command=QueriesCommand(status=status.upper()))


@pytest.mark.parametrize(
    "type_",
    [
        "ANY",
        "SELECT",
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "MULTI_TABLE_INSERT",
        "COPY",
        "COMMIT",
        "ROLLBACK",
        "BEGIN_TRANSACTION",
        "SHOW",
        "GRANT",
        "CREATE",
        "ALTER",
    ],
)
def test_queries_type_values(type_):
    assert QueriesCommand.from_args(
        [], {"type": type_.capitalize()}
    ) == CompileCommandResult(command=QueriesCommand(stmt_type=type_.upper()))


@mock.patch("time.time")
@mock.patch(PRINT_RESULT)
@pytest.mark.parametrize("current_session", [True, False])
def test_queries_execute(mock_print, mock_time, mock_ctx, current_session):
    mock_time.return_value = "mocked_time"
    ctx = mock_ctx()
    ctx.session_id = "mocked_session_id"
    QueriesCommand(
        help_mode=False,
        from_current_session=current_session,
        amount=3,
        user="user",
        warehouse="warehouse",
        start_timestamp_ms=2345,
        end_timestamp_ms=6789,
        duration="200",
        stmt_type="INSERT",
        status="RUNNING",
    ).execute(ctx)

    expected_url = (
        "/monitoring/queries?_dc=mocked_time&includeDDL=false&max=3&user=user&wh=warehouse"
        "&start=2345&end=6789&min_duration=200"
        f"{'&session_id=mocked_session_id' if current_session else ''}"
        "&subset=RUNNING&stmt_type=INSERT"
    )
    ctx.rest.request.assert_called_once_with(
        url=expected_url, method="get", client="rest"
    )
    mock_print.assert_called_once()


@mock.patch(PRINT_RESULT)
def test_queries_execute_help(mock_print, mock_ctx):
    ctx = mock_ctx()
    ctx.session_id = "mocked_session_id"
    QueriesCommand(help_mode=True).execute(ctx)

    ctx.rest.request.assert_not_called()
    mock_print.assert_called_once()


@pytest.mark.parametrize(
    "command,args,expected",
    [
        ("!result", [_FAKE_QID], ResultCommand(_FAKE_QID)),
        ("!abort", [_FAKE_QID], AbortCommand(_FAKE_QID)),
        ("!queries", ["amount=3", "user=jdoe"], QueriesCommand(amount=3, user="jdoe")),
        ("!rehash", [], RehashCommand()),
        (
            "!set",
            ["output_format=plain"],
            SetCommand(option="output_format", value="plain"),
        ),
        ("!set", ["quiet=true"], SetCommand(option="quiet", value="true")),
        ("!set", ["timing=on"], SetCommand(option="timing", value="on")),
        (
            "!set",
            ["timing_in_output_file=false"],
            SetCommand(option="timing_in_output_file", value="false"),
        ),
        (
            "!set",
            ["output_file=out.txt"],
            SetCommand(option="output_file", value="out.txt"),
        ),
        (
            "!set",
            ['output_file="my out.txt"'],
            SetCommand(option="output_file", value="my out.txt"),
        ),
        (
            "!set",
            ["output_file=a=b.txt"],
            SetCommand(option="output_file", value="a=b.txt"),
        ),
        (
            "!set",
            ["output_file=a b"],
            SetCommand(option="output_file", value="a b"),
        ),
        (
            "!set",
            ["OUTPUT_FILE=out.txt"],
            SetCommand(option="output_file", value="out.txt"),
        ),
        (
            "!set",
            ["output_file=off"],
            SetCommand(option="output_file", value="off"),
        ),
        ("!spool", ["out.txt"], SpoolCommand(path="out.txt")),
        ("!spool", ["off"], SpoolCommand(path=None)),
        (
            "!spool",
            [],
            "No arguments passed to 'spool' command. Usage: `!spool <file>` | `!spool off`",
        ),
        ("!QuERies", ["session"], QueriesCommand(from_current_session=True)),
        (
            "!ResUlT",
            [],
            "No arguments passed to 'result' command. Usage: `!result <query id>`",
        ),
        (
            "!AbORT",
            ["incorrect_id"],
            "Invalid query ID passed to 'abort' command: incorrect_id",
        ),
        ("!unknown", [], "Unknown command '!unknown'"),
    ],
)
def test_compile_commands(command, args, expected):
    if isinstance(expected, ReplCommand):
        expected_result = CompileCommandResult(command=expected)
    else:
        expected_result = CompileCommandResult(error_message=expected)

    # Construct the full command string as it would appear in real usage
    if args:
        full_command = f"{command} {' '.join(args)}"
    else:
        full_command = command

    if expected == "Unknown command '!unknown'":
        # For unknown commands, we expect an UnknownCommandError to be raised
        with pytest.raises(UnknownCommandError) as exc_info:
            compile_repl_command(full_command)
        assert str(exc_info.value) == expected
    else:
        assert compile_repl_command(full_command) == expected_result


def test_rehash_from_args():
    assert RehashCommand.from_args("", {}) == CompileCommandResult(
        command=RehashCommand()
    )


_SET_USAGE = (
    "Usage: `!set output_format=<format>` | `!set quiet=<true|false>` | "
    "`!set timing=<true|false>` | `!set timing_in_output_file=<true|false>` | "
    "`!set wrap=<true|false>` | `!set echo=<true|false>` | `!set output_file=<path>`"
)
_SET_SUPPORTED = (
    "Only output_format, quiet, timing, timing_in_output_file, wrap, echo "
    "and output_file are supported."
)
_OUTPUT_FILE_VALUE_REQUIRED = "You must specify a value for output_file. " + _SET_USAGE


def test_set_from_args():
    assert SetCommand.from_args([], {}) == CompileCommandResult(
        error_message=f"No arguments passed to 'set' command. {_SET_USAGE}"
    )
    assert SetCommand.from_args("", {}) == CompileCommandResult(
        error_message=f"No arguments passed to 'set' command. {_SET_USAGE}"
    )
    assert SetCommand.from_args(["output_format", "plain"], {}) == CompileCommandResult(
        error_message=f"Too many arguments passed to 'set' command. {_SET_USAGE}"
    )
    assert SetCommand.from_args([], {"header": "false"}) == CompileCommandResult(
        error_message=f"Unknown option passed to 'set' command: 'header'. {_SET_SUPPORTED}"
    )
    assert SetCommand.from_args(
        [], {"output_format": "plain", "header": "false"}
    ) == CompileCommandResult(
        error_message=f"Unknown option passed to 'set' command: 'header'. {_SET_SUPPORTED}"
    )
    assert SetCommand.from_args(
        [], {"header": "false", "timing": "on"}
    ) == CompileCommandResult(
        error_message=(
            f"Unknown option passed to 'set' command: 'header'. {_SET_SUPPORTED}"
        )
    )
    csi_key = "\x1b[31mred"
    result = SetCommand.from_args([], {csi_key: "1"})
    assert result == CompileCommandResult(
        error_message=(
            f"Unknown option passed to 'set' command: {csi_key!r}. {_SET_SUPPORTED}"
        )
    )
    assert "\x1b[31m" not in (result.error_message or "")
    assert SetCommand.from_args([], {"output_format": ""}) == CompileCommandResult(
        error_message="Invalid output format: ''. Must be one of: TABLE, JSON, JSON_EXT, CSV, PLAIN."
    )
    assert SetCommand.from_args([], {"output_format": "html"}) == CompileCommandResult(
        error_message="Invalid output format: 'html'. Must be one of: TABLE, JSON, JSON_EXT, CSV, PLAIN."
    )
    assert SetCommand.from_args([], {"output_format": "plain"}) == CompileCommandResult(
        command=SetCommand(option="output_format", value="plain")
    )
    assert SetCommand.from_args([], {"OUTPUT_FORMAT": "TABLE"}) == CompileCommandResult(
        command=SetCommand(option="output_format", value="TABLE")
    )
    assert SetCommand.from_args("output_format=json") == CompileCommandResult(
        command=SetCommand(option="output_format", value="json")
    )
    assert SetCommand.from_args("OUTPUT_FORMAT=plain") == CompileCommandResult(
        command=SetCommand(option="output_format", value="plain")
    )
    assert SetCommand.from_args(
        "output_format=plain OUTPUT_FORMAT=json"
    ) == CompileCommandResult(error_message="Duplicated argument 'output_format'")
    assert SetCommand.from_args(
        "output_format=plain output_format=json"
    ) == CompileCommandResult(error_message="Duplicated argument 'output_format'")
    assert SetCommand.from_args(
        [], {"output_format": "plain", "OUTPUT_FORMAT": "json"}
    ) == CompileCommandResult(
        error_message="Duplicated argument 'output_format', 'OUTPUT_FORMAT'"
    )


def test_set_echo_from_args():
    assert SetCommand.from_args("echo=true") == CompileCommandResult(
        command=SetCommand(option="echo", value="true")
    )
    assert SetCommand.from_args("ECHO=FALSE") == CompileCommandResult(
        command=SetCommand(option="echo", value="false")
    )
    assert SetCommand.from_args([], {"echo": "True"}) == CompileCommandResult(
        command=SetCommand(option="echo", value="true")
    )
    assert SetCommand.from_args("echo=") == CompileCommandResult(
        error_message="Invalid value for 'echo': ''. Must be true or false."
    )
    assert SetCommand.from_args("echo=yes") == CompileCommandResult(
        error_message="Invalid value for 'echo': 'yes'. Must be true or false."
    )
    assert SetCommand.from_args("echo=true ECHO=false") == CompileCommandResult(
        error_message="Duplicated argument 'echo'"
    )
    assert SetCommand.from_args(
        [], {"echo": "true", "ECHO": "false"}
    ) == CompileCommandResult(error_message="Duplicated argument 'echo', 'ECHO'")
    assert SetCommand.from_args(
        "echo=true output_format=plain"
    ) == CompileCommandResult(
        error_message=f"Too many arguments passed to 'set' command. {_SET_USAGE}"
    )


def test_set_execute_sets_echo():
    manager = get_cli_context_manager()
    previous = manager.echo
    try:
        SetCommand(option="echo", value="true").execute(mock.Mock())
        assert get_cli_context().echo_enabled is True
        SetCommand(option="echo", value="false").execute(mock.Mock())
        assert get_cli_context().echo_enabled is False
    finally:
        manager.echo = previous


def test_set_execute_sets_output_format():
    manager = get_cli_context_manager()
    previous = manager.output_format
    try:
        SetCommand(option="output_format", value="plain").execute(mock.Mock())
        assert get_cli_context().output_format is OutputFormat.PLAIN
        SetCommand(option="output_format", value="table").execute(mock.Mock())
        assert get_cli_context().output_format is OutputFormat.TABLE
    finally:
        manager.output_format = previous


def test_set_quiet_from_args():
    assert SetCommand.from_args("quiet=true") == CompileCommandResult(
        command=SetCommand(option="quiet", value="true")
    )
    assert SetCommand.from_args("QUIET=FALSE") == CompileCommandResult(
        command=SetCommand(option="quiet", value="FALSE")
    )
    assert SetCommand.from_args([], {"quiet": "on"}) == CompileCommandResult(
        command=SetCommand(option="quiet", value="on")
    )
    assert SetCommand.from_args("quiet=") == CompileCommandResult(
        error_message="Invalid value for quiet: ''. Use true or false."
    )
    assert SetCommand.from_args("quiet=maybe") == CompileCommandResult(
        error_message="Invalid value for quiet: 'maybe'. Use true or false."
    )
    assert SetCommand.from_args("quiet=true QUIET=false") == CompileCommandResult(
        error_message="Duplicated argument 'quiet'"
    )
    assert SetCommand.from_args(
        [], {"quiet": "true", "QUIET": "false"}
    ) == CompileCommandResult(error_message="Duplicated argument 'quiet', 'QUIET'")
    assert SetCommand.from_args(
        "output_format=json quiet=true"
    ) == CompileCommandResult(
        error_message=f"Too many arguments passed to 'set' command. {_SET_USAGE}"
    )


def test_set_quiet_empty_does_not_change_an_existing_value():
    """Empty is rejected. Unset stays the default, and a prior true stays true."""
    manager = get_cli_context_manager()
    assert manager.quiet is False
    rejected = SetCommand.from_args("quiet=")
    assert rejected.command is None
    assert manager.quiet is False

    SetCommand(option="quiet", value="true").execute(mock.Mock())
    assert manager.quiet is True
    rejected_again = SetCommand.from_args("quiet=")
    assert rejected_again.error_message is not None
    assert manager.quiet is True


def test_set_execute_sets_quiet():
    manager = get_cli_context_manager()
    assert manager.quiet is False
    SetCommand(option="quiet", value="true").execute(mock.Mock())
    assert get_cli_context().quiet is True
    SetCommand(option="quiet", value="false").execute(mock.Mock())
    assert get_cli_context().quiet is False
    SetCommand(option="quiet", value="yes").execute(mock.Mock())
    assert manager.quiet is True
    SetCommand(option="quiet", value="0").execute(mock.Mock())
    assert manager.quiet is False


@pytest.mark.parametrize("option", ["timing", "TIMING", "timing_in_output_file"])
@pytest.mark.parametrize("value", ["true", "Yes", "on", "1", "false", "NO", "off", "0"])
def test_set_timing_options_accept_snowsql_booleans(option, value):
    assert SetCommand.from_args(f"{option}={value}") == CompileCommandResult(
        command=SetCommand(option=option.lower(), value=value)
    )


@pytest.mark.parametrize(
    "raw_args, error_message",
    (
        ("timing=", "Invalid value for timing: ''. Use true or false."),
        (
            "timing_in_output_file=",
            "Invalid value for timing_in_output_file: ''. Use true or false.",
        ),
        ("timing=maybe", "Invalid value for timing: 'maybe'. Use true or false."),
        ("timing=true TIMING=false", "Duplicated argument 'timing'"),
        (
            "timing=on timing_in_output_file=true",
            f"Too many arguments passed to 'set' command. {_SET_USAGE}",
        ),
    ),
)
def test_set_timing_options_reject_invalid_input(raw_args, error_message):
    assert SetCommand.from_args(raw_args) == CompileCommandResult(
        error_message=error_message
    )


def test_set_execute_sets_timing_options():
    manager = get_cli_context_manager()
    assert manager.timing is True
    assert manager.timing_in_output_file is False

    SetCommand(option="timing", value="off").execute(mock.Mock())
    SetCommand(option="timing_in_output_file", value="on").execute(mock.Mock())

    assert get_cli_context().timing is False
    assert get_cli_context().timing_in_output_file is True


@pytest.mark.parametrize("option", ["wrap", "WRAP"])
@pytest.mark.parametrize("value", ["true", "Yes", "on", "1", "false", "NO", "off", "0"])
def test_set_wrap_accepts_snowsql_booleans(option, value):
    assert SetCommand.from_args(f"{option}={value}") == CompileCommandResult(
        command=SetCommand(option="wrap", value=value)
    )


@pytest.mark.parametrize(
    "raw_args, error_message",
    (
        ("wrap=", "Invalid value for wrap: ''. Use true or false."),
        ("wrap=maybe", "Invalid value for wrap: 'maybe'. Use true or false."),
        ("wrap=true WRAP=false", "Duplicated argument 'wrap'"),
        (
            "wrap=false quiet=true",
            f"Too many arguments passed to 'set' command. {_SET_USAGE}",
        ),
    ),
)
def test_set_wrap_rejects_invalid_input(raw_args, error_message):
    assert SetCommand.from_args(raw_args) == CompileCommandResult(
        error_message=error_message
    )


def test_set_wrap_empty_does_not_change_existing_value():
    manager = get_cli_context_manager()
    assert manager.wrap is True
    rejected = SetCommand.from_args("wrap=")
    assert rejected.command is None
    assert manager.wrap is True

    SetCommand(option="wrap", value="false").execute(mock.Mock())
    assert manager.wrap is False
    rejected_again = SetCommand.from_args("wrap=")
    assert rejected_again.error_message is not None
    assert manager.wrap is False


def test_set_execute_sets_wrap():
    manager = get_cli_context_manager()
    assert manager.wrap is True
    SetCommand(option="wrap", value="false").execute(mock.Mock())
    assert get_cli_context().wrap is False
    SetCommand(option="wrap", value="on").execute(mock.Mock())
    assert get_cli_context().wrap is True


def test_set_usage_and_supported_mention_wrap():
    assert "`!set wrap=<true|false>`" in _SET_USAGE
    assert "wrap" in _SET_SUPPORTED
    assert "wrap" in (SetCommand.__doc__ or "")


def test_set_usage_and_supported_mention_output_file():
    assert "`!set output_file=<path>`" in _SET_USAGE
    assert "output_file" in _SET_SUPPORTED
    assert "output_file" in (SetCommand.__doc__ or "")
    missing = SetCommand.from_args([])
    assert missing.error_message is not None
    assert "`!set output_file=<path>`" in missing.error_message
    unknown = SetCommand.from_args([], {"header": "false"})
    assert unknown.error_message is not None
    assert "output_file" in unknown.error_message


@pytest.mark.parametrize(
    "raw_args, option, value",
    (
        ("output_format=plain", "output_format", "plain"),
        ("quiet=true", "quiet", "true"),
        ("timing=on", "timing", "on"),
        ("timing_in_output_file=false", "timing_in_output_file", "false"),
        ("OUTPUT_FORMAT=json", "output_format", "json"),
    ),
)
def test_set_existing_options_still_parse(raw_args, option, value):
    assert SetCommand.from_args(raw_args) == CompileCommandResult(
        command=SetCommand(option=option, value=value)
    )


def test_set_output_file_from_args():
    assert SetCommand.from_args("output_file=out.txt") == CompileCommandResult(
        command=SetCommand(option="output_file", value="out.txt")
    )
    assert SetCommand.from_args('output_file="my out.txt"') == CompileCommandResult(
        command=SetCommand(option="output_file", value="my out.txt")
    )
    assert SetCommand.from_args("output_file='my out.txt'") == CompileCommandResult(
        command=SetCommand(option="output_file", value="my out.txt")
    )
    assert SetCommand.from_args("output_file=foo=bar.txt") == CompileCommandResult(
        command=SetCommand(option="output_file", value="foo=bar.txt")
    )
    assert SetCommand.from_args('output_file="a=b c.txt"') == CompileCommandResult(
        command=SetCommand(option="output_file", value="a=b c.txt")
    )
    assert SetCommand.from_args("OUTPUT_FILE=out.txt") == CompileCommandResult(
        command=SetCommand(option="output_file", value="out.txt")
    )
    assert SetCommand.from_args("output_file=a b") == CompileCommandResult(
        command=SetCommand(option="output_file", value="a b")
    )
    assert SetCommand.from_args("output_file=off") == CompileCommandResult(
        command=SetCommand(option="output_file", value="off")
    )
    assert SetCommand.from_args("output_file=false") == CompileCommandResult(
        command=SetCommand(option="output_file", value="false")
    )
    assert SetCommand.from_args("output_file=none") == CompileCommandResult(
        command=SetCommand(option="output_file", value="none")
    )
    assert SetCommand.from_args(
        [], {"output_file": "my out.txt"}
    ) == CompileCommandResult(
        command=SetCommand(option="output_file", value="my out.txt")
    )
    assert SetCommand.from_args(
        [], {"OUTPUT_FILE": "foo=bar.txt"}
    ) == CompileCommandResult(
        command=SetCommand(option="output_file", value="foo=bar.txt")
    )
    assert SetCommand.from_args(
        [], {"output_file": "a", "OUTPUT_FILE": "b"}
    ) == CompileCommandResult(
        error_message="Duplicated argument 'output_file', 'OUTPUT_FILE'"
    )
    assert SetCommand.from_args(
        "quiet=true output_file=out.txt"
    ) == CompileCommandResult(
        error_message=f"Too many arguments passed to 'set' command. {_SET_USAGE}"
    )
    assert compile_repl_command(
        '!set output_file="my out.txt"'
    ) == CompileCommandResult(
        command=SetCommand(option="output_file", value="my out.txt")
    )
    assert compile_repl_command("!set output_file=a=b.txt") == CompileCommandResult(
        command=SetCommand(option="output_file", value="a=b.txt")
    )
    assert compile_repl_command("!set output_file=a b") == CompileCommandResult(
        command=SetCommand(option="output_file", value="a b")
    )
    assert compile_repl_command("!set OUTPUT_FILE=out.txt") == CompileCommandResult(
        command=SetCommand(option="output_file", value="out.txt")
    )


def _patch_spool(monkeypatch):
    manager = get_cli_context_manager()
    open_spool = mock.Mock()
    close_spool = mock.Mock()
    monkeypatch.setattr(manager, "open_spool", open_spool)
    monkeypatch.setattr(manager, "close_spool", close_spool)
    return open_spool, close_spool


@pytest.mark.parametrize(
    "raw_args",
    (
        "output_file=",
        "output_file=   ",
        'output_file=""',
        "output_file=''",
        'output_file="   "',
        "OUTPUT_FILE=",
        "OUTPUT_FILE=   ",
        'OUTPUT_FILE=""',
    ),
)
def test_set_output_file_rejects_empty_without_touching_spool(raw_args, monkeypatch):
    open_spool, close_spool = _patch_spool(monkeypatch)

    result = SetCommand.from_args(raw_args)
    assert result == CompileCommandResult(error_message=_OUTPUT_FILE_VALUE_REQUIRED)
    assert result.command is None
    open_spool.assert_not_called()
    close_spool.assert_not_called()

    compiled = compile_repl_command(f"!set {raw_args}")
    assert compiled == CompileCommandResult(error_message=_OUTPUT_FILE_VALUE_REQUIRED)
    open_spool.assert_not_called()
    close_spool.assert_not_called()


@pytest.mark.parametrize("value", ("", "   ", '""', "''"))
def test_set_output_file_kwargs_empty_does_not_touch_spool(value, monkeypatch):
    open_spool, close_spool = _patch_spool(monkeypatch)

    result = SetCommand.from_args([], {"output_file": value})
    assert result == CompileCommandResult(error_message=_OUTPUT_FILE_VALUE_REQUIRED)
    assert result.command is None
    open_spool.assert_not_called()
    close_spool.assert_not_called()


@pytest.mark.parametrize("raw_args", ("output_file", "OUTPUT_FILE"))
def test_set_output_file_without_equals_is_usage_error(raw_args, monkeypatch):
    open_spool, close_spool = _patch_spool(monkeypatch)
    expected = CompileCommandResult(
        error_message=f"Too many arguments passed to 'set' command. {_SET_USAGE}"
    )

    assert SetCommand.from_args(raw_args) == expected
    assert compile_repl_command(f"!set {raw_args}") == expected
    open_spool.assert_not_called()
    close_spool.assert_not_called()


@pytest.mark.parametrize("value", ("off", "false", "none", "out.txt", "a b", "a=b"))
def test_set_output_file_execute_opens_literal_filename(value, monkeypatch):
    open_spool, close_spool = _patch_spool(monkeypatch)

    compiled = SetCommand.from_args(f"output_file={value}")
    assert compiled.command == SetCommand(option="output_file", value=value)
    open_spool.assert_not_called()
    close_spool.assert_not_called()

    assert compiled.command is not None
    compiled.command.execute(mock.Mock())
    open_spool.assert_called_once_with(value)
    close_spool.assert_not_called()


def test_set_output_file_execute_opens_real_spool(tmp_path):
    dest = tmp_path / "my out.txt"
    manager = get_cli_context_manager()
    manager.close_spool()
    try:
        result = SetCommand.from_args(f'output_file="{dest}"')
        assert result.command == SetCommand(option="output_file", value=str(dest))
        assert get_cli_context().spool_stream is None
        assert result.command is not None
        result.command.execute(mock.Mock())
        assert get_cli_context().spool_path == dest
        assert dest.exists()
    finally:
        manager.close_spool()


def test_spool_from_args():
    usage = (
        "No arguments passed to 'spool' command. Usage: `!spool <file>` | `!spool off`"
    )
    assert SpoolCommand.from_args([], {}) == CompileCommandResult(error_message=usage)
    assert SpoolCommand.from_args("", {}) == CompileCommandResult(error_message=usage)
    assert SpoolCommand.from_args('""') == CompileCommandResult(error_message=usage)
    assert SpoolCommand.from_args("off") == CompileCommandResult(
        command=SpoolCommand(path=None)
    )
    assert SpoolCommand.from_args("OFF") == CompileCommandResult(
        command=SpoolCommand(path=None)
    )
    assert SpoolCommand.from_args("out.txt") == CompileCommandResult(
        command=SpoolCommand(path="out.txt")
    )
    assert SpoolCommand.from_args('"my file.txt"') == CompileCommandResult(
        command=SpoolCommand(path="my file.txt")
    )
    assert SpoolCommand.from_args("'my file.txt'") == CompileCommandResult(
        command=SpoolCommand(path="my file.txt")
    )
    assert SpoolCommand.from_args("dir/with spaces/out.txt") == CompileCommandResult(
        command=SpoolCommand(path="dir/with spaces/out.txt")
    )
    assert SpoolCommand.from_args("off.txt") == CompileCommandResult(
        command=SpoolCommand(path="off.txt")
    )
    assert SpoolCommand.from_args("foo=bar.txt") == CompileCommandResult(
        command=SpoolCommand(path="foo=bar.txt")
    )


def test_spool_execute_appends_and_switches(tmp_path):
    first = tmp_path / "first.txt"
    second = tmp_path / "second.txt"
    first.write_text("existing\n", encoding="utf-8")
    manager = get_cli_context_manager()
    try:
        SpoolCommand(path=str(first)).execute(mock.Mock())
        assert get_cli_context().spool_path == first
        assert get_cli_context().spool_stream is not None
        get_cli_context().spool_stream.write("one\n")
        get_cli_context().spool_stream.flush()

        SpoolCommand(path=str(second)).execute(mock.Mock())
        assert get_cli_context().spool_path == second
        get_cli_context().spool_stream.write("two\n")
        get_cli_context().spool_stream.flush()

        SpoolCommand(path=None).execute(mock.Mock())
        assert get_cli_context().spool_stream is None
        SpoolCommand(path=None).execute(mock.Mock())
        assert get_cli_context().spool_stream is None
    finally:
        manager.close_spool()

    assert first.read_text(encoding="utf-8") == "existing\none\n"
    assert second.read_text(encoding="utf-8") == "two\n"


def test_spool_execute_expands_user_home(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    manager = get_cli_context_manager()
    try:
        SpoolCommand(path="~/spool.txt").execute(mock.Mock())
        expected = tmp_path / "spool.txt"
        assert get_cli_context().spool_path == expected
        assert expected.exists()
    finally:
        manager.close_spool()


@pytest.mark.skipif(IS_WINDOWS, reason="POSIX mode bits")
def test_spool_execute_creates_file_with_owner_only_permissions(tmp_path):
    dest = tmp_path / "spool.txt"
    manager = get_cli_context_manager()
    try:
        with mock.patch("snowflake.cli.api.console.cli_console.warning") as warn:
            SpoolCommand(path=str(dest)).execute(mock.Mock())
        warn.assert_not_called()
        assert dest.exists()
        assert dest.stat().st_mode & 0o777 == 0o600
    finally:
        manager.close_spool()


@pytest.mark.skipif(IS_WINDOWS, reason="POSIX mode bits")
@pytest.mark.parametrize(
    "mode,detail",
    [
        (0o644, "can read query results written to this file."),
        (0o640, "can read query results written to this file."),
        (
            0o666,
            "can read query results written to this file, and can write to it.",
        ),
        (0o622, "can write to this file."),
    ],
)
def test_spool_execute_warns_when_existing_file_is_broader_than_owner_only(
    tmp_path, mode, detail
):
    dest = tmp_path / "spool.txt"
    dest.write_text("existing\n", encoding="utf-8")
    dest.chmod(mode)
    manager = get_cli_context_manager()
    try:
        with mock.patch("snowflake.cli.api.console.cli_console.warning") as warn:
            SpoolCommand(path=str(dest)).execute(mock.Mock())
        warn.assert_called_once()
        message = warn.call_args.args[0]
        assert str(dest) in message
        assert "broader than owner-only" in message
        assert detail in message
        assert dest.stat().st_mode & 0o777 == mode
        get_cli_context().spool_stream.write("appended\n")
        get_cli_context().spool_stream.flush()
    finally:
        manager.close_spool()
    assert dest.read_text(encoding="utf-8") == "existing\nappended\n"


@pytest.mark.skipif(IS_WINDOWS, reason="POSIX mode bits")
def test_spool_execute_does_not_warn_when_existing_file_is_owner_only(tmp_path):
    dest = tmp_path / "spool.txt"
    dest.write_text("existing\n", encoding="utf-8")
    dest.chmod(0o600)
    manager = get_cli_context_manager()
    try:
        with mock.patch("snowflake.cli.api.console.cli_console.warning") as warn:
            SpoolCommand(path=str(dest)).execute(mock.Mock())
        warn.assert_not_called()
        assert dest.stat().st_mode & 0o777 == 0o600
    finally:
        manager.close_spool()


@pytest.mark.skipif(IS_WINDOWS, reason="POSIX mode bits")
def test_spool_execute_warns_when_existing_empty_file_is_broader_than_owner_only(
    tmp_path,
):
    dest = tmp_path / "spool.txt"
    dest.write_text("", encoding="utf-8")
    dest.chmod(0o644)
    manager = get_cli_context_manager()
    try:
        with mock.patch("snowflake.cli.api.console.cli_console.warning") as warn:
            SpoolCommand(path=str(dest)).execute(mock.Mock())
        warn.assert_called_once()
        assert dest.stat().st_mode & 0o777 == 0o644
    finally:
        manager.close_spool()


@pytest.mark.parametrize("strict", [False, True])
def test_spool_execute_windows_owner_only_warning(tmp_path, monkeypatch, strict):
    dest = tmp_path / "spool.txt"
    dest.write_text("existing\n", encoding="utf-8")
    monkeypatch.setattr("snowflake.cli.api.cli_global_context.IS_WINDOWS", True)
    monkeypatch.setattr(
        "snowflake.cli.api.secure_utils.file_permissions_are_strict",
        lambda _: strict,
    )
    manager = get_cli_context_manager()
    try:
        with mock.patch("snowflake.cli.api.console.cli_console.warning") as warn:
            SpoolCommand(path=str(dest)).execute(mock.Mock())
        if strict:
            warn.assert_not_called()
        else:
            warn.assert_called_once()
            message = warn.call_args.args[0]
            assert str(dest) in message
            assert "broader than owner-only" in message
            assert "can potentially" in message
            assert "or can write to it" in message
            assert "configuration file" not in message
        get_cli_context().spool_stream.write("appended\n")
        get_cli_context().spool_stream.flush()
    finally:
        manager.close_spool()
    assert dest.read_text(encoding="utf-8") == "existing\nappended\n"


def test_spool_execute_does_not_abort_when_windows_permission_check_raises(
    tmp_path, monkeypatch, caplog
):
    dest = tmp_path / "spool.txt"
    dest.write_text("existing\n", encoding="utf-8")
    monkeypatch.setattr("snowflake.cli.api.cli_global_context.IS_WINDOWS", True)

    def _raise(_path):
        raise CliError(
            "whoami.exe not found. "
            "Config file permission checks require whoami.exe to be available."
        )

    monkeypatch.setattr(
        "snowflake.cli.api.secure_utils.file_permissions_are_strict",
        _raise,
    )
    caplog.set_level(logging.DEBUG, logger="snowflake.cli.api.cli_global_context")
    manager = get_cli_context_manager()
    try:
        with mock.patch("snowflake.cli.api.console.cli_console.warning") as warn:
            SpoolCommand(path=str(dest)).execute(mock.Mock())
        warn.assert_not_called()
        assert get_cli_context().spool_stream is not None
        get_cli_context().spool_stream.write("appended\n")
        get_cli_context().spool_stream.flush()
    finally:
        manager.close_spool()
    assert dest.read_text(encoding="utf-8") == "existing\nappended\n"
    assert "Windows ACL lookup failed for spool file" in caplog.text
    assert str(dest) in caplog.text
    assert "whoami.exe not found" in caplog.text


def test_spool_execute_unwritable_path(tmp_path):
    missing = tmp_path / "no-such-dir" / "out.txt"
    with pytest.raises(CliError, match="Cannot write spool file") as exc_info:
        SpoolCommand(path=str(missing)).execute(mock.Mock())
    assert str(missing) in str(exc_info.value)
    assert get_cli_context().spool_stream is None


def test_spool_execute_unwritable_path_strips_ansi(tmp_path):
    ansi = "\033[31m"
    missing = tmp_path / "no-such-dir" / f"{ansi}out.txt"
    with pytest.raises(CliError, match="Cannot write spool file") as exc_info:
        SpoolCommand(path=str(missing)).execute(mock.Mock())
    message = str(exc_info.value)
    assert ansi not in message
    assert "out.txt" in message
    assert get_cli_context().spool_stream is None


@pytest.mark.skipif(IS_WINDOWS, reason="POSIX mode bits")
def test_spool_execute_warning_strips_ansi_from_path(tmp_path):
    ansi = "\033[31m"
    dest = tmp_path / f"{ansi}spool.txt"
    dest.write_text("existing\n", encoding="utf-8")
    dest.chmod(0o644)
    manager = get_cli_context_manager()
    try:
        with mock.patch("snowflake.cli.api.console.cli_console.warning") as warn:
            SpoolCommand(path=str(dest)).execute(mock.Mock())
        warn.assert_called_once()
        message = warn.call_args.args[0]
        assert ansi not in message
        assert "spool.txt" in message
        assert "broader than owner-only" in message
    finally:
        manager.close_spool()


def test_rehash_execute_calls_refresh():
    repl = mock.Mock()
    ctx = mock.Mock()
    ctx.repl = repl
    with mock.patch(
        "snowflake.cli._plugins.sql.repl_commands.get_cli_context",
        return_value=ctx,
    ):
        RehashCommand().execute(mock.Mock())
    repl.refresh_completion_catalog.assert_called_once()
