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

import os
import sys
from dataclasses import dataclass
from enum import Enum
from logging import getLogger
from pathlib import Path
from typing import List, Optional

import typer
from click import UsageError, get_current_context
from click.core import ParameterSource  # type: ignore
from snowflake.cli._app.loggers import create_loggers
from snowflake.cli._app.printing import print_result
from snowflake.cli._plugins.sql.client_query_span import sql_client_query_span
from snowflake.cli._plugins.sql.manager import SqlManager
from snowflake.cli._plugins.sql.prompt_format import (
    require_string_prompt_format,
    unknown_token_warning,
    unknown_tokens_in_prompt_format,
)
from snowflake.cli._plugins.sql.repl_commands import parse_bool_value
from snowflake.cli.api.cli_global_context import get_cli_context_manager
from snowflake.cli.api.commands.command_docs import (
    CommandDocs,
    Example,
    code,
    link,
    note,
    plain_text,
)
from snowflake.cli.api.commands.decorators import with_project_definition
from snowflake.cli.api.commands.flags import (
    variables_option,
)
from snowflake.cli.api.commands.overrideable_parameter import OverrideableOption
from snowflake.cli.api.commands.snow_typer import SnowTyperFactory
from snowflake.cli.api.config import (
    get_config_bool_value,
    get_config_value_without_env,
)
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.exceptions import CliArgumentError
from snowflake.cli.api.output.formats import OutputFormat
from snowflake.cli.api.output.types import (
    CollectionResult,
    CommandResult,
    EmptyResult,
    MultipleResults,
    QueryResult,
)
from snowflake.cli.api.rendering.sql_templates import SQLTemplateSyntaxConfig

logger = getLogger(__name__)
# simple Typer with defaults because it won't become a command group as it contains only one command
app = SnowTyperFactory()

SOURCE_EXCLUSIVE_OPTIONS_NAMES = ["query", "files", "std_in"]

SourceOption = OverrideableOption(
    mutually_exclusive=SOURCE_EXCLUSIVE_OPTIONS_NAMES, show_default=False
)


class _EnabledTemplating(str, Enum):
    LEGACY = "LEGACY"
    STANDARD = "STANDARD"
    JINJA = "JINJA"
    ALL = "ALL"
    NONE = "NONE"


def _local_only_callback(value: Optional[bool]) -> bool:
    if value is None:
        return get_config_bool_value("cli", key="sql_local_only", default=False)
    return value


def _parse_template_syntax_config(
    enabled_syntaxes: List[_EnabledTemplating],
) -> SQLTemplateSyntaxConfig:
    if (
        _EnabledTemplating.ALL in enabled_syntaxes
        or _EnabledTemplating.NONE in enabled_syntaxes
    ) and len(enabled_syntaxes) > 1:
        raise UsageError(
            "ALL and NONE template syntax options should not be used with other options."
        )

    if _EnabledTemplating.ALL in enabled_syntaxes:
        return SQLTemplateSyntaxConfig(True, True, True)
    if _EnabledTemplating.NONE in enabled_syntaxes:
        return SQLTemplateSyntaxConfig(False, False, False)

    result = SQLTemplateSyntaxConfig()
    result.enable_legacy_syntax = _EnabledTemplating.LEGACY in enabled_syntaxes
    result.enable_standard_syntax = _EnabledTemplating.STANDARD in enabled_syntaxes
    result.enable_jinja_syntax = _EnabledTemplating.JINJA in enabled_syntaxes
    return result


def _warn_unknown_prompt_tokens(template: str | None) -> None:
    if not template:
        return
    unknown_tokens = unknown_tokens_in_prompt_format(template)
    if unknown_tokens:
        # stderr so the warning stays out of query results / REPL transcript.
        cli_console.stderr_warning(unknown_token_warning(unknown_tokens))


_OUTPUT_FILE_OPTION = "output_file"
_LOG_FILE_OPTION = "log_file"
_QUIET_OPTION = "quiet"
_OUTPUT_FORMAT_OPTION = "output_format"
_TIMING_OPTION = "timing"
_TIMING_IN_OUTPUT_FILE_OPTION = "timing_in_output_file"
_WRAP_OPTION = "wrap"
_WRAP_ENV_VAR = "SNOWFLAKE_CLI_WRAP"
_STARTUP_BOOL_OPTIONS = (
    _QUIET_OPTION,
    _TIMING_OPTION,
    _TIMING_IN_OUTPUT_FILE_OPTION,
    _WRAP_OPTION,
)
_SUPPORTED_OPTIONS = (
    "Only output_file, log_file, quiet, output_format, timing, "
    "timing_in_output_file and wrap are supported."
)


def _strip_matching_quotes(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
        return value[1:-1]
    return value


def _normalize_path_option_value(value: str) -> str:
    """Strip whitespace and one pair of matching quotes.

    ``off`` is a literal filename. A blank result leaves the option unset.
    """
    return _strip_matching_quotes(value.strip())


def _parse_snowsql_option(raw: str) -> tuple[str, str]:
    text = raw.strip()
    if "=" not in text:
        raise CliArgumentError(f"Invalid option '{text}'. Use -o <option>=<value>.")
    key, value = text.split("=", 1)
    return key.strip(), value


def _resolve_wrap_default() -> bool:
    """Read default table wrapping from SNOWFLAKE_CLI_WRAP or [cli].wrap."""
    env_value = os.environ.get(_WRAP_ENV_VAR)
    if env_value is not None:
        try:
            return parse_bool_value(_WRAP_ENV_VAR, env_value)
        except ValueError as e:
            raise CliArgumentError(str(e)) from e

    config_value = get_config_value_without_env("cli", key=_WRAP_OPTION, default=None)
    if config_value is None:
        return True
    if isinstance(config_value, bool):
        return config_value
    if isinstance(config_value, str):
        try:
            return parse_bool_value("cli.wrap in config.toml", config_value)
        except ValueError as e:
            raise CliArgumentError(str(e)) from e
    raise CliArgumentError(
        f"Invalid value for cli.wrap in config.toml: {config_value!r}. Use true or false."
    )


@dataclass(frozen=True)
class _StartupOptions:
    output_file: str | None = None
    log_file: str | None = None
    quiet: bool | None = None
    output_format: OutputFormat | None = None
    timing: bool | None = None
    timing_in_output_file: bool | None = None
    wrap: bool | None = None


def _resolve_startup_options(raw_options: List[str] | None) -> _StartupOptions:
    """Validate every ``-o`` entry before any of them is applied.

    The last value of each option wins. An empty ``output_file`` does not open
    a spool, and an empty ``log_file`` keeps the configured ``[cli.logs]`` path.
    There is no config key or environment variable for output_file or log_file.
    """
    output_file: str | None = None
    log_file: str | None = None
    output_format: OutputFormat | None = None
    bools: dict[str, bool] = {}
    for raw in raw_options or []:
        key, value = _parse_snowsql_option(raw)
        option = key.lower()
        if option == _OUTPUT_FILE_OPTION:
            normalized = _normalize_path_option_value(value)
            output_file = normalized if normalized.strip() else None
        elif option == _LOG_FILE_OPTION:
            normalized = _normalize_path_option_value(value)
            log_file = normalized if normalized.strip() else None
        elif option in _STARTUP_BOOL_OPTIONS:
            try:
                bools[option] = parse_bool_value(option, value)
            except ValueError as e:
                raise CliArgumentError(str(e)) from e
        elif option == _OUTPUT_FORMAT_OPTION:
            try:
                output_format = OutputFormat.from_string(value)
            except ValueError as e:
                raise CliArgumentError(str(e)) from e
        else:
            raise CliArgumentError(f"Unknown option '{key}'. {_SUPPORTED_OPTIONS}")
    return _StartupOptions(
        output_file=output_file,
        log_file=log_file,
        quiet=bools.get(_QUIET_OPTION),
        output_format=output_format,
        timing=bools.get(_TIMING_OPTION),
        timing_in_output_file=bools.get(_TIMING_IN_OUTPUT_FILE_OPTION),
        wrap=bools.get(_WRAP_OPTION),
    )


def _reject_format_flag_conflict(resolved: _StartupOptions) -> None:
    """``--format`` and ``-o output_format`` set the same thing: use only one.

    Only an explicit ``--format`` conflicts. The config key and the environment
    variable are defaults, so ``-o output_format`` overrides them.
    """
    if resolved.output_format is None:
        return
    format_source = get_current_context().get_parameter_source("format")  # type: ignore[attr-defined]
    if format_source == ParameterSource.COMMANDLINE:
        raise CliArgumentError(
            "--format cannot be combined with -o output_format. Use only one of them."
        )


def _warn_timing_outside_repl(resolved: _StartupOptions) -> None:
    """The Time Elapsed line is printed only by the REPL loop.

    False values already match -q, -f and -i output, so SnowSQL scripts that
    pass them keep working silently. A true value cannot take effect there.
    """
    enabled = [
        name
        for name, value in (
            (_TIMING_OPTION, resolved.timing),
            (_TIMING_IN_OUTPUT_FILE_OPTION, resolved.timing_in_output_file),
        )
        if value
    ]
    if enabled:
        options = " and ".join(f"-o {name}=true" for name in enabled)
        verb = "has" if len(enabled) == 1 else "have"
        cli_console.stderr_warning(
            f"{options} {verb} no effect with -q, -f or -i. The Time Elapsed line "
            "is printed only in the interactive REPL."
        )


def _apply_startup_options(raw_options: List[str] | None, is_repl: bool) -> None:
    resolved = _resolve_startup_options(raw_options)
    _reject_format_flag_conflict(resolved)
    wrap = resolved.wrap if resolved.wrap is not None else _resolve_wrap_default()
    if not is_repl:
        _warn_timing_outside_repl(resolved)
    manager = get_cli_context_manager()
    if resolved.output_format is not None:
        manager.output_format = resolved.output_format
    if resolved.log_file is not None:
        create_loggers(
            manager.verbose,
            manager.enable_tracebacks,
            log_file=resolved.log_file,
        )
    if resolved.output_file:
        manager.open_spool(resolved.output_file)
    if resolved.quiet is not None:
        manager.quiet = resolved.quiet
    if resolved.timing is not None:
        manager.timing = resolved.timing
    if resolved.timing_in_output_file is not None:
        manager.timing_in_output_file = resolved.timing_in_output_file
    manager.wrap = wrap


@app.command(
    name="sql",
    requires_connection=True,
    no_args_is_help=False,
    docs=CommandDocs(
        related=(
            link("/developer-guide/snowflake-cli/index"),
            link(
                "/developer-guide/snowflake-cli/sql/execute-sql",
                "Execute SQL statements",
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/overview",
                "Snowflake CLI command reference",
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/sql-commands/overview",
            ),
        ),
        usage_notes=(
            plain_text(
                "Provide the SQL using exactly one source: ",
                code("--query"),
                " / ",
                code("-q"),
                ", ",
                code("--filename"),
                " / ",
                code("-f"),
                " (repeatable; files run sequentially on one connection), or ",
                code("--stdin"),
                " / ",
                code("-i"),
                " when piping input (for example ",
                code("cat my.sql | snow sql -i"),
                ").",
            ),
            plain_text(
                "With no query source, the command opens an interactive REPL. The prompt "
                "stays ",
                code('" > "'),
                " unless you set ",
                code("--prompt-format"),
                ", for example ",
                code('--prompt-format "[user]#[warehouse]@[database].[schema]> "'),
                ". Placeholders: ",
                code("[user]"),
                ", ",
                code("[host]"),
                ", ",
                code("[account]"),
                ", ",
                code("[role]"),
                ", ",
                code("[warehouse]"),
                ", ",
                code("[database]"),
                ", ",
                code("[schema]"),
                ", and ",
                code("[connection]"),
                " (the ",
                code("-c"),
                " connection name). They update after USE. Use ",
                code("[#rrggbb]"),
                " for foreground colour and ",
                code("[bg:#rrggbb]"),
                " for background colour; each applies to the prompt text that follows. "
                "Set a quoted ",
                code("prompt_format"),
                " in the ",
                code("[cli]"),
                " section of ",
                code("config.toml"),
                " to make a format the default.",
            ),
            plain_text(
                "The command supports client-side variable substitution. Use ",
                code("<% name %>"),
                " placeholders in the SQL and pass values with ",
                code('-D "name=value"'),
                ". For SnowSQL-style ",
                code("&name"),
                " syntax, project ",
                code("env.yml"),
                " overrides, and templating flags, see ",
                link(
                    "/developer-guide/snowflake-cli/sql/execute-sql",
                    "Execute SQL statements",
                ),
                ".",
            ),
            plain_text(
                "Append query results to a file with ",
                code("-o output_file=<path>"),
                " (results are still printed). ",
                code("!spool off"),
                " stops writing. ",
                code("-o log_file=<path>"),
                " appends CLI logs for this run to the file ",
                code("<path>"),
                " without log rotation, overriding ",
                code("[cli.logs]"),
                " in ",
                code("config.toml"),
                " without modifying it (enabling file logging even when ",
                code("save_logs = false"),
                "; passing a directory fails with an error). ",
                code("-o quiet=true"),
                " hides query results on the terminal from the start of a run. ",
                code("-o output_format=<format>"),
                " sets the starting output format. It cannot be combined with ",
                code("--format"),
                ". ",
                code("-o timing=false"),
                " and ",
                code("-o timing_in_output_file=true"),
                " control the Time Elapsed line, which only the interactive REPL prints. ",
                code("-o wrap=false"),
                " disables line wrapping in ",
                code("TABLE"),
                " output so each row stays on one line while keeping the ASCII table grid "
                "(default is ",
                code("true"),
                "; override the default with ",
                code("wrap = false"),
                " in the ",
                code("[cli]"),
                " section of ",
                code("config.toml"),
                " or ",
                code("SNOWFLAKE_CLI_WRAP"),
                ").",
            ),
            note(
                "When the query contains characters the shell interprets (for example ",
                code("$"),
                " in ",
                code("SYSTEM$CLIENT_VERSION_INFO()"),
                " functions), wrap the query in single quotes: ",
                code("snow sql -q 'SELECT SYSTEM$CLIENT_VERSION_INFO()'"),
                ".",
            ),
        ),
        examples=(
            Example(
                description=plain_text("Run a single query."),
                command="snow sql -q 'SELECT CURRENT_VERSION();'",
                output=(
                    "+-------------------+\n"
                    "| CURRENT_VERSION() |\n"
                    "|-------------------|\n"
                    "| 8.25.1            |\n"
                    "+-------------------+"
                ),
            ),
            Example(
                description=plain_text("Run a SQL file."),
                command="snow sql -f setup.sql",
            ),
            Example(
                description=plain_text("Substitute a client-side template variable."),
                command=(
                    'snow sql -q "select * from <% database %>.logs" -D "database=dev"'
                ),
            ),
            Example(
                description=plain_text("Pipe SQL from another command."),
                command="cat my.sql | snow sql -i",
            ),
        ),
    ),
)
@with_project_definition(is_optional=True)
def execute_sql(
    query: Optional[str] = SourceOption(
        default=None,
        param_decls=["--query", "-q"],
        help="Query to execute.",
    ),
    files: Optional[List[Path]] = SourceOption(
        default=[],
        param_decls=["--filename", "-f"],
        exists=True,
        file_okay=True,
        dir_okay=False,
        readable=True,
        help="File to execute.",
    ),
    std_in: Optional[bool] = SourceOption(
        default=False,
        param_decls=["--stdin", "-i"],
        help="Read the query from standard input. Use it when piping input to this command.",
    ),
    data_override: List[str] = variables_option(
        "String in format of key=value. If provided the SQL content will "
        "be treated as template and rendered using provided data.",
    ),
    retain_comments: Optional[bool] = typer.Option(
        False,
        "--retain-comments",
        help="Retains comments in queries passed to Snowflake",
    ),
    single_transaction: Optional[bool] = typer.Option(
        False,
        help="Connects with autocommit disabled. Wraps BEGIN/COMMIT around statements to execute them as a single transaction, ensuring all commands complete successfully or no change is applied.",
    ),
    enabled_templating: List[_EnabledTemplating] = typer.Option(
        [_EnabledTemplating.LEGACY, _EnabledTemplating.STANDARD],
        "--enable-templating",
        help="Syntax used to resolve variables before passing queries to Snowflake.",
        case_sensitive=False,
    ),
    local_only: bool = typer.Option(
        None,
        "--local-only",
        callback=_local_only_callback,
        help=(
            "Restrict !source and !load to local files. When set, "
            "!source/!load directives that reference https:// URLs "
            "are rejected instead of being fetched. Use this flag in "
            "environments where SQL inputs should not trigger outbound "
            "network requests, or when running SQL files whose content "
            "should be reviewed locally before execution. "
            "[env var: SNOWFLAKE_CLI_SQL_LOCAL_ONLY | config: cli.sql_local_only]"
        ),
    ),
    dry_run: Optional[bool] = typer.Option(
        False,
        "--dry-run",
        help="Render the SQL queries without executing them.",
    ),
    no_prompt_exit_repl: Optional[bool] = typer.Option(
        None,
        "--no-prompt-exit-repl",
        help="Do not prompt before exiting the REPL.",
        show_default=False,
    ),
    prompt_format: Optional[str] = typer.Option(
        None,
        "--prompt-format",
        help=(
            "Format string for the interactive SQL REPL prompt. Ignored with "
            "-q, -f, or -i. Unset keeps the default prompt. "
            r"Placeholders: \[user\], \[host\], \[account\], "
            r"\[role\], \[warehouse\], \[database\], \[schema\], and "
            r"\[connection\] (the -c connection name). They update after USE. "
            "Missing values render as (no user), (no database), and so on. "
            "A backslash followed by n is a newline; prefix a bracket or "
            "backslash with a backslash to make it literal. "
            r"Use \[#rrggbb\] for foreground colour and \[bg:#rrggbb\] "
            "for background colour; each applies to following prompt text only. "
            r"Unknown tokens are dropped with a warning. Quoted prompt_format in the \[cli\] "
            "section of config.toml sets the default."
        ),
        show_default=False,
    ),
    option: List[str] = typer.Option(
        None,
        "--option",
        "-o",
        metavar="KEY=VALUE",
        help=(
            "Sets a SnowSQL-style option for this run. Supported options are "
            "output_file, log_file, quiet, output_format, timing, timing_in_output_file "
            "and wrap. "
            "-o output_file=\\<path\\> appends query "
            "results to the file and still prints them, like !spool \\<path\\>. "
            "An empty output_file turns spooling off, and output_file=off "
            "writes to a file named off. "
            "-o log_file=\\<path\\> appends CLI logs for this run to \\<path\\> "
            "without log rotation, overriding cli.logs in config.toml without "
            "modifying it and enabling file logging even if save_logs is false. "
            "\\<path\\> must be a file path (passing a directory fails with an "
            "error). An empty log_file keeps the configured log location. "
            "-o quiet=true hides query results on the terminal, like "
            "!set quiet=true; an open spool file still receives them. "
            "-o output_format=\\<format\\> sets the starting output format, like "
            "!set output_format, and overrides the config key and environment "
            "variable. It cannot be combined with --format, and !set output_format "
            "can still change it later. "
            "-o timing=false hides the Time Elapsed line, and "
            "-o timing_in_output_file=true also writes it to the output file, "
            "like the matching !set options. That line is printed only in the "
            "interactive REPL, so a true value with -q, -f or -i prints a warning. "
            "-o wrap=false disables line wrapping in TABLE output cells so each "
            "row stays on one line while keeping the ASCII table grid, like "
            "!set wrap=false, and overrides cli.wrap in config.toml and "
            "SNOWFLAKE_CLI_WRAP. "
            "Repeat -o to set several options. The last value of an option wins."
        ),
        show_default=False,
    ),
    **options,
) -> CommandResult:
    """Executes SQL statements against Snowflake interactively or from a query, file, or standard input."""

    from snowflake.cli.api.config_ng import get_merged_variables

    data = get_merged_variables(data_override)

    template_syntax_config = _parse_template_syntax_config(enabled_templating)

    retain_comments = bool(retain_comments)
    single_transaction = bool(single_transaction)
    std_in = bool(std_in)
    local_only = bool(local_only)
    dry_run = bool(dry_run)

    if no_prompt_exit_repl is None:
        no_prompt_exit_repl = get_config_bool_value(
            "cli", key="no_prompt_exit_repl", default=False
        )

    no_source_provided = not any([query, files, std_in])
    if no_source_provided and not sys.stdin.isatty():
        maybe_pipe = sys.stdin.read().strip()
        if maybe_pipe:
            query = maybe_pipe
            std_in = True

    if no_source_provided:
        if prompt_format is None:
            # Deliberately env-free: a prompt template with brackets and
            # newlines does not belong in an environment variable.
            prompt_format = get_config_value_without_env(
                "cli", key="prompt_format", default=None
            )
        prompt_format = require_string_prompt_format(prompt_format)
        _warn_unknown_prompt_tokens(prompt_format)
        if single_transaction:
            raise CliArgumentError("single transaction cannot be used with REPL")
        if dry_run:
            raise CliArgumentError("dry run cannot be used with REPL")

    # Leave the spool open. In -q mode MultipleResults is printed after this
    # function returns, and a later !spool / !set output_file replaces it.
    _apply_startup_options(option, is_repl=no_source_provided)

    if no_source_provided:
        from snowflake.cli._plugins.sql.repl import Repl

        auto_completion = get_config_bool_value(
            "cli", key="auto_completion", default=True
        )
        Repl(
            SqlManager(),
            data=data,
            retain_comments=retain_comments,
            template_syntax_config=template_syntax_config,
            local_only=local_only,
            no_prompt_exit_repl=no_prompt_exit_repl,
            prompt_format=prompt_format,
            auto_completion=auto_completion,
        ).run()
        return EmptyResult()

    manager = SqlManager()

    if dry_run:
        _, compiled_statements = manager.compile(
            query,
            files,
            std_in,
            data=data,
            retain_comments=retain_comments,
            single_transaction=single_transaction,
            template_syntax_config=template_syntax_config,
            local_only=local_only,
            dry_run=True,
        )
        return CollectionResult(
            [
                {"query": stmt.statement}
                for stmt in compiled_statements
                if stmt.statement
            ]
        )

    with sql_client_query_span(defer_if_recorded=True) as gate:
        expected_results_cnt, cursors = manager.execute(
            query,
            files,
            std_in,
            data=data,
            retain_comments=retain_comments,
            single_transaction=single_transaction,
            template_syntax_config=template_syntax_config,
            local_only=local_only,
        )
        gate.record = expected_results_cnt > 0
        if expected_results_cnt == 0:
            list(cursors)
            return EmptyResult()
        if expected_results_cnt == 1:
            cursors = iter(cursors)
            try:
                first = next(cursors)
            except StopIteration:
                return EmptyResult()
            print_result(QueryResult(first))
            list(cursors)
            return EmptyResult()
        return MultipleResults((QueryResult(c) for c in cursors))
