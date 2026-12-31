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

import itertools
import json
import logging
import re
import sys
import traceback
from datetime import date, datetime, time
from decimal import Decimal
from json import JSONEncoder
from pathlib import Path
from textwrap import indent
from typing import Any, Dict, TextIO

from rich import box, get_console
from rich import print as rich_print
from rich.console import Console
from rich.live import Live
from rich.table import Table
from snowflake.cli._app.ascii_table import (
    maybe_log_large_result,
    probe_rows,
    stream_probed_table,
)
from snowflake.cli.api.cli_global_context import (
    get_cli_context,
    get_cli_context_manager,
)
from snowflake.cli.api.config import get_config_value
from snowflake.cli.api.output.formats import OutputFormat
from snowflake.cli.api.output.types import (
    CollectionResult,
    CommandResult,
    EmptyResult,
    MessageResult,
    MultipleResults,
    ObjectResult,
    StreamResult,
    VerticalQueryResult,
)
from snowflake.cli.api.sanitizers import sanitize_for_csv, sanitize_for_terminal

log = logging.getLogger(__name__)

NO_ITEMS_FOUND: str = "No data"

# Rich falls back to width=80 when stdout is not a terminal. With many columns
# that squeezes each cell below readability, producing a series of "|"
# separators with no content (see GH#2725). Use an effectively unlimited width
# for non-terminal destinations so Rich picks each column's natural width.
_NON_TERMINAL_RENDER_WIDTH = 1_000_000

# ensure we do not break URLs that wrap lines
get_console().soft_wrap = True

# Disable markup to avoid escaping errors
get_console()._markup = False  # noqa: SLF001


class _DiscardStream:
    """Drop result text when quiet is on and no spool file is open."""

    encoding = "utf-8"
    errors = "replace"

    def write(self, s: str) -> int:
        return len(s) if s else 0

    def flush(self) -> None:
        return None

    def isatty(self) -> bool:
        return False


_DISCARD_STREAM = _DiscardStream()


class TeeTextIO:
    """Write the same text to stdout and an open spool file. Never a TTY."""

    def __init__(self, primary: TextIO, secondary: TextIO) -> None:
        self._primary = primary
        self._secondary = secondary

    def write(self, s: str) -> int:
        written = self._primary.write(s)
        self._secondary.write(s)
        return written

    def flush(self) -> None:
        self._primary.flush()
        self._secondary.flush()

    def isatty(self) -> bool:
        return False

    @property
    def encoding(self) -> str:
        return getattr(self._primary, "encoding", None) or "utf-8"

    @property
    def errors(self) -> str | None:
        return getattr(self._primary, "errors", None)


def _result_stream() -> TextIO | TeeTextIO | _DiscardStream:
    """Where query results are written.

    ``quiet`` hides them on the terminal. An open spool still receives them.
    ``--silent`` does not use this path.
    """
    spool = get_cli_context().spool_stream
    if get_cli_context().quiet:
        if spool is None:
            return _DISCARD_STREAM
        return spool
    if spool is None:
        return sys.stdout
    return TeeTextIO(sys.stdout, spool)


def print_raw(text: str) -> None:
    """Write literal text to stdout and an open spool.

    Query results go through ``print_result``, which changes shape with the
    output format and follows ``quiet``. Echoed SQL stays the statement text
    in every format, on the terminal, and in an active spool.
    """
    safe = sanitize_for_terminal(text) or ""
    spool = get_cli_context().spool_stream
    stream = TeeTextIO(sys.stdout, spool) if spool is not None else sys.stdout
    stream.write(safe)
    if not safe.endswith("\n"):
        stream.write("\n")
    stream.flush()


def _print(*args, **kwargs) -> None:
    kwargs.setdefault("file", _result_stream())
    print(*args, **kwargs)


def _rich_print(*args, **kwargs) -> None:
    stream = _result_stream()
    if stream is sys.stdout:
        rich_print(*args, **kwargs)
        return
    flush = kwargs.pop("flush", False)
    Console(
        file=stream,
        force_terminal=False,
        markup=False,
        soft_wrap=True,
        width=_NON_TERMINAL_RENDER_WIDTH,
        height=_NON_TERMINAL_RENDER_WIDTH,
    ).print(*args, **kwargs)
    if flush:
        stream.flush()


def _uniquify_json_keys(keys: list[Any]) -> list[Any]:
    """Disambiguate string keys that sanitization collapsed to one name.

    The first key keeps the sanitized name. Later copies get ``name_2``,
    ``name_3``, … skipping a candidate that is already present, matching
    ``QueryResult._uniquify_column_names``. Non-string keys are left as they
    are: a dict cannot contain two equal keys of those types.
    """
    used_names = {key for key in keys if isinstance(key, str)}
    duplicate_counters: dict[str, int] = {}
    unique_keys: list[Any] = []
    for name in keys:
        if not isinstance(name, str) or name not in duplicate_counters:
            unique_keys.append(name)
            if isinstance(name, str):
                duplicate_counters[name] = 1
            continue
        duplicate_index = duplicate_counters[name] + 1
        candidate = f"{name}_{duplicate_index}"
        while candidate in used_names:
            duplicate_index += 1
            candidate = f"{name}_{duplicate_index}"
        unique_keys.append(candidate)
        used_names.add(candidate)
        duplicate_counters[name] = duplicate_index
    return unique_keys


def _sanitize_json_tree(value: Any, _seen: set[int] | None = None) -> Any:
    """Strip terminal escapes from strings nested in JSON containers.

    ``JSONEncoder`` writes ``str`` on the iterencode fast path and never calls
    ``default()`` for it, so a ``isinstance(o, str)`` branch in ``default()``
    does not run. Containers are copied so the caller's objects stay intact.
    Dict keys are sanitized too; keys that collapse to the same string are
    uniquified instead of dropped.
    """
    if isinstance(value, str):
        return sanitize_for_terminal(value)
    if not isinstance(value, (dict, list, tuple)):
        return value

    seen = set() if _seen is None else _seen
    marker = id(value)
    if marker in seen:
        raise ValueError("Circular reference detected")
    seen.add(marker)
    try:
        if isinstance(value, dict):
            # One recursive call per nested value, same as the list branch
            # below. A comprehension would add a second frame per level.
            sanitized_keys = []
            sanitized_items = []
            for key, item in value.items():
                if isinstance(key, str):
                    key = sanitize_for_terminal(key)
                sanitized_keys.append(key)
                sanitized_items.append(_sanitize_json_tree(item, seen))
            return dict(
                zip(
                    _uniquify_json_keys(sanitized_keys),
                    sanitized_items,
                    strict=True,
                )
            )
        # Recurse from a loop, not a comprehension. A comprehension is an
        # extra stack frame per level and cuts the encodable nesting depth
        # roughly in half versus json.dumps.
        sanitized_items = []
        for item in value:
            sanitized_items.append(_sanitize_json_tree(item, seen))
        if isinstance(value, tuple):
            return tuple(sanitized_items)
        return sanitized_items
    finally:
        seen.remove(marker)


class _SanitizingJSONEncoder(JSONEncoder):
    """JSON encoder that strips ANSI escapes from string values."""

    def encode(self, o):
        # JSONEncoder.encode() emits a top-level str without calling iterencode.
        if isinstance(o, str):
            return super().encode(sanitize_for_terminal(o))
        return super().encode(o)

    def iterencode(self, o, _one_shot=False):
        return super().iterencode(_sanitize_json_tree(o), _one_shot)

    def default(self, o):
        # default() runs only for types the encoder cannot handle. Sanitize the
        # converted value so strings unwrapped from command results are covered.
        return _sanitize_json_tree(self._convert(o))

    def _convert(self, o):
        if isinstance(o, (ObjectResult, MessageResult)):
            return o.result
        if isinstance(o, (date, datetime, time)):
            return o.isoformat()
        if isinstance(o, Path):
            return o.as_posix()
        if isinstance(o, Decimal):
            return str(o)
        if isinstance(o, bytearray):
            return o.hex()
        return super().default(o)


class CustomJSONEncoder(_SanitizingJSONEncoder):
    """Custom JSON encoder handling serialization of non-standard types"""

    def _convert(self, o):
        if isinstance(o, (CollectionResult, MultipleResults)):
            return list(o.result)
        return super()._convert(o)


class StreamingJSONEncoder(_SanitizingJSONEncoder):
    """Streaming JSON encoder that doesn't materialize generators into lists"""

    def _convert(self, o):
        if isinstance(o, (CollectionResult, MultipleResults)):
            raise TypeError(
                "CollectionResult should be handled by streaming functions, not encoder"
            )
        return super()._convert(o)


def _print_json_item_with_array_indentation(item: Any, indent: int):
    """Print a JSON item with proper indentation for array context"""
    if indent:
        indented_output = json.dumps(item, cls=StreamingJSONEncoder, indent=indent)
        indented_lines = indented_output.split("\n")
        for i, line in enumerate(indented_lines):
            if i == 0:
                _print(" " * indent + line, end="")
            else:
                _print("\n" + " " * indent + line, end="")
    else:
        json.dump(
            item,
            _result_stream(),
            cls=StreamingJSONEncoder,
            separators=(",", ":"),
        )


def _stream_collection_as_json(result: CollectionResult, indent: int = 4):
    """Stream a CollectionResult as a JSON array without loading all data into memory"""
    items = iter(result.result)
    try:
        first_item = next(items)
    except StopIteration:
        _print("[]", end="")
        return

    _print("[")

    _print_json_item_with_array_indentation(first_item, indent)

    for item in items:
        _print(",")
        _print_json_item_with_array_indentation(item, indent)

    _print("\n]", end="")


def _stream_collection_as_csv(result: CollectionResult):
    """Stream a CollectionResult as CSV without loading all data into memory"""
    items = iter(result.result)
    try:
        first_item = next(items)
    except StopIteration:
        return

    fieldnames = list(first_item.keys())
    if not isinstance(first_item, dict):
        raise TypeError("CSV output requires dictionary items")

    _write_csv_header(fieldnames)
    _write_csv_row(fieldnames, first_item)

    for item in items:
        _write_csv_row(fieldnames, item)


def _csv_field(value: str) -> str:
    """Quote the way ``csv.QUOTE_MINIMAL`` does, including a bare carriage return.

    Python 3.10 quotes only the configured line ending. A carriage return
    inside a field is written unquoted, and a reader then splits the record.
    """
    if any(char in value for char in (",", '"', "\n", "\r")):
        return '"' + value.replace('"', '""') + '"'
    return value


def _write_csv_dict(
    fieldnames: list[str], row: Dict[str, str], stream: TextIO | None = None
) -> None:
    (stream or _result_stream()).write(
        ",".join(_csv_field(row.get(name, "")) for name in fieldnames) + "\n"
    )


def _write_csv_header(fieldnames: list[str]) -> None:
    _write_csv_dict(
        fieldnames, {name: sanitize_for_csv(str(name)) for name in fieldnames}
    )


def _write_csv_row(fieldnames: list[str], row_data: Dict[str, Any]) -> None:
    """Write a single CSV row, handling special data types"""
    processed_row = {}
    for key, value in row_data.items():
        if isinstance(value, str):
            processed_row[key] = sanitize_for_csv(value)
        elif isinstance(value, (date, datetime, time)):
            processed_row[key] = value.isoformat()
        elif isinstance(value, Path):
            processed_row[key] = sanitize_for_csv(value.as_posix())
        elif isinstance(value, (Decimal, int, float)):
            # Real numbers stay numeric, so -5 is not prefixed.
            processed_row[key] = str(value)
        elif isinstance(value, bytearray):
            processed_row[key] = value.hex()
        elif value is None:
            processed_row[key] = ""
        else:
            processed_row[key] = sanitize_for_csv(str(value))

    _write_csv_dict(fieldnames, processed_row)


def _argv_matches_option(arg: str, option: str) -> bool:
    return arg == option or arg.startswith(f"{option}=")


_NO_SUCH_COMMAND = re.compile(r"No such command '([^']+)'\.")


def _unknown_command_name(exception: BaseException) -> str | None:
    """Command token from Click's ``No such command 'name'.`` message."""
    message = getattr(exception, "message", None)
    if not isinstance(message, str):
        message = str(exception)
    match = _NO_SUCH_COMMAND.search(message)
    if match is None:
        return None
    return match.group(1)


def _output_format_from_argv(
    argv: list[str] | None = None,
    *,
    unknown_option: str | None = None,
    stop_at_positional: bool = False,
    bound_positional: str | None = None,
) -> OutputFormat | None:
    """Read ``--format`` from argv when Click never ran its callback.

    ``NoSuchOption`` and ``BadOptionUsage`` are raised while tokenizing.
    A plain ``UsageError`` (``No such command``) is raised before the
    subcommand that owns ``--format`` is parsed. The parsed context still
    has the TABLE default in both cases.

    A typo of a Snowflake CLI flag still raises ``NoSuchOption`` even when
    later tokens are meant for a nested tool — ``--dbt-version`` lives on the
    parent ``execute`` callback, which does not ignore unknown options, so
    ``snow dbt execute --format table --dbt-versoin 1.7 pipeline compile
    --format=json`` errors before ``compile`` can swallow leftover args.
    Stop at ``--`` and at the first positional after ``unknown_option`` so
    that passthrough ``--format`` cannot win. ``stop_at_positional`` is the
    same bound for errors that have no option name.

    ``bound_positional`` is that unknown command name. Flags before it and
    flags after it, until the next positional, are CLI-owned — so
    ``snow nosuchcommand --format JSON`` and
    ``snow connection nosuch --format JSON`` honor the flag, while a
    ``--format`` after a later positional (dbt passthrough) does not. If the
    token never appears, ignore every ``--format`` in argv. Among CLI-owned
    flags, the last ``--format`` wins (Click semantics).
    """
    args = sys.argv if argv is None else argv
    found: str | None = None
    seen_unknown = False
    seen_bound = False
    index = 0
    while index < len(args):
        arg = args[index]
        if arg == "--":
            break
        if unknown_option and _argv_matches_option(arg, unknown_option):
            seen_unknown = True
            # Consume a following value so ``--dbt-versoin 1.7 --format JSON``
            # still sees the CLI flag; the next positional starts extra args.
            if (
                "=" not in arg
                and index + 1 < len(args)
                and not args[index + 1].startswith("-")
            ):
                index += 2
                continue
            index += 1
            continue
        if arg == "--format":
            if index + 1 < len(args) and not args[index + 1].startswith("-"):
                found = args[index + 1]
                index += 2
                continue
        elif arg.startswith("--format="):
            found = arg.split("=", 1)[1]
        elif seen_unknown and not arg.startswith("-"):
            break
        elif bound_positional is not None and not arg.startswith("-"):
            if not seen_bound and arg == bound_positional:
                seen_bound = True
            elif seen_bound:
                break
        elif stop_at_positional and not arg.startswith("-"):
            break
        index += 1
    if bound_positional is not None and not seen_bound:
        return None
    if not found:
        return None
    try:
        return OutputFormat.from_string(found)
    except ValueError:
        return None


def _output_format_from_config() -> OutputFormat | None:
    """Read ``cli.output_format`` / ``SNOWFLAKE_CLI_OUTPUT_FORMAT``.

    Same source as ``_output_format_callback``: env wins over config.toml.
    Used when ``--format``'s callback never ran, so the parsed context still
    has the TABLE default.
    """
    try:
        configured = get_config_value("cli", key="output_format", default=None)
    except Exception:
        return None
    if configured is None:
        return None
    if hasattr(configured, "unwrap"):
        configured = configured.unwrap()
    if isinstance(configured, OutputFormat):
        return configured
    if isinstance(configured, str):
        try:
            return OutputFormat.from_string(configured)
        except ValueError:
            return None
    return None


def _output_format_for_unparsed_invocation(
    exception: BaseException,
) -> OutputFormat | None:
    """Argv, then env/config, when ``--format``'s callback never ran.

    Restricted to tokenizer failures and a plain ``UsageError``. Subclasses
    such as ``BadParameter`` are raised after callbacks; sniffing argv for
    those would let a passthrough ``--format`` on ``snow dbt execute``
    replace the format Click already parsed.
    """
    name = type(exception).__name__
    if name in {"NoSuchOption", "BadOptionUsage"}:
        unknown_option = getattr(exception, "option_name", None)
        if not isinstance(unknown_option, str):
            unknown_option = None
        return (
            _output_format_from_argv(unknown_option=unknown_option)
            or _output_format_from_config()
        )
    if name == "UsageError":
        # Stop at the unknown command, not argv[0]. ``snow nosuchcommand
        # --format JSON`` puts the flag after that token; stopping at the
        # program name never sees it. A command name that is not in argv
        # (a passthrough ``--format`` on ``snow dbt execute ...``) still
        # yields no flag, so env/config is the only fallback.
        unknown_command = _unknown_command_name(exception)
        return (
            _output_format_from_argv(
                bound_positional=unknown_command,
                stop_at_positional=unknown_command is None,
            )
            or _output_format_from_config()
        )
    return None


def _get_format_type() -> OutputFormat:
    output_format = get_cli_context().output_format
    if output_format:
        return output_format
    return OutputFormat.TABLE


def _is_plain_format(output_format: OutputFormat | None = None) -> bool:
    fmt = output_format or _get_format_type()
    return fmt is OutputFormat.PLAIN


def _get_table(output_format: OutputFormat | None = None):
    if _is_plain_format(output_format):
        return Table(show_header=True, box=None, show_edge=False, pad_edge=False)
    return Table(show_header=True, box=box.ASCII)


def _stdout_is_terminal() -> bool:
    # Current stdout, not get_console().is_terminal: Rich caches the latter on
    # the stream it first saw, and FORCE_COLOR (even "0") makes that True.
    # While spooling, both sinks get the non-TTY layout so the file does not
    # pick up Rich ANSI / Live (see GH#2725). Quiet uses the same layout: the
    # terminal is not a result sink, and a spool file must stay pipe-formatted.
    if get_cli_context().quiet or get_cli_context().spool_stream is not None:
        return False
    isatty = getattr(sys.stdout, "isatty", None)
    try:
        return False if isatty is None else bool(isatty())
    except ValueError:
        # pytest teardown can close stdout: "I/O operation on closed file"
        return False


def _render_console_for_table() -> Console:
    stream = _result_stream()
    if _stdout_is_terminal():
        default_console = get_console()
        return Console(
            file=stream,
            width=default_console.width,
            height=default_console.height or 25,
            soft_wrap=True,
            markup=False,
        )
    # Rich ignores a lone Console(width=...) when it classifies the stream as a
    # dumb terminal (TERM=dumb/unknown together with is_terminal). FORCE_COLOR
    # set to any value, including "0", makes Rich report is_terminal=True, so
    # size falls back to 80x25 and many-column tables collapse. Both dimensions
    # are required for the unlimited width to actually apply (GH#2725).
    return Console(
        file=stream,
        width=_NON_TERMINAL_RENDER_WIDTH,
        height=_NON_TERMINAL_RENDER_WIDTH,
        soft_wrap=True,
        markup=False,
        force_terminal=False,
    )


def _unwrapped_console(console: Console) -> Console:
    """Build an unbounded console that keeps each table row on one line."""
    return Console(
        file=console.file,
        width=_NON_TERMINAL_RENDER_WIDTH,
        height=_NON_TERMINAL_RENDER_WIDTH,
        soft_wrap=True,
        markup=False,
        force_terminal=console.is_terminal,
        color_system=console.color_system,
        no_color=console.no_color,
        legacy_windows=console.legacy_windows,
    )


def _print_multiple_table_results(
    obj: CollectionResult, output_format: OutputFormat | None = None
):
    items = iter(obj.result)
    try:
        first_item = next(items)
    except StopIteration:
        _rich_print(NO_ITEMS_FOUND, end="\n\n")
        return
    probed = probe_rows(first_item, items)
    if probed.use_rich:
        _print_rich_table(probed.columns, probed.rows, output_format)
        return
    console = _render_console_for_table()
    is_tty = _stdout_is_terminal()
    wrap = get_cli_context().wrap
    maybe_log_large_result(probed.cells, probed.chars, is_tty)

    def _trailer() -> None:
        if _is_plain_format(output_format):
            sys.stdout.flush()
            return
        if console.is_terminal:
            _result_stream().write("\n")
        _rich_print(flush=True)

    stream_probed_table(
        probed,
        console=console,
        is_tty=is_tty,
        wrap=wrap,
        on_success=_trailer,
        plain=_is_plain_format(output_format),
        stream=_result_stream(),
    )


def _print_rich_table(
    columns: list[str],
    rows: list[list[str]],
    output_format: OutputFormat | None = None,
) -> None:
    table = _get_table(output_format)
    for column in columns:
        table.add_column(column, overflow="fold")
    console = _render_console_for_table()
    if not get_cli_context().wrap:
        for row in rows:
            table.add_row(*row)
        unwrapped = _unwrapped_console(console)
        unwrapped.print(table)
        if console.is_terminal and not _is_plain_format(output_format):
            unwrapped.file.write("\n")
        unwrapped.file.flush()
        return
    with Live(table, console=console, refresh_per_second=4):
        for row in rows:
            table.add_row(*row)
    _rich_print(flush=True)


def __to_str(val):
    if isinstance(val, bytearray):
        return val.hex()
    return str(val)


def is_structured_format(output_format):
    return output_format.is_json or output_format == OutputFormat.CSV


def print_structured(
    result: CommandResult, output_format: OutputFormat = OutputFormat.JSON
):
    """Handles outputs like json, csv and other structured and parsable formats with streaming."""
    printed_end_line = False

    if isinstance(result, MultipleResults):
        if output_format == OutputFormat.CSV:
            for command_result in result.result:
                _print_csv_result_streaming(command_result)
                _print(flush=True)
            printed_end_line = True
        else:
            _stream_json(result)
    elif isinstance(result, StreamResult):
        # A StreamResult prints each value onto its own line
        # instead of joining all the values into a JSON array or CSV entry set
        for r in result.result:
            if output_format == OutputFormat.CSV:
                _print_csv_result_streaming(r)
            else:
                json.dump(r, _result_stream(), cls=StreamingJSONEncoder)
            _print(flush=True)
            printed_end_line = True
    else:
        if output_format == OutputFormat.CSV:
            _print_csv_result_streaming(result)
            printed_end_line = True
        else:
            _print_json_result_streaming(result)

    # Adds empty line at the end
    if not printed_end_line:
        _print(flush=True)


def _print_json_result_streaming(result: CommandResult):
    """Print a single CommandResult as JSON with streaming support"""
    if isinstance(result, CollectionResult):
        _stream_collection_as_json(result, indent=4)
    elif isinstance(result, (ObjectResult, MessageResult)):
        json.dump(result, _result_stream(), cls=StreamingJSONEncoder, indent=4)
    else:
        json.dump(result, _result_stream(), cls=StreamingJSONEncoder, indent=4)


def _print_object_result_as_csv(result: ObjectResult):
    """Print an ObjectResult as a single-row CSV.

    Converts the object's key-value pairs into a CSV with headers
    from the keys and a single data row from the values.
    """
    data = result.result
    if isinstance(data, dict):
        fieldnames = list(data.keys())
        _write_csv_header(fieldnames)
        _write_csv_row(fieldnames, data)


def _print_message_result_as_csv(result: MessageResult):
    """Print a MessageResult as CSV with a single 'message' column.

    Creates a simple CSV structure with one column named 'message'
    containing the sanitized message text.
    """
    _write_csv_header(["message"])
    _write_csv_row(["message"], {"message": result.message})


def _print_csv_result_streaming(result: CommandResult):
    """Print a single CommandResult as CSV with streaming support"""
    if isinstance(result, CollectionResult):
        _stream_collection_as_csv(result)
    elif isinstance(result, ObjectResult):
        _print_object_result_as_csv(result)
    elif isinstance(result, MessageResult):
        _print_message_result_as_csv(result)


def _stream_json(result):
    """Simple helper for streaming multiple results as a JSON."""
    indent_size = 2

    class _Indented:
        def __init__(self, stream: TextIO | TeeTextIO):
            self._stream = stream

        def write(self, text: str):
            return self._stream.write(indent(text, " " * indent_size))

    _print("[")
    results = result.result
    res = next(results, None)
    while res:
        json.dump(
            res,
            _Indented(_result_stream()),
            cls=CustomJSONEncoder,
            indent=indent_size,
        )  # type: ignore
        if res := next(results, None):
            _print(",")
    _print("\n]")


def print_unstructured(
    obj: CommandResult | None, output_format: OutputFormat | None = None
):
    """Handles outputs like table, plain text and other unstructured types."""
    if not obj:
        _rich_print("Done", flush=True)
    elif not obj.result:
        _rich_print("No data", flush=True)
    elif isinstance(obj, MessageResult):
        # Markup is disabled on the shared console, so an account name in this
        # message cannot raise MarkupError. _rich_print also follows an open spool.
        _rich_print(sanitize_for_terminal(obj.message), flush=True)
    else:
        if isinstance(obj, ObjectResult):
            _print_single_table(obj, output_format)
        elif isinstance(obj, VerticalQueryResult):
            _print_vertical_table(obj, output_format)
        elif isinstance(obj, CollectionResult):
            _print_multiple_table_results(obj, output_format)
        else:
            raise TypeError(f"No print strategy for type: {type(obj)}")


def _print_single_table(obj, output_format: OutputFormat | None = None):
    _print_key_value_table(obj.result.items(), output_format)


def _print_key_value_table(items, output_format: OutputFormat | None = None):
    table = _get_table(output_format)
    table.add_column("key", overflow="fold")
    table.add_column("value", overflow="fold")
    for key, value in items:
        table.add_row(
            sanitize_for_terminal(str(key)), sanitize_for_terminal(__to_str(value))
        )
    if not get_cli_context().wrap:
        unwrapped = _unwrapped_console(_render_console_for_table())
        unwrapped.print(table)
        unwrapped.file.flush()
        return
    _rich_print(table, flush=True)


def _print_vertical_table(obj, output_format: OutputFormat | None = None):
    """Print each row as a vertical key/value block, one column per line.

    DESCRIBE FUNCTION and DESCRIBE PROCEDURE return one property per row in
    property/value columns. Those rows already are key/value pairs, so they
    are combined into a single table instead of one table per property.
    """
    rows = iter(obj.result)
    first_row = next(rows, None)
    if first_row is None:
        _rich_print(NO_ITEMS_FOUND, end="\n\n")
        return

    columns = {name.lower(): name for name in obj.column_names}
    if len(obj.column_names) == 2 and set(columns) == {"property", "value"}:
        property_column = columns["property"]
        value_column = columns["value"]
        _print_key_value_table(
            (
                (row.get(property_column), row.get(value_column))
                for row in itertools.chain((first_row,), rows)
            ),
            output_format,
        )
        return

    for index, row in enumerate(itertools.chain((first_row,), rows)):
        if index:
            _rich_print()
        _print_key_value_table(row.items(), output_format)


def print_result(cmd_result: CommandResult, output_format: OutputFormat | None = None):
    resolved_format = output_format or _get_format_type()

    match cmd_result:
        case EmptyResult():
            return
        case _ if is_structured_format(resolved_format):
            print_structured(cmd_result, resolved_format)
        case MultipleResults() | StreamResult():
            for res in cmd_result.result:
                print_result(res, output_format)
        case MessageResult() | ObjectResult() | CollectionResult() | None:
            print_unstructured(cmd_result, resolved_format)
        case _:
            raise ValueError(f"Unexpected type {type(cmd_result)}")
    _result_stream().flush()


def exception_payload(exception: BaseException) -> Dict[str, Any]:
    """Build a structured representation of a CLI failure.

    ``error`` is the user-facing message, ``type`` is the exception class name,
    and ``exit_code`` is the process status Click/Typer will use. When
    ``--debug`` is on, ``traceback`` is included so agents can parse it from
    the same document instead of scraping a Rich panel.
    """
    payload: Dict[str, Any] = {
        "error": sanitize_for_terminal(_exception_message(exception)) or "",
        "type": type(exception).__name__,
        "exit_code": _exception_exit_code(exception),
    }
    if _debug_enabled():
        payload["traceback"] = (
            sanitize_for_terminal(
                "".join(
                    traceback.format_exception(
                        type(exception), exception, exception.__traceback__
                    )
                )
            )
            or ""
        )
    return payload


def _exception_exit_code(exception: BaseException) -> int:
    raw = getattr(exception, "exit_code", None)
    if raw is None:
        return 1
    try:
        return int(raw)
    except (TypeError, ValueError):
        return 1


def print_structured_error(
    exception: BaseException, file: TextIO | None = None
) -> bool:
    """Print ``exception`` as JSON or CSV when ``--format`` is structured.

    Returns True if this function handled rendering (caller must not print the
    Rich Error panel). Returns False when the current format is TABLE, so the
    existing human-readable path is unchanged.
    """
    if exception.__class__.__name__ == "NoArgsIsHelpError":
        return False

    # Trust the already-parsed context for body errors (including failing
    # passthrough commands). Sniff argv / env / config only when Click never
    # ran --format's callback: tokenizer failures (``NoSuchOption``,
    # ``BadOptionUsage``) and a plain ``UsageError`` such as an unknown
    # command. Command-line ``--format`` still wins over env and config.
    output_format = (
        _output_format_for_unparsed_invocation(exception) or _get_format_type()
    )
    if not is_structured_format(output_format):
        return False

    # Command logs were buffered so a successful --debug run can still print
    # them. Drop that buffer before the error document, or json.loads fails.
    from snowflake.cli._app.loggers import discard_deferred_console_logs

    discard_deferred_console_logs()

    stream = file or sys.stderr
    payload = exception_payload(exception)
    if output_format == OutputFormat.CSV:
        _print_error_as_csv(payload, stream)
    else:
        json.dump(payload, stream, cls=CustomJSONEncoder, indent=4)
        stream.write("\n")
        stream.flush()
    return True


def install_structured_error_rendering() -> None:
    """Make Typer's ClickException path honor ``--format JSON`` / ``CSV``.

    Typer does not call ``ClickException.show()`` when Rich markup is enabled
    (the default): it calls ``typer.rich_utils.rich_format_error`` instead.
    Patching that function is the one place every command-body ClickException
    and UsageError goes through.
    """
    # ``enable_tracebacks`` defaults to True and is otherwise cleared only by
    # ``_run_cli_invocation``'s argv pre-sniff. ``typer.get_command(app).main()``
    # (CliRunner and library embeds) never reaches that pre-sniff, so a
    # tokenizer error would include a traceback without ``--debug``.
    # ``_run_cli_invocation`` calls this and then ``DebugOption.callback``,
    # which turns the flag back on when ``--debug`` is actually present.
    # Clear it on every call, including when this wrapper is already linked.
    get_cli_context_manager().enable_tracebacks = False

    from snowflake.cli.api.exceptions import (
        error_renderer_already_installed,
        link_error_renderer,
    )
    from typer import rich_utils

    current = getattr(rich_utils, "rich_format_error", None)
    if not callable(current):
        log.warning(
            "typer.rich_utils.rich_format_error is missing; "
            "falling back to default Rich error rendering"
        )
        return

    # Walk the whole formatter chain. create_or_get_app installs the
    # permissions renderer and the feedback hint on every lookup; a flag
    # only on the outermost function stacks a new pair until formatting
    # recurses.
    if error_renderer_already_installed(current, "_structured_error_renderer"):
        return

    def wrapped(self: Any) -> None:
        if print_structured_error(self):
            return
        current(self)

    link_error_renderer(wrapped, "_structured_error_renderer", current)
    rich_utils.rich_format_error = wrapped  # type: ignore[assignment]


def _exception_message(exception: BaseException) -> str:
    format_message = getattr(exception, "format_message", None)
    if callable(format_message):
        try:
            return str(format_message())
        except Exception:
            pass
    return str(exception)


def _debug_enabled() -> bool:
    try:
        return bool(get_cli_context().enable_tracebacks)
    except Exception:
        return False


def _print_error_as_csv(payload: Dict[str, Any], stream: TextIO) -> None:
    fieldnames = ["error", "type", "exit_code"]
    if "traceback" in payload:
        fieldnames.append("traceback")
    _write_csv_dict(
        fieldnames, {name: sanitize_for_csv(name) for name in fieldnames}, stream
    )
    _write_csv_dict(
        fieldnames,
        {key: sanitize_for_csv(str(payload.get(key, ""))) for key in fieldnames},
        stream,
    )
    stream.flush()
