<!--
 Copyright (c) 2024 Snowflake Inc.

 Licensed under the Apache License, Version 2.0 (the "License");
 you may not use this file except in compliance with the License.
 You may obtain a copy of the License at

 http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
 -->

# Code Conventions


## SQL safety

Never interpolate user-supplied values or config values directly into SQL strings.
Use the appropriate helper depending on whether the value is an **object identifier**
or a **string value**.

### Object identifiers (table names, stage names, schema names, …)

Use `FQN` and its `.sql_identifier` property, which wraps the identifier in
`IDENTIFIER('...')` so Snowflake resolves it correctly.

When the components come from separate variables, use the constructor directly —
never f-string them together before passing to `FQN`:

```python
# WRONG — f-string composed before any sanitisation
cursor.execute(f"CREATE TABLE {database}.{schema}.{table_name} ...")

# ALSO WRONG — f-string still composes before FQN sees the parts
from snowflake.cli.api.identifiers import FQN
fqn = FQN.from_string(f"{database}.{schema}.{table_name}")
cursor.execute(f"CREATE TABLE {fqn.sql_identifier} ...")

# CORRECT — pass each component individually
from snowflake.cli.api.identifiers import FQN
fqn = FQN(database=database, schema=schema, name=table_name)
cursor.execute(f"CREATE TABLE {fqn.sql_identifier} ...")
```

`FQN.from_string()` is safe when the full dotted name comes from a single
trusted source (e.g. already-validated CLI argument). Use the constructor
whenever the components arrive separately.

### String values (LIKE patterns, CALL arguments, stage paths, string parameters)

Use `to_string_literal()` from `snowflake.cli.api.project.util`, which produces
a properly escaped single-quoted string literal:

```python
# WRONG
cursor.execute(f"SHOW DATABASES LIKE {database}")

# CORRECT
from snowflake.cli.api.project.util import to_string_literal
cursor.execute(f"SHOW DATABASES LIKE {to_string_literal(database)}")
```

When doing SHOW … LIKE to look up a **specific object by name** (not a user
search pattern), use `identifier_to_show_like_pattern()` instead. It also
escapes `%` and `_` wildcard characters so that `'my_db'` does not accidentally
match `'myXdb'`:

```python
from snowflake.cli.api.project.util import identifier_to_show_like_pattern
cursor.execute(f"SHOW DATABASES LIKE {identifier_to_show_like_pattern(name)}")
```

### Bind parameters

For scalar values in queries and write statements (`SELECT`, `INSERT`, `UPDATE`,
`DELETE`), prefer bind parameters — they are the safest option and require no
escaping:

```python
cursor.execute("SELECT * FROM my_table WHERE id = %s", (user_id,))
```

Bind parameters are not supported for DDL or `SHOW` statements. Use
`to_string_literal` or `identifier_to_show_like_pattern` there instead.

## Handling sensitive values

When a command option accepts a secret (password, token, key, etc.), declare it
with `click_type=SecretTypeParser()` from `snowflake.cli.api.commands.flags`.
This wraps the raw string in a `SecretType` at parse time so the value is never
accidentally logged or printed (`__str__` returns `***`):

```python
from snowflake.cli.api.commands.flags import SecretTypeParser
from snowflake.cli.api.secret import SecretType  # annotation only — SecretTypeParser wraps the value at parse time

@app.command()
def my_command(
    password: Optional[SecretType] = typer.Option(
        None, click_type=SecretTypeParser(), hide_input=True,
    ),
):
    if password:
        do_something(password.value)            # access the real value explicitly
    log.debug("Called with password=%s", password)  # logs "***"
```

## File access

Use `SecurePath` from `snowflake.cli.api.secure_path` for **all** file reads and
writes. `SecurePath` provides two security guarantees:

1. Every file operation is logged at `INFO` level, creating an audit trail.
2. Files created by `SecurePath` get restrictive permissions (0600 on Unix).

```python
# WRONG
from pathlib import Path
content = Path("config.yml").read_text()

# CORRECT
from snowflake.cli.api.secure_path import SecurePath
content = SecurePath("config.yml").read_text(file_size_limit_mb=1)
```

`pathlib.Path` is still acceptable for path manipulation (joining segments,
checking suffixes, building paths).

## Terminal output safety

Never print values from Snowflake server responses, user SQL, or other untrusted
text through `cli_console.message()`. That method parses Rich markup
(`Text.from_markup`). A token such as `[/x]` in the string raises
`MarkupError` and can abort the command before the rest of the work runs.

**`cli_console.plain_message(...)`** — use this for any full line that is not
authored as Rich markup by the CLI. That includes SQL, container logs, object
names, job status from the server, and any f-string that interpolates those.
It prints the text literally, sanitizes ANSI/ESC, adds a newline, respects
`--silent`, and on `CliConsole` follows `phase()` / `indented()` padding the
same way `message()` does.

```python
# WRONG — message() parses Rich markup
cli_console.message(sql_text)
cli_console.message(log_line)
cli_console.message(f"Dropped stage {stage}")

# CORRECT
cli_console.plain_message(sql_text)
cli_console.plain_message(log_line)
cli_console.plain_message(f"Dropped stage {stage}")
```

**`cli_console.message(...)`** — only for CLI-authored strings that
intentionally contain Rich markup (for example `[green]✓ Edited SQL...[/green]`).

**`cli_console.styled_message(...)`** — fragment printer (`end=""`, no markup
parse). Use it for in-line styled pieces (DCM reporters), not for whole lines
of untrusted text.

`step()` / `warning()` do not parse markup, but they also do not sanitize ANSI.
If the string includes a server or user value, sanitize it (or use
`plain_message` when you do not need the step/warning style):

```python
# WRONG
cc.step(f"Object name: {server_response['name']}")

# CORRECT
from snowflake.cli.api.sanitizers import sanitize_for_terminal
from rich.markup import escape

cc.step(f"Object name: {sanitize_for_terminal(server_response['name'])}")
# When Rich escape() is also needed, sanitize first. The sanitizer strips
# backslashes that escape() just added, so the reverse order can raise MarkupError.
escaped = escape(sanitize_for_terminal(path))
```

## Error handling

The project is migrating from `ClickException` to typed `CliError` subclasses.
Existing `ClickException` usages are legacy — do not imitate them.

All new code must use `CliError` or one of its subclasses from
`snowflake.cli.api.exceptions`:

```python
# WRONG
from click import ClickException
raise ClickException("Something went wrong")

# CORRECT
from snowflake.cli.api.exceptions import CliError  # or a more specific subclass
raise CliError("Something went wrong")
```

Check `src/snowflake/cli/api/exceptions.py` for available subclasses before
raising a generic error.

Error messages should describe what went wrong and, where possible, what the
user can do about it:

```python
# WRONG — states what happened but not what to do
raise CliError(f"File {path} not found")

# CORRECT — states what happened and how to fix it
raise CliError(f"File {path} not found. Check the path and try again.")
```

## Imports

Prefer top-of-file imports. Local imports inside functions are acceptable only
when unavoidable (e.g. to break circular imports or for config-time deferred
loading), not as a general convenience.

```python
# PREFERRED
from snowflake.cli.api.identifiers import FQN

def my_command():
    ...

# ACCEPTABLE only when a top-level import causes issues
def my_command():
    from snowflake.cli.api.identifiers import FQN
    ...
```

## Logging

Use `logging.getLogger(__name__)` for diagnostic messages that help with
troubleshooting but are not user-facing:

```python
import logging

log = logging.getLogger(__name__)

def my_function():
    log.debug("Starting operation with params: %s", params)
```

Use `%`-style formatting, not f-strings:

```python
# WRONG
log.debug(f"Processing {len(items)} items")

# CORRECT
log.debug("Processing %s items", len(items))
```

Never log sensitive values such as passwords, tokens, or private keys. Connection
parameters from config may contain credentials — log identifiers (account, user,
role) but not secrets.

Use `cli_console` (see below) for messages the user should see during normal
operation. The two are complementary: `cli_console` drives the interactive
experience, `logging` provides the paper trail visible in debug output.

## User-visible output

Use `cli_console` from `snowflake.cli.api.console` for all user-visible output.
Never use `print()` directly. `cli_console` respects `--silent` automatically.

```python
from snowflake.cli.api.console import cli_console as cc

cc.step("Doing something...")          # regular progress line
cc.warning("Something looks off")      # warning line

with cc.phase("Building...", "Done."): # grouped output block
    cc.step("Step A")
    cc.step("Step B")
```

## Trace spans

Command traces use `get_cli_context().metrics.span(name)` (a context manager)
or `@span(name)` (a decorator). The name is the only free-form field on a span,
so it must be a **string literal** — never an f-string, and never an object
name, path, id, or message. A unit test (`tests/api/test_span_names.py`) walks
every `span(...)` call and rejects names that break these rules.

New names follow one of two grammars. Tokens are `[a-z][a-z0-9_]*`. CLI dashes
become underscores (`build-image` → `build_image`).

| Namespace | Grammar | Example |
|---|---|---|
| Shared framework work | `core.<area>.<step>[.<substep>]` | `core.connection.authenticate` |
| Work that belongs to one command | `cmd.<group>[.<subgroup>].<command>.<phase>[.<step>]` | `cmd.snowpark.deploy.upload` |

`area` is one of `startup`, `config`, `plugins`, `project`, `connection`,
`output`. `phase` is one of the words below, picked by the purpose of the work,
not by the kind of SQL it runs:

| Phase | Work |
|---|---|
| `validate` | check that the command can run: arguments, local files, project definition, read-only precondition checks (role, version) |
| `resolve` | read the remote state the command needs to plan its work (SHOW, DESCRIBE, SELECT) |
| `build` | produce local artifacts (bundle, zip, image) |
| `provision` | DDL and grants |
| `upload` | PUT or stage sync |
| `process` | the command's main action |
| `wait` | polling |
| `fetch` | results, logs, files, URLs |
| `cleanup` | best-effort teardown |
| `confirm` | an interactive prompt |

A read that can only pass or fail is `validate`; a read whose result changes
what the command does next is `resolve`.

Names that already exist outside these grammars (`bundle`, `sql.client_query`,
`action.app_pkg.deploy`, `snowflake_app.*`, …) stay as they are. Do not add new
names in those families; add the new name to the test's legacy allowlist only
when an existing call must keep a frozen name.

The name lint does not check where spans go. Follow these rules:

- Phases are root spans, and steps nest one level under their phase. Never wrap
  a whole command.
- Every statement that can do I/O or raise runs inside a phase. Only argument
  checks before the first phase and a final verdict such as
  `raise CliError(output)` may stay outside.
- Helper work goes in the phase it serves: a temporary stage for a PUT is the
  step `<command>.upload.stage`. Each phase appears once per command;
  independent sub-flows of one kind use `<phase>.<subflow>`.
- Add a step only when two failures would otherwise share a span and an error
  class. A command that runs one statement (`list`, `drop`) gets no span.
- Put the span inside an error-translating `try`, so it records the original
  `ProgrammingError` and errno. Record a swallowed error with
  `span.finish(error=err)`.
- Open `cmd.*` spans in code that belongs to one command. A helper that several
  commands call opens none; each caller wraps the call.
- Main thread only, never inside a generator, and one span around a loop rather
  than one per item.
- Never put a flag in a name; the event's `command_flags` records it. If a flag
  changes what a span measures (`cmd.dbt.execute.process` with `--run-async`),
  keep the name and say so in the PR description.
- Aim for 20 or fewer new spans per command run, and stay within depth 5.

A PR that only adds spans takes the `skip-release-notes` label. Its description
shows the final span tree for each flag that changes the flow, and, for each
tested failure, the deepest failed span with its `error` and `error_code`.

To assert completed spans in tests, use `CompletedSpans` (see
[testing.md](testing.md#testing-trace-spans)).

## Linting and formatting

Linting and formatting run automatically on commit via pre-commit. Most issues
are fixed automatically; the rest are reported inline. The active hooks and
their pinned versions are defined in `.pre-commit-config.yaml`.

Install the hooks once and they run automatically on every commit:

```bash
hatch run pre-commit install
```

To run them manually across the whole repo:

```bash
hatch run pre-commit run --all-files
```
