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

import logging
import os
import sys
from pathlib import Path

import typer
from snowflake.cli import __about__
from snowflake.cli.__about__ import CLIInstallationSource
from snowflake.cli._app.printing import (
    install_structured_error_rendering,
    print_structured_error,
)
from snowflake.cli._app.version_check import (
    maybe_show_new_version_banner,
    reset_banner_display_state,
    start_background_refresh,
)
from snowflake.cli.api.cli_global_context import get_cli_context
from snowflake.cli.api.commands.flags import DEFAULT_CONTEXT_SETTINGS, DebugOption
from snowflake.cli.api.config import config_init
from snowflake.cli.api.console import cli_console

log = logging.getLogger(__name__)


def _handle_exception(exception: Exception):
    from snowflake.cli._plugins.feedback.error_hint import print_armed_feedback_hint

    if print_structured_error(exception):
        raise SystemExit(1)
    if get_cli_context().enable_tracebacks:
        print_armed_feedback_hint(exception)
        raise exception
    cli_console.warning(
        "\nAn unexpected exception occurred. Use --debug option to see the traceback. Exception message:\n\n"
        + exception.__str__()
    )
    print_armed_feedback_hint(exception)
    raise SystemExit(1)


def _config_file_argv(*call_args) -> list[str]:
    """Argv for an early ``--config-file`` peek before Click/Typer parsing."""
    if call_args:
        argv: list[str] = []
        for arg in call_args:
            if isinstance(arg, (list, tuple)):
                argv.extend(str(item) for item in arg)
            else:
                argv.append(str(arg))
        return argv
    return sys.argv[1:]


def _is_stage_copy(argv: list[str]) -> bool:
    tokens = iter(argv)
    for token in tokens:
        if token in {
            "--config-file",
            "--pycharm-debug-library-path",
            "--pycharm-debug-server-host",
            "--pycharm-debug-server-port",
        }:
            next(tokens, None)
        elif not token.startswith("-"):
            return token == "stage" and next(tokens, None) == "copy"
    return False


def _maybe_init_config_from_args(*call_args) -> None:
    """Apply ``--config-file`` before version-cache work when argv is available."""
    argv = _config_file_argv(*call_args)
    if "--agent-args" in argv:
        argv = argv[: argv.index("--agent-args")]
    for index, arg in enumerate(argv):
        if arg == "--config-file" and index + 1 < len(argv):
            config_path = Path(argv[index + 1])
            break
        if arg.startswith("--config-file="):
            config_path = Path(arg.split("=", 1)[1])
            break
    else:
        return

    # Do not create a missing config file here; Click's ``exists=True`` option
    # validates the path and reports a clear error.
    if config_path.exists():
        config_init(config_path)


def _run_managed_auto_upgrade(argv: list[str]) -> None:
    """Load and run the managed upgrade engine. Lazy so PyPI never imports it."""
    from snowflake.cli._plugins.upgrade.auto import maybe_auto_upgrade_and_spawn

    maybe_auto_upgrade_and_spawn(argv)


def _maybe_auto_upgrade(argv: list[str]) -> None:
    """After config init, before the command. Lazy import; fail-open.

    PyPI and other non-managed installs return before the upgrade engine is
    imported. On a successful upgrade ``maybe_auto_upgrade_and_spawn`` does not
    return (the new binary is spawned and this process exits). Skip and
    fail-open fall through to the original command. Not the PyPI banner thread.
    """
    if __about__.INSTALLATION_SOURCE != CLIInstallationSource.SNOWFLAKE_MANAGED:
        return
    try:
        with get_cli_context().metrics.span("core.startup.auto_upgrade"):
            _run_managed_auto_upgrade(argv)
    except Exception:
        log.debug("Auto-upgrade hook failed open", exc_info=True)


def _run_cli_invocation(self, run):
    """Shared startup/teardown for both ``__call__`` and ``main`` entry points."""
    # Production entry: ``snow`` goes through SnowCliMainTyper.__call__/main.
    # Tests go through CliAppFactory + typer.get_command and install there.
    install_structured_error_rendering()
    argv = sys.argv[1:]
    if "--agent-args" in argv:
        argv = argv[: argv.index("--agent-args")]
    DebugOption.callback(any(param in argv for param in DebugOption.param_decls))
    reset_banner_display_state()
    try:
        return run()
    except Exception as exception:
        _handle_exception(exception)
    finally:
        maybe_show_new_version_banner()


class SnowCliMainTyper(typer.Typer):
    """
    Top-level SnowCLI Typer.
    It contains global exception handling.
    """

    def __init__(self):
        super().__init__(
            context_settings=DEFAULT_CONTEXT_SETTINGS,
            pretty_exceptions_show_locals=False,
            add_completion=True,
        )

    def __call__(self, *args, **kwargs):
        def run():
            _maybe_init_config_from_args(*args)
            # No explicit args means Click will read sys.argv, so the hook must too.
            _maybe_auto_upgrade(_config_file_argv(*args))
            start_background_refresh()
            if (
                sys.platform == "win32"
                and not args
                and kwargs.get("args") is None
                and kwargs.get("windows_expand_args", True)
                and _is_stage_copy(sys.argv[1:])
            ):
                # Stage copy resolves its own glob. Keep Click's user and environment
                # expansion but pass explicit args so it cannot split the source.
                kwargs["args"] = [
                    os.path.expandvars(os.path.expanduser(arg)) for arg in sys.argv[1:]
                ]
            return super(SnowCliMainTyper, self).__call__(*args, **kwargs)

        return _run_cli_invocation(self, run)

    def main(self, args=None, prog_name=None, **extra):
        cli_args = list(args or ())

        def run():
            _maybe_init_config_from_args(*cli_args)
            # ``main(args=None)`` already becomes ``[]`` for Click. Do not
            # substitute sys.argv or the hook would see a different command.
            _maybe_auto_upgrade(cli_args)
            start_background_refresh()
            return super(SnowCliMainTyper, self).main(
                args=cli_args, prog_name=prog_name, **extra
            )

        return _run_cli_invocation(self, run)
