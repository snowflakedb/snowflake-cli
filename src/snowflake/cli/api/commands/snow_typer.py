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

import dataclasses
import logging
from functools import wraps
from typing import Any, Callable, Dict, List, Optional, Tuple

import click
import typer
from click import ClickException
from snowflake.cli.api.commands.command_docs import DOCS_ATTRIBUTE, CommandDocs
from snowflake.cli.api.commands.decorators import (
    global_options,
    global_options_with_connection,
)
from snowflake.cli.api.commands.docs_help import CondensedHelp, SnowTyperCommand
from snowflake.cli.api.commands.execution_metadata import (
    ExecutionMetadata,
    ExecutionStatus,
)
from snowflake.cli.api.commands.flags import DEFAULT_CONTEXT_SETTINGS
from snowflake.cli.api.exceptions import (
    BaseCliError,
    CliArgumentError,
    CliError,
    CliSqlError,
    CommandReturnTypeError,
)
from snowflake.cli.api.output.types import CommandResult
from snowflake.cli.api.sanitizers import sanitize_for_terminal
from snowflake.cli.api.sql_execution import SqlExecutionMixin
from snowflake.connector import DatabaseError
from typer.core import TyperGroup

log = logging.getLogger(__name__)

PREVIEW_PREFIX = ""


class SortedTyperGroup(CondensedHelp, TyperGroup):
    def list_commands(self, ctx: click.Context) -> List[str]:
        """
        From Typer 0.13.0 help items are in order of definition, this function override that approach.
        Returns a list of subcommand names in the alphabetic order.
        """
        return sorted(self.commands)


class SnowTyper(typer.Typer):
    def __init__(self, /, group_class: type[TyperGroup] = SortedTyperGroup, **kwargs):
        self._sanitize_kwargs(kwargs)
        super().__init__(
            **kwargs,
            context_settings=DEFAULT_CONTEXT_SETTINGS,
            pretty_exceptions_show_locals=False,
            no_args_is_help=True,
            add_completion=True,
            rich_markup_mode="markdown",
            cls=group_class,
        )

    @staticmethod
    def _sanitize_kwargs(kwargs: Dict):
        # Sanitize all string options that are visible in terminal output
        known_keywords = [
            "help",
            "short_help",
            "options_metavar",
            "rich_help_panel",
            "epilog",
        ]
        for kw in known_keywords:
            if kw in kwargs:
                kwargs[kw] = sanitize_for_terminal(kwargs[kw])
        return kwargs

    @wraps(typer.Typer.command)
    def command(
        self,
        name: Optional[str] = None,
        requires_global_options: bool = True,
        requires_connection: bool = False,
        is_enabled: Callable[[], bool] | None = None,
        require_warehouse: bool = False,
        preview: bool = False,
        docs: Optional[CommandDocs] = None,
        **kwargs,
    ):
        """
        Custom implementation of Typer.command that adds ability to execute additional
        logic before and after execution as well as process the result and act on possible
        errors.
        """
        name = sanitize_for_terminal(name)
        self._sanitize_kwargs(kwargs)
        kwargs.setdefault("cls", SnowTyperCommand)
        if is_enabled is not None and not is_enabled():
            return lambda func: func

        def custom_command(command_callable):
            """Custom command wrapper similar to Typer.command."""
            command_callable.__doc__ = sanitize_for_terminal(command_callable.__doc__)
            if docs is not None:
                setattr(command_callable, DOCS_ATTRIBUTE, docs)

            if preview and command_callable.__doc__:
                if not command_callable.__doc__.strip().startswith(PREVIEW_PREFIX):
                    command_callable.__doc__ = (
                        f"{PREVIEW_PREFIX}{command_callable.__doc__.strip()}"
                    )

            if preview and "help" in kwargs and kwargs["help"]:
                if not kwargs["help"].strip().startswith(PREVIEW_PREFIX):
                    kwargs["help"] = f"{PREVIEW_PREFIX}{kwargs['help'].strip()}"

            if requires_connection:
                command_callable = global_options_with_connection(command_callable)
            elif requires_global_options:
                command_callable = global_options(command_callable)

            @wraps(command_callable)
            def command_callable_decorator(*args, **kw):
                """Wrapper around command callable. This is what happens at "runtime"."""
                execution = ExecutionMetadata()
                self.pre_execute(execution, require_warehouse=require_warehouse)
                succeeded = False
                try:
                    result = command_callable(*args, **kw)
                    self.process_result(result)
                    execution.complete(ExecutionStatus.SUCCESS)
                    succeeded = True
                except BaseException as err:
                    if isinstance(err, click.exceptions.Exit) and err.exit_code == 0:
                        execution.complete(ExecutionStatus.SUCCESS)
                        succeeded = True
                        raise
                    execution.complete(ExecutionStatus.FAILURE)
                    exception = self.exception_handler(err, execution)
                    raise exception
                finally:
                    self.post_execute(execution)
                    # JSON/CSV console logs stay buffered so a failure can drop
                    # them. Release only after a successful command, once
                    # post-execute has logged too.
                    if succeeded:
                        from snowflake.cli._app.loggers import (
                            flush_deferred_console_logs,
                        )

                        flush_deferred_console_logs()

            return super(SnowTyper, self).command(name=name, **kwargs)(
                command_callable_decorator
            )

        return custom_command

    @staticmethod
    def pre_execute(execution: ExecutionMetadata, require_warehouse: bool = False):
        """
        Callback executed before running any command callable (after context execution).
        Pay attention to make this method safe to use if performed operations are not necessary
        for executing the command in proper way.
        """
        from snowflake.cli._app.telemetry import log_command_usage

        log.debug("Executing command pre execution callback")
        log_command_usage(execution)
        if require_warehouse and not SqlExecutionMixin().session_has_warehouse():
            raise ClickException(
                "The command requires warehouse. No warehouse found in current connection."
            )

    @staticmethod
    def process_result(result):
        """Command result processor"""
        from snowflake.cli._app.printing import print_result
        from snowflake.cli.api.cli_global_context import get_cli_context

        # Because we still have commands like "logs" that do not return anything.
        # We should improve it in future.
        try:
            if result:
                if not isinstance(result, CommandResult):
                    raise CommandReturnTypeError(type(result))
                with get_cli_context().metrics.span("core.output.render"):
                    print_result(result)
        except BaseException as err:
            get_cli_context().metrics.conclude_deferred_spans(error=err)
            raise
        else:
            get_cli_context().metrics.conclude_deferred_spans()

    @staticmethod
    def exception_handler(exception: Exception, execution: ExecutionMetadata):
        """
        Callback executed on command execution error.
        """
        from snowflake.cli._app.telemetry import log_command_execution_error
        from snowflake.cli._plugins.feedback.last_error import record_last_cli_error

        log.debug("Executing command exception callback")
        log_command_execution_error(exception, execution)
        try:
            record_last_cli_error(exception, execution)
        except Exception:
            log.debug("Failed to record last CLI error", exc_info=True)
        exception = SnowTyper._cli_base_exception_migration_dispatcher(exception)
        try:
            from snowflake.cli._plugins.feedback.error_hint import arm_feedback_hint

            arm_feedback_hint(exception)
        except Exception:
            log.debug("Failed to prepare feedback hint", exc_info=True)
        return exception

    @staticmethod
    def _cli_base_exception_migration_dispatcher(exception):
        """Handler used for dispatching exception until migration completed."""
        if isinstance(
            exception, (BaseCliError, CliError, CliArgumentError, CliSqlError)
        ):
            return exception

        if isinstance(exception, DatabaseError):
            return CliSqlError(exception.msg)

        return exception

    @staticmethod
    def post_execute(execution: ExecutionMetadata):
        """
        Callback executed after running any command callable. Pay attention to make this method safe to
        use if performed operations are not necessary for executing the command in proper way.
        """
        from snowflake.cli._app.telemetry import flush_telemetry, log_command_result

        log.debug("Executing command post execution callback")
        log_command_result(execution)
        flush_telemetry()


@dataclasses.dataclass
class SnowTyperCommandData:
    """
    Class for storing data of commands to be registered in SnowTyper instances created by SnowTyperFactory.
    """

    func: Callable
    args: Tuple[Any, ...]
    kwargs: Dict[str, Any]


class SnowTyperFactory:
    """
    SnowTyper factory. Usage is similar to SnowTyper, except that create_instance()
    creates actual SnowTyper instance.
    """

    def __init__(
        self,
        /,
        name: Optional[str] = None,
        help: Optional[str] = None,  # noqa: A002
        short_help: Optional[str] = None,
        is_hidden: Optional[Callable[[], bool]] = None,
        deprecated: bool = False,
        preview: bool = False,
        subcommand_metavar: Optional[str] = None,
        group_class: type[TyperGroup] = SortedTyperGroup,
    ):
        self.name = name
        self.help = help
        self.short_help = short_help
        self.is_hidden = is_hidden
        self.deprecated = deprecated
        self.preview = preview
        self.commands_to_register: List[SnowTyperCommandData] = []
        self.subapps_to_register: List[Tuple["SnowTyperFactory", Dict[str, Any]]] = []
        self.callbacks_to_register: List[Callable] = []
        self.subcommand_metavar = subcommand_metavar
        self.group_class = group_class

    def create_instance(self) -> SnowTyper:
        help_text = self.help
        if self.preview and help_text:
            if not help_text.strip().startswith(PREVIEW_PREFIX):
                help_text = f"{PREVIEW_PREFIX}{help_text.strip()}"

        app = SnowTyper(
            name=self.name,
            help=help_text,
            short_help=self.short_help,
            hidden=self.is_hidden() if self.is_hidden else False,
            deprecated=self.deprecated,
            subcommand_metavar=self.subcommand_metavar,
            group_class=self.group_class,
        )
        # register commands
        for command in self.commands_to_register:
            if self.preview and "preview" not in command.kwargs:
                command.kwargs["preview"] = True
            app.command(*command.args, **command.kwargs)(command.func)
        # register callbacks
        for callback in self.callbacks_to_register:
            app.callback()(callback)
        # add subgroups
        for subapp, subapp_kwargs in self.subapps_to_register:
            app.add_typer(subapp.create_instance(), **subapp_kwargs)
        return app

    def command(self, *args, **kwargs):
        def decorator(command):
            self.commands_to_register.append(
                SnowTyperCommandData(command, args=args, kwargs=kwargs)
            )
            return command

        return decorator

    def add_typer(self, snow_typer: SnowTyperFactory, **kwargs) -> None:
        self.subapps_to_register.append((snow_typer, kwargs))

    def callback(self):
        def decorator(callback):
            self.callbacks_to_register.append(callback)
            return callback

        return decorator
