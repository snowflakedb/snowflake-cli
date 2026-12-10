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
import sys
from functools import partial
from pathlib import Path
from textwrap import dedent
from typing import Dict, Iterable, List, Tuple

from snowflake.cli._app.printing import is_structured_format, print_raw, print_result
from snowflake.cli._plugins.sql.inline_dcm import is_inline_dcm_statement
from snowflake.cli._plugins.sql.snowsql_templating import transpile_snowsql_templates
from snowflake.cli._plugins.sql.statement_reader import (
    CompiledStatement,
    _protect_sql_comments,
    compile_statements,
    files_reader,
    query_reader,
)
from snowflake.cli.api.cli_global_context import get_cli_context
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.exceptions import CliArgumentError, CliSqlError
from snowflake.cli.api.output.types import CollectionResult
from snowflake.cli.api.rendering.sql_templates import (
    SQLTemplateSyntaxConfig,
    snowflake_sql_jinja_render,
)
from snowflake.cli.api.secure_path import SecurePath
from snowflake.cli.api.sql_execution import SqlExecutionMixin, VerboseCursor
from snowflake.connector.cursor import SnowflakeCursor

ExpectedResultsCount = int

logger = logging.getLogger(__name__)


def _echo_repl_statement(statement: str | None) -> None:
    """Print compiled SQL before it runs when the REPL echo option is on.

    Called immediately before each statement, so a ``!set`` earlier in the
    same submission is already applied. One-shot ``snow sql`` logs statements
    through ``VerboseCursor`` instead, and that log is not spooled.

    JSON, JSON_EXT, and CSV are left alone. Echo runs when the result printer
    pulls the next cursor, which is after ``[`` and before a CSV header, so a
    statement there would make the stream impossible to parse.
    """
    if not statement:
        return
    context = get_cli_context()
    if context.is_repl and context.echo_enabled:
        if is_structured_format(context.output_format):
            return
        print_raw(statement)


class SqlManager(SqlExecutionMixin):
    on_compiled_success = None

    def compile(
        self,
        query: str | None,
        files: List[Path] | None,
        std_in: bool,
        data: Dict | None = None,
        retain_comments: bool = False,
        single_transaction: bool = False,
        template_syntax_config: SQLTemplateSyntaxConfig = SQLTemplateSyntaxConfig(),
        local_only: bool = False,
        dry_run: bool = False,
    ) -> Tuple[ExpectedResultsCount, List[CompiledStatement]]:
        """Reads, renders, and compiles statements from input without executing them."""
        query = sys.stdin.read() if std_in else query

        stmt_operators = []

        # Jinja block rendering ({% if %}, {% for %}, etc.) must happen on the
        # whole content BEFORE split_statements, because split_statements splits
        # on `;` which breaks Jinja blocks containing SQL statements.
        # When Jinja is enabled, ALL rendering (legacy transpile, standard/<% %>
        # variables, Jinja blocks) is unified into a single pre-render pass so
        # that the correct order (standard → Jinja) is preserved and sourced
        # files (!source) receive the same treatment.
        # See: https://github.com/snowflakedb/snowflake-cli/issues/2650
        jinja_pre_render = None
        if template_syntax_config.enable_jinja_syntax:

            def _jinja_pre_render(content: str) -> str:
                # Replace comments with inert placeholders before Jinja runs
                # so that template-like syntax inside comments (e.g. -- {{ v }})
                # is never evaluated.  Placeholders are restored afterwards;
                # split_statements(remove_comments=…) then handles the actual
                # comment stripping or retention decision.
                content, _saved = _protect_sql_comments(content)
                if template_syntax_config.enable_legacy_syntax:
                    content = transpile_snowsql_templates(content)
                content = snowflake_sql_jinja_render(
                    content,
                    template_syntax_config=SQLTemplateSyntaxConfig(
                        enable_legacy_syntax=template_syntax_config.enable_legacy_syntax,
                        enable_standard_syntax=template_syntax_config.enable_standard_syntax,
                        enable_jinja_syntax=True,
                    ),
                    data=data,
                )
                return _saved.restore(content)

            jinja_pre_render = _jinja_pre_render
            # No per-statement operators needed — everything is done in pre-render.
        else:
            if template_syntax_config.enable_legacy_syntax:
                stmt_operators.append(transpile_snowsql_templates)

            per_stmt_config = SQLTemplateSyntaxConfig(
                enable_legacy_syntax=template_syntax_config.enable_legacy_syntax,
                enable_standard_syntax=template_syntax_config.enable_standard_syntax,
                enable_jinja_syntax=False,
            )
            stmt_operators.append(
                partial(
                    snowflake_sql_jinja_render,
                    template_syntax_config=per_stmt_config,
                    data=data,
                )
            )
        remove_comments = not retain_comments

        if query:
            stmt_reader = query_reader(
                query,
                stmt_operators,
                remove_comments,
                jinja_pre_render,
                disable_url_sources=local_only,
            )
        elif files:
            secured_files = [SecurePath(f) for f in files]
            stmt_reader = files_reader(
                secured_files,
                stmt_operators,
                remove_comments,
                jinja_pre_render,
                disable_url_sources=local_only,
            )
        else:
            raise CliArgumentError("Use either query, filename or input option.")

        errors, expected_results_cnt, compiled_statements = compile_statements(
            stmt_reader
        )
        if not any((errors, expected_results_cnt, compiled_statements)):
            raise CliArgumentError("No SQL statements found to execute.")

        if errors:
            for error in errors:
                logger.info("Statement compilation error: %s", error)
                cli_console.warning(error)
            raise CliSqlError("SQL rendering error")

        if single_transaction:
            if not dry_run:
                logger.info("disabling AUTOCOMMIT")
                self.disable_autocommit()
            compiled_statements = [
                CompiledStatement(statement="BEGIN;"),
                *compiled_statements,
                CompiledStatement(statement="COMMIT;"),
            ]
            expected_results_cnt = len(compiled_statements)

        return expected_results_cnt, compiled_statements

    def execute(
        self,
        query: str | None,
        files: List[Path] | None,
        std_in: bool,
        data: Dict | None = None,
        retain_comments: bool = False,
        single_transaction: bool = False,
        template_syntax_config: SQLTemplateSyntaxConfig = SQLTemplateSyntaxConfig(),
        local_only: bool = False,
    ) -> Tuple[ExpectedResultsCount, Iterable[SnowflakeCursor]]:
        """Reads, transforms and execute statements from input.

        Only one input can be consumed at a time.
        When no compilation errors are detected, the sequence on queries
        in executed and returned as tuple.

        Throws an exception ff multiple inputs are provided.
        """
        expected_results_cnt, compiled_statements = self.compile(
            query,
            files,
            std_in,
            data=data,
            retain_comments=retain_comments,
            single_transaction=single_transaction,
            template_syntax_config=template_syntax_config,
            local_only=local_only,
        )

        cursor_class = SnowflakeCursor if get_cli_context().is_repl else VerboseCursor
        return expected_results_cnt, self._execute_compiled_statements(
            compiled_statements,
            cursor_class=cursor_class,
        )

    def _execute_compiled_statements(
        self, compiled_statements: List[CompiledStatement], cursor_class
    ) -> Iterable[SnowflakeCursor]:
        for stmt in compiled_statements:
            if stmt.execute_async:
                _echo_repl_statement(stmt.statement)
                cursor = self._conn.cursor(cursor_class=cursor_class)
                cursor.execute_async(stmt.statement)
                # only log query ID for consistency with SnowSQL
                logger.info("Async execution id: %s", cursor.sfqid)
                print_result(CollectionResult([{"scheduled query ID": cursor.sfqid}]))
            elif stmt.statement:
                _echo_repl_statement(stmt.statement)
                if is_inline_dcm_statement(stmt.statement):
                    # execute_string -> execute_stream splits on ';' again.
                    # The server parses this BEGIN/END script as one statement.
                    yield self._execute_inline_dcm(stmt.statement, cursor_class)
                else:
                    yield from self.execute_string(
                        stmt.statement, cursor_class=cursor_class
                    )
                self._notify_compiled_success(stmt.statement)
            if stmt.command:
                stmt.command.execute(self._conn)

    def _execute_inline_dcm(self, statement: str, cursor_class) -> SnowflakeCursor:
        """Send one inline DCM script without a second semicolon split."""
        sql_text = dedent(statement)
        logger.debug("Executing %s", sql_text)
        cursor = self._conn.cursor(cursor_class=cursor_class)
        cursor.execute(sql_text)
        return cursor

    def _notify_compiled_success(self, statement: str) -> None:
        hook = getattr(self, "on_compiled_success", None)
        if hook is None:
            return
        try:
            hook(statement)
        except Exception:
            logger.debug("compiled-statement success hook failed", exc_info=True)
