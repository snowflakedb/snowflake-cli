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

from io import StringIO

from rich.console import Console
from snowflake.cli._plugins.postgres.interface import (
    POSTGRES_SPEC,
    TEST_CONNECTION_DOCS,
    PostgresConnectionErrorCode,
    PostgresHandler,
)
from snowflake.cli.api.commands.command_docs_rendering import (
    render_blocks_mdx,
    render_usage_help,
)
from snowflake.cli.api.plugins.command.bridge import build_command_spec
from snowflake.cli.api.plugins.command.interface import ParamKind
from snowflake.cli.api.plugins.command.testing import assert_interface_well_formed
from typer.main import get_command
from typer.testing import CliRunner

_PG_OPTIONS = ("pg_host", "pg_port", "pg_database", "pg_username", "pg_password")


class _StubHandler(PostgresHandler):
    def test_connection(self, **kwargs):
        raise NotImplementedError


def _test_connection_def():
    (command,) = POSTGRES_SPEC.commands
    return command


def _test_connection_click_command():
    app = build_command_spec(POSTGRES_SPEC, _StubHandler()).typer_instance
    command = get_command(app)
    # Typer collapses a group holding one command into that command.
    commands = getattr(command, "commands", None)
    return commands["test-connection"] if commands else command


def test_interface_is_well_formed():
    assert_interface_well_formed(POSTGRES_SPEC)


def test_test_connection_is_a_direct_command_of_postgres():
    assert POSTGRES_SPEC.subgroups == ()
    assert _test_connection_def().name == "test-connection"


def test_error_codes_are_unique_and_use_the_postgres_prefix():
    codes = [int(c) for c in PostgresConnectionErrorCode if c]
    assert len(codes) == len(set(codes))
    assert all(str(c).startswith("54") for c in codes)


def test_test_connection_accepts_optional_url_and_pg_prefixed_options():
    params = {p.name: p for p in _test_connection_def().params}
    assert params["url"].kind is ParamKind.ARGUMENT
    assert params["url"].default is None
    for name in (*_PG_OPTIONS, "instance_name"):
        assert params[name].kind is ParamKind.OPTION
        assert params[name].default is None
    for name in _PG_OPTIONS:
        assert params[name].cli_names == ("--" + name.replace("_", "-"),)


def test_test_connection_uses_the_standard_connection_options():
    assert _test_connection_def().requires_connection is True
    options = {opt for p in _test_connection_click_command().params for opt in p.opts}
    for option in ("--connection", "--temporary-connection", "--instance-name"):
        assert option in options


def test_test_connection_options_do_not_clash_with_connection_options():
    names = [p.name for p in _test_connection_click_command().params]
    assert len(names) == len(set(names))
    options = [opt for p in _test_connection_click_command().params for opt in p.opts]
    assert len(options) == len(set(options))


def test_test_connection_usage_notes_render_for_help_and_docs():
    console = Console(file=StringIO(), width=80)
    console.print(render_usage_help(TEST_CONNECTION_DOCS.usage_notes))
    help_text = console.file.getvalue()
    assert "DNS resolution of the host." in help_text
    assert "DNS resolution of the host." in render_blocks_mdx(
        TEST_CONNECTION_DOCS.usage_notes
    )


def test_test_connection_help_lists_its_options():
    app = build_command_spec(POSTGRES_SPEC, _StubHandler()).typer_instance
    result = CliRunner().invoke(app, ["--help"])
    assert result.exit_code == 0, result.output
    for option in ("--instance-name", "--pg-host", "--connection", "--timeout"):
        assert option in result.output
