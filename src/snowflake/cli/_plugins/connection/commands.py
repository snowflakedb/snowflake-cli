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
import os.path
from pathlib import Path
from typing import Optional

import typer
from click import (  # type: ignore
    ClickException,
    Context,
    Parameter,
    UsageError,
)
from click.core import ParameterSource  # type: ignore
from snowflake import connector
from snowflake.cli._plugins.connection.diagnostic import (
    DIAG_REPORT_FILENAME,
    DiagnosticReport,
    NetworkPolicySnapshot,
    append_diagnostic_report,
    collect_network_policy,
    run_diagnostic,
    status_line,
)
from snowflake.cli._plugins.connection.util import (
    strip_if_value_present,
)
from snowflake.cli._plugins.object.manager import ObjectManager
from snowflake.cli.api.cli_global_context import get_cli_context
from snowflake.cli.api.commands.command_docs import (
    CommandDocs,
    Example,
    RelatedLink,
    code,
    link,
    plain_text,
    ref,
)
from snowflake.cli.api.commands.flags import (
    PLAIN_PASSWORD_MSG,
    AccountOption,
    AuthenticatorOption,
    ClientStoreTemporaryCredentialOption,
    DatabaseOption,
    HostOption,
    NoInteractiveOption,
    PasswordOption,
    PortOption,
    PrivateKeyPathOption,
    ProtocolOption,
    RoleOption,
    SchemaOption,
    SecondaryRolesOption,
    TokenFilePathOption,
    UserOption,
    WarehouseOption,
    WorkloadIdentityProviderOption,
)
from snowflake.cli.api.commands.snow_typer import SnowTyperFactory
from snowflake.cli.api.config import (
    ConnectionConfig,
    add_connection_to_proper_file,
    connection_exists,
    get_all_connections,
    get_connection_dict,
    get_default_connection_name,
    remove_connection_from_proper_file,
    set_config_value,
    unset_config_value,
)
from snowflake.cli.api.config_ng.masking import mask_sensitive_value
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.constants import DEFAULT_SIZE_LIMIT_MB, ObjectType
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.output.formats import OutputFormat
from snowflake.cli.api.output.types import (
    CollectionResult,
    CommandResult,
    MessageResult,
    MultipleResults,
    ObjectResult,
)
from snowflake.cli.api.secure_path import SecurePath
from snowflake.connector import ProgrammingError
from snowflake.connector.constants import CONNECTIONS_FILE

app = SnowTyperFactory(
    name="connection",
    help="Manages connections to Snowflake.",
)

_CONNECTION_OVERVIEW = (
    link("/developer-guide/snowflake-cli/index"),
    link(
        "/developer-guide/snowflake-cli/command-reference/overview",
        "Snowflake CLI command reference",
    ),
    link(
        "/developer-guide/snowflake-cli/command-reference/connection-commands/overview",
        "Connection command reference",
    ),
)


def _connection_related(*slugs: str) -> tuple[RelatedLink, ...]:
    return _CONNECTION_OVERVIEW + tuple(
        link(
            f"/developer-guide/snowflake-cli/command-reference/connection-commands/{slug}"
        )
        for slug in slugs
    )


log = logging.getLogger(__name__)


class EmptyInput:
    def __repr__(self):
        return "optional"


def mask_sensitive_parameters(connection_params: dict):
    return {
        key: mask_sensitive_value(key, value)
        for key, value in connection_params.items()
    }


@app.command(
    name="list",
    docs=CommandDocs(
        related=_connection_related(
            "add-connection",
            "set-default-connection",
            "test-connection",
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow connection list"),
                " command lists the connections in your default ",
                code("config.toml"),
                " file. For more information, see ",
                link("/developer-guide/snowflake-cli/connecting/connect"),
                ".",
            ),
        ),
        examples=(
            Example(
                command="snow connection list",
                output=(
                    "+--------------------------------------------------------------------------------------------------------------------------------+\n"
                    "| connection_name | parameters                                                                                                   |\n"
                    "|-----------------+--------------------------------------------------------------------------------------------------------------|\n"
                    "| my-prod         | {'account': 'po52878', 'user': 'JDOE', 'password': '****', 'role': 'integration_tests', 'database':          |\n"
                    "|                 | 'SNOWFLAKE'}                                                                                                 |\n"
                    "|-----------------+--------------------------------------------------------------------------------------------------------------|\n"
                    "| my-test         | {'account': 'po52878', 'user': 'SSMITH', 'password': '****', 'role': 'integration_tests', 'database':        |\n"
                    "|                 | 'SNOWFLAKE'}                                                                                                 |\n"
                    "+--------------------------------------------------------------------------------------------------------------------------------+"
                ),
            ),
        ),
    ),
)
def list_connections(
    all_sources: bool = typer.Option(
        False,
        "--all",
        "-a",
        help="Include connections from all sources (environment variables, SnowSQL config). "
        "By default, only shows connections from configuration files.",
    ),
    **options,
) -> CommandResult:
    """
    Lists configured connections.
    """
    from snowflake.cli.api.config_provider import (
        get_config_provider_singleton,
        is_alternative_config_enabled,
    )

    # Use provider directly for config_ng to pass the flag
    if is_alternative_config_enabled():
        provider = get_config_provider_singleton()
        connections = provider.get_all_connections(include_env_connections=all_sources)
    else:
        # Legacy provider ignores the flag
        connections = get_all_connections()

    default_connection = get_default_connection_name()
    result = (
        {
            "connection_name": connection_name,
            "parameters": mask_sensitive_parameters(
                connection_config.to_dict_of_known_non_empty_values()
            ),
            "is_default": connection_name == default_connection,
        }
        for connection_name, connection_config in connections.items()
    )

    if CONNECTIONS_FILE.exists():
        cli_console.warning(
            f"Reading connections from {CONNECTIONS_FILE}. Entries from config.toml are ignored."
        )
    return CollectionResult(result)


def require_integer(field_name: str):
    def callback(ctx: Context, param: Parameter, value: str):
        if value is None:
            return None
        if value.strip().isdigit():
            return value.strip()
        raise ClickException(f"Value of {field_name} must be integer")

    return callback


def _password_callback(ctx: Context, param: Parameter, value: str):
    if value and ctx.get_parameter_source(param.name) == ParameterSource.COMMANDLINE:  # type: ignore
        cli_console.warning(PLAIN_PASSWORD_MSG)

    return value


@app.command(
    docs=CommandDocs(
        related=_connection_related("list-connections", "test-connection"),
        usage_notes=(
            plain_text(
                "The ",
                code("snow connection add"),
                " command adds the connection to your default ",
                code("config.toml"),
                " file. For more information, see ",
                link("/developer-guide/snowflake-cli/connecting/connect"),
                ".",
            ),
        ),
        examples=(
            Example(
                description=plain_text("To add a connection, run the following:"),
                command=(
                    "snow connection add\n"
                    "Enter connection name: <connection_name>\n"
                    "Enter account: <account>\n"
                    "Enter user: <user-name>\n"
                    "Enter password: <password>\n"
                    "Enter role: <role-name>\n"
                    "Enter warehouse: <warehouse-name>\n"
                    "Enter database: <database-name>\n"
                    "Enter schema: <schema-name>\n"
                    "Enter host: <host-name>\n"
                    "Enter port: <port-number>\n"
                    "Enter region: <region-name>\n"
                    "Enter authenticator: <authentication-method>\n"
                    "Enter private key file: <path-to-private-key-file>\n"
                    "Enter token file path: <path-to-mfa-token>\n"
                    "Do you want to configure key pair authentication? [y/N]: y\n"
                    "Key length [2048]: <key-length>\n"
                    "Output path [~/.ssh]: <path-to-output-file>\n"
                    "Private key passphrase: <key-description>\n"
                    "Wrote new connection <connection-name> to config.toml"
                ),
                output="Wrote new connection my_conn to <user-home>/.snowflake/config.toml",
            ),
            Example(
                description=plain_text(
                    "The following example shows the format of typical values, "
                    "passed on the command line instead of at the prompts. The ",
                    code("--account"),
                    " value is your ",
                    link("/user-guide/admin-account-identifier", "account identifier"),
                    " in the ",
                    code("<orgname>-<account_name>"),
                    " format. You typically don't need ",
                    code("--host"),
                    "; if you do specify it, use the full host name, such as ",
                    code("myorganization-myaccount.snowflakecomputing.com"),
                    ". With the default configuration, ",
                    code("snow connection add"),
                    " saves the connection in ",
                    code("connections.toml"),
                    " if that file exists; otherwise it saves it in ",
                    code("config.toml"),
                    ". The command reports the destination path.",
                ),
                command=(
                    "snow connection add --connection-name my_conn \\\n"
                    "  --account myorganization-myaccount \\\n"
                    "  --user jdoe \\\n"
                    "  --role analyst \\\n"
                    "  --warehouse my_wh \\\n"
                    "  --database my_db \\\n"
                    "  --schema public \\\n"
                    "  --no-interactive"
                ),
                output=(
                    "# (default configuration)\n"
                    "[connections.my_conn]\n"
                    'account = "myorganization-myaccount"\n'
                    'user = "jdoe"\n'
                    'role = "analyst"\n'
                    'warehouse = "my_wh"\n'
                    'database = "my_db"\n'
                    'schema = "public"'
                ),
            ),
        ),
    ),
)
def add(
    connection_name: str = typer.Option(
        None,
        "--connection-name",
        "-n",
        help="Name of the new connection.",
        show_default=False,
    ),
    account: str = typer.Option(
        None,
        "-a",
        *AccountOption.param_decls,
        help="Account name to use when authenticating with Snowflake. Specify the "
        "[account identifier](/user-guide/admin-account-identifier), for example "
        "`myorganization-myaccount`.",
        show_default=False,
    ),
    user: str = typer.Option(
        None,
        "-u",
        *UserOption.param_decls,
        show_default=False,
        help="Username to connect to Snowflake.",
    ),
    password: Optional[str] = typer.Option(
        None,
        "-p",
        *PasswordOption.param_decls,
        callback=_password_callback,
        help="Snowflake password.",
        hide_input=True,
    ),
    role: Optional[str] = typer.Option(
        None,
        "-r",
        *RoleOption.param_decls,
        help="Role to use on Snowflake.",
    ),
    warehouse: Optional[str] = typer.Option(
        None,
        "-w",
        *WarehouseOption.param_decls,
        help="Warehouse to use on Snowflake.",
    ),
    database: Optional[str] = typer.Option(
        None,
        "-d",
        *DatabaseOption.param_decls,
        help="Database to use on Snowflake.",
    ),
    schema: Optional[str] = typer.Option(
        None,
        "-s",
        *SchemaOption.param_decls,
        help="Schema to use on Snowflake.",
    ),
    host: Optional[str] = typer.Option(
        None,
        "-h",
        *HostOption.param_decls,
        help="Host name the connection attempts to connect to Snowflake. If you "
        "don't specify a host, the connector builds it from the account "
        "identifier, for example `myorganization-myaccount.snowflakecomputing.com`.",
    ),
    port: Optional[int] = typer.Option(
        None,
        "-P",
        *PortOption.param_decls,
        help="Port to communicate with on the host.",
    ),
    protocol: Optional[str] = typer.Option(
        None,
        *ProtocolOption.param_decls,
        help="Protocol to use for the connection, for example `https`.",
    ),
    region: Optional[str] = typer.Option(
        None,
        "--region",
        "-R",
        help="Region name if not the default Snowflake deployment.",
    ),
    authenticator: Optional[str] = typer.Option(
        None,
        "-A",
        *AuthenticatorOption.param_decls,
        help="Chosen authenticator, if other than password-based. For the "
        "supported values, see the authenticator parameter in "
        "[Python Connector API]"
        "(/developer-guide/python-connector/python-connector-api#connect).",
    ),
    workload_identity_provider: Optional[str] = typer.Option(
        None,
        "-W",
        *WorkloadIdentityProviderOption.param_decls,
        help="Workload identity provider type",
    ),
    private_key_file: Optional[str] = typer.Option(
        None,
        "--private-key",
        "-k",
        *PrivateKeyPathOption.param_decls,
        help="Path to file containing private key",
    ),
    token_file_path: Optional[str] = typer.Option(
        None,
        "-t",
        *TokenFilePathOption.param_decls,
        help="Path to file with an OAuth token that should be used when connecting to Snowflake",
    ),
    secondary_roles: Optional[str] = typer.Option(
        None,
        *SecondaryRolesOption.param_decls,
        help=(
            "Secondary roles mode applied when the session starts. "
            "Supported values are `ALL` and `NONE`; pass `NONE` to run the "
            "session only with the primary role."
        ),
    ),
    server_session_keep_alive: Optional[bool] = typer.Option(
        None,
        "--server-session-keep-alive",
        help=(
            "Enable server-side session keep-alive to prevent the session from "
            "timing out during long operations."
        ),
    ),
    client_store_temporary_credential: Optional[bool] = typer.Option(
        None,
        *ClientStoreTemporaryCredentialOption.param_decls,
        help="Store the temporary credential.",
    ),
    set_as_default: bool = typer.Option(
        False,
        "--default",
        help="If provided the connection will be configured as default connection.",
    ),
    no_interactive: bool = NoInteractiveOption,
    **options,
) -> CommandResult:
    """Adds a connection to configuration file."""
    connection_options = {
        "connection_name": connection_name,
        "account": account,
        "user": user,
        "password": password,
        "role": role,
        "warehouse": warehouse,
        "database": database,
        "schema": schema,
        "host": host,
        "port": port,
        "protocol": protocol,
        "region": region,
        "authenticator": authenticator,
        "workload_identity_provider": workload_identity_provider,
        "private_key_file": private_key_file,
        "token_file_path": token_file_path,
        "secondary_roles": secondary_roles,
        "server_session_keep_alive": server_session_keep_alive,
        "client_store_temporary_credential": client_store_temporary_credential,
    }

    # Boolean options that should not be prompted interactively
    _non_interactive_options = {
        "server_session_keep_alive",
        "client_store_temporary_credential",
    }

    if not no_interactive:
        for option in connection_options:
            if option in _non_interactive_options:
                continue
            if connection_options[option] is None:
                connection_options[option] = typer.prompt(
                    f"Enter {option.replace('_', ' ')}",
                    default="",
                    value_proc=lambda x: None if not x else x,
                    hide_input=option == "password",
                    show_default=False,
                )
            if isinstance(connection_options[option], str):
                connection_options[option] = strip_if_value_present(
                    connection_options[option]
                )

    if (value := connection_options["port"]) is not None:
        connection_options["port"] = int(value)

    if (path := connection_options["private_key_file"]) is not None:
        if not Path(str(path)).exists():
            raise UsageError(f"Path {path} does not exist.")

    if (path := connection_options["token_file_path"]) is not None:
        if not Path(str(path)).exists():
            raise UsageError(f"Path {path} does not exist.")

    connection_name = str(connection_options["connection_name"])
    del connection_options["connection_name"]

    if connection_exists(connection_name):
        raise UsageError(f"Connection {connection_name} already exists")

    connections_file = add_connection_to_proper_file(
        connection_name,
        ConnectionConfig(**connection_options),
    )
    if set_as_default:
        set_config_value(path=["default_connection_name"], value=connection_name)

    return MessageResult(
        f"Wrote new connection {connection_name} to {connections_file}"
    )


@app.command(
    requires_connection=False,
    docs=CommandDocs(
        related=_connection_related(
            "add-connection",
            "list-connections",
            "test-connection",
        ),
        usage_notes=(plain_text("None."),),
        examples=(
            Example(
                description=plain_text(
                    "To remove a connection, execute a ",
                    code("snow connection remove"),
                    " command similar to the following:",
                ),
                command="snow connection remove bad_connection",
                output="Removed connection bad_connection from /Users/jdoe/.snowflake/config.toml.",
            ),
        ),
    ),
)
def remove(
    connection_name: str = typer.Argument(
        help="Name of the connection to remove.",
        show_default=False,
    ),
    **options,
):
    """Removes a connection from configuration file."""
    if not connection_exists(connection_name):
        raise UsageError(f"Connection {connection_name} does not exist.")

    is_default = get_default_connection_name() == connection_name
    if is_default:
        unset_config_value(path=["default_connection_name"])

    connections_file = remove_connection_from_proper_file(connection_name)

    return MessageResult(
        f"Removed connection {connection_name} from {connections_file}."
        f"{' It was the default connection, so default connection is now unset.' if is_default else ''}"
    )


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_connection_related(
            "add-connection",
            "list-connections",
            "set-default-connection",
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow connection test"),
                " command tests the connection in your default ",
                code("config.toml"),
                " file. For more information, see ",
                link("/developer-guide/snowflake-cli/connecting/connect"),
                ".",
            ),
            plain_text(
                "If your account requires multi-factor authentication (MFA), this command prompts you to approve the login, and so does every subsequent ",
                code("snow"),
                " command that opens a new connection. To approve once and reuse the cached token, enable ",
                link("#label-" + "snow" + "cli" + "-mfa-caching", "MFA caching"),
                ". On Linux, caching also requires secure credential storage. To supply a passcode directly instead of using the push mechanism, use the ",
                code("--mfa-passcode"),
                " option.",
            ),
        ),
        examples=(
            Example(
                description=plain_text(
                    "To test particular connection you can run the following command:"
                ),
                command="$ snow connection test --connection conn2",
                output=(
                    "+---------------------------------+\n"
                    "| key             | value         |\n"
                    "|-----------------+---------------|\n"
                    "| Connection name | conn2         |\n"
                    "| Status          | OK            |\n"
                    "| Account         | foo           |\n"
                    "| User            | jdoe          |\n"
                    "| Role            | ACCOUNTADMIN  |\n"
                    "| Database        | not set       |\n"
                    "| Warehouse       | XSMALL        |\n"
                    "+---------------------------------+"
                ),
            ),
        ),
    ),
)
def test(
    print_diag: bool = typer.Option(
        False,
        "--print-diag",
        help=(
            "Print the full per-endpoint diagnostic to stdout. "
            "Without this flag, `--enable-diag` writes that diagnostic only "
            "to the report file."
        ),
    ),
    **options,
) -> CommandResult:
    """
    Tests the connection to Snowflake.
    """

    # Test connection
    cli_context = get_cli_context()
    conn_ctx = cli_context.connection_context
    metrics = cli_context.metrics

    # The connector's `enable_diag=True` runs ConnectionDiagnostic during
    # connect() — a silent multi-second probe of every endpoint. Only surface
    # a heads-up when the user also asked for stdout (`--print-diag`);
    # `--enable-diag` alone must keep the previous stdout contract.
    if conn_ctx.enable_diag and print_diag:
        cli_console.message("Running connector connectivity probe...")

    with metrics.span("cmd.connection.test.validate"):
        conn = cli_context.connection

        # Test session attributes
        om = ObjectManager()
        try:
            # "use database" operation changes schema to default "public",
            # so to test schema set up by user we need to copy it here:
            schema = conn.schema

            if conn.role:
                with metrics.span("cmd.connection.test.validate.role"):
                    om.use(object_type=ObjectType.ROLE, name=f'"{conn.role}"')
            if conn.database:
                with metrics.span("cmd.connection.test.validate.database"):
                    om.use(object_type=ObjectType.DATABASE, name=f'"{conn.database}"')
            if schema:
                with metrics.span("cmd.connection.test.validate.schema"):
                    om.use(object_type=ObjectType.SCHEMA, name=f'"{schema}"')
            if conn.warehouse:
                with metrics.span("cmd.connection.test.validate.warehouse"):
                    om.use(object_type=ObjectType.WAREHOUSE, name=f'"{conn.warehouse}"')

        except ProgrammingError as err:
            raise CliError(str(err))

    result = {
        "Connection name": conn_ctx.connection_name,
        "Status": "OK",
        "Host": conn.host,
        "Account": conn.account,
        "User": conn.user,
        "Role": f"{conn.role or 'not set'}",
        "Database": f"{conn.database or 'not set'}",
        "Warehouse": f"{conn.warehouse or 'not set'}",
    }

    if conn_ctx.enable_diag:
        result["Diag Report Location"] = os.path.join(
            conn_ctx.diag_log_path, DIAG_REPORT_FILENAME
        )

    if conn_ctx.enable_diag or print_diag:
        return _connection_test_with_diag(
            conn, conn_ctx, result, print_to_stdout=print_diag
        )

    return ObjectResult(result)


def _noop(_arg) -> None:
    return None


def _connection_test_with_diag(
    conn,
    conn_ctx,
    connection_summary: dict,
    print_to_stdout: bool = False,
) -> CommandResult:
    """Run the SnowCD-style per-endpoint diagnostic.

    `--enable-diag` always appends the full report to
    `SnowflakeConnectionTestReport.txt`. Stdout stays the pre-existing
    connection-summary object unless `--print-diag` is also set.

    With `--print-diag`, TABLE streams progress lines then a per-endpoint
    table, a network-policy block, and a `Results: ...` summary. JSON nests
    the diagnostic under `Diagnostic`; CSV gets flat scalar columns only.
    Intermediate messages are force-muted for JSON/CSV by the global
    context, so they are safe to emit whenever `print_to_stdout` is true.
    """
    metrics = get_cli_context().metrics
    if print_to_stdout:
        cli_console.message("Fetching allowlist from Snowflake...")

    with metrics.span("cmd.connection.test.process"):
        report = run_diagnostic(
            conn=conn,
            allowlist_path=conn_ctx.diag_allowlist_path,
            on_start=(
                (
                    lambda n: cli_console.message(
                        f"Discovered {n} endpoint(s). Running diagnostics..."
                    )
                )
                if print_to_stdout
                else _noop
            ),
            on_skip=(
                (
                    lambda n: cli_console.message(
                        f"Skipping {n} non-resolvable pattern(s)."
                    )
                )
                if print_to_stdout
                else _noop
            ),
            on_check=(
                (lambda c: cli_console.message(status_line(c)))
                if print_to_stdout
                else _noop
            ),
        )

    if print_to_stdout:
        cli_console.message("Inspecting network policies...")
    with metrics.span("cmd.connection.test.fetch"):
        policy = collect_network_policy(conn, user=conn.user)

        if conn_ctx.enable_diag and conn_ctx.diag_log_path:
            try:
                append_diagnostic_report(conn_ctx.diag_log_path, report, policy)
            except OSError as exc:
                raise CliError(
                    f"Could not append diagnostic report to {conn_ctx.diag_log_path}: {exc}"
                ) from exc

    if not print_to_stdout:
        return ObjectResult(connection_summary)

    output_format = get_cli_context().output_format
    if output_format.is_json:
        connection_summary["Diagnostic"] = report.to_dict(policy)
        return ObjectResult(connection_summary)
    if output_format == OutputFormat.CSV:
        connection_summary.update(report.csv_summary(policy))
        return ObjectResult(connection_summary)

    return _diagnostic_table_results(connection_summary, report, policy)


def _diagnostic_table_results(
    connection_summary: dict,
    report: DiagnosticReport,
    policy: NetworkPolicySnapshot,
) -> CommandResult:
    """Assemble the TABLE-format output: summary, per-endpoint rows, policy block, totals.

    Sanitization lives on the dataclasses (`to_row` / `to_summary`) so TABLE
    and JSON/CSV cannot diverge again.
    """
    results = MultipleResults()
    results.add(ObjectResult(connection_summary))

    tested_rows = [c.to_row() for c in report.checks if c.status != "Skipped"]
    if tested_rows:
        results.add(CollectionResult(tested_rows))

    if policy.has_policy():
        results.add(ObjectResult(policy.to_summary()))
        if policy.rules:
            results.add(CollectionResult([r.to_row() for r in policy.rules]))
    elif policy.current_ip:
        results.add(
            MessageResult(
                "No network policy in effect "
                f"(current IP: {policy.to_summary()['Current IP']})."
            )
        )
    results.add(MessageResult(report.summary_line()))
    return results


@app.command(
    requires_connection=False,
    docs=CommandDocs(
        related=_connection_related(
            "add-connection",
            "list-connections",
            "test-connection",
        ),
        usage_notes=(
            plain_text(
                "This command lets you change the default connection from the command line instead of changing the value of ",
                code("default_connection_name"),
                " in the ",
                code("config.toml"),
                " file each time. Using this command can simplify changing between multiple connections.",
            ),
        ),
        examples=(
            Example(
                command='snow connection set-default "my_test_connection"',
                output="Default connection set to: my_test_connection",
            ),
        ),
    ),
)
def set_default(
    name: str = typer.Argument(
        help="Name of the connection, as defined in your `config.toml` file",
        show_default=False,
    ),
    **options,
):
    """Changes default connection to provided value."""
    get_connection_dict(connection_name=name)
    set_config_value(path=["default_connection_name"], value=name)
    return MessageResult(f"Default connection set to: {name}")


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_connection_related(
            "add-connection",
            "list-connections",
            "set-default-connection",
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow connection generate-jwt"),
                " command generates a JWT (JSON Web Token) that you can use for key-pair authentication when connecting to Snowflake. You can use the token to connect to Snowflake from any Snowflake application, such as the SQL REST API or the Snowflake REST APIs.",
            ),
            plain_text(
                "The command prompts you for a private key passphrase to complete the connection. You can avoid the prompt by providing the passphrase in the ",
                code("PRIVATE_KEY_PASSPHRASE"),
                " environment variable.",
            ),
        ),
        examples=(
            Example(
                description=plain_text(
                    "This example generates a token for account ",
                    code("TEST"),
                    " and user ",
                    code("JDOE"),
                    ", using the private key from ",
                    code("rsa_key.p8"),
                    ":",
                ),
                command="snow connection generate-jwt --user JDOE --account TEST --private-key-file=rsa_key.p8",
            ),
        ),
    ),
)
def generate_jwt(
    **options,
) -> CommandResult:
    """Generate a JWT token, which will be printed out and displayed.."""
    connection_details = get_cli_context().connection_context.update_from_config()

    msq_template = (
        "{} is not set in the connection context, but required for JWT generation."
    )
    if not connection_details.user:
        raise UsageError(msq_template.format("User"))
    if not connection_details.account:
        raise UsageError(msq_template.format("Account"))
    if not connection_details.private_key_file:
        raise UsageError(msq_template.format("Private key file"))

    # `PRIVATE_KEY_PASSPHRASE` env var takes precedence over the config-sourced
    # `private_key_passphrase` (populated from `private_key_file_pwd` or
    # `private_key_passphrase` in connections.toml) for back-compat.
    env_passphrase = os.getenv("PRIVATE_KEY_PASSPHRASE")
    passphrase = (
        env_passphrase
        if env_passphrase is not None
        else connection_details.private_key_passphrase
    )

    def _decrypt(passphrase: str | None):
        return connector.auth.get_token_from_private_key(
            user=connection_details.user,
            account=connection_details.account,
            privatekey_path=connection_details.private_key_file,
            key_password=passphrase,
        )

    try:
        if passphrase is None:
            try:
                token = _decrypt(passphrase=None)
                return MessageResult(token)
            except TypeError:
                passphrase = typer.prompt(
                    "Enter private key file password (press enter for empty)",
                    hide_input=True,
                    type=str,
                    default="",
                )
        token = _decrypt(passphrase=passphrase)
        return MessageResult(token)
    except (ValueError, TypeError) as err:
        raise ClickException(str(err))


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_connection_related("add-connection", "generate-jwt"),
        usage_notes=(
            plain_text(
                "The ",
                code("snow connection generate-workload-identity-token"),
                " command generates a workload identity token for the current execution environment. Use this token for workload identity authentication when connecting to Snowflake from a workload running in AWS, GCP, Azure, or any OIDC-compliant environment.",
            ),
            plain_text(
                "You can select the provider with the ",
                code("--workload-identity-provider"),
                " option, or let ",
                ref("sf-cli"),
                " resolve it from the active connection configuration.",
            ),
        ),
        examples=(
            Example(
                description=plain_text(
                    "Generate a workload identity token using the provider configured in the active connection:"
                ),
                command="snow connection generate-workload-identity-token",
            ),
            Example(
                description=plain_text(
                    "Generate a token for a specific provider, such as AWS:"
                ),
                command="snow connection generate-workload-identity-token --workload-identity-provider AWS",
            ),
        ),
    ),
)
def generate_workload_identity_token(
    **options,
) -> CommandResult:
    """Generate a workload identity token for authenticating to Snowflake via a Workload Identity Federation (WIF) provider (AWS, AZURE, GCP, or OIDC). The token is printed to stdout."""
    from snowflake.connector.wif_util import AttestationProvider, create_attestation

    connection_details = get_cli_context().connection_context.update_from_config()

    if not connection_details.workload_identity_provider:
        raise UsageError(
            "Workload identity provider is not set in the connection context, "
            "but required for workload identity token generation."
        )

    try:
        provider = AttestationProvider.from_string(
            connection_details.workload_identity_provider
        )

        token = None
        if provider == AttestationProvider.OIDC:
            if connection_details.token:
                token = connection_details.token
            elif connection_details.token_file_path:
                token = (
                    SecurePath(connection_details.token_file_path)
                    .read_text(file_size_limit_mb=DEFAULT_SIZE_LIMIT_MB)
                    .strip()
                )
            else:
                raise UsageError(
                    "OIDC provider requires a token. "
                    "Set --token-file-path or configure 'token' in the connection."
                )

        attestation = create_attestation(provider=provider, token=token)
        return MessageResult(attestation.credential)
    except (UsageError, ClickException):
        raise
    except (ValueError, TypeError, ProgrammingError) as err:
        raise ClickException(str(err))
