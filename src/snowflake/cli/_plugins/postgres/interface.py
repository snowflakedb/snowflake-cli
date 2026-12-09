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

from abc import abstractmethod
from enum import IntEnum
from typing import Optional

from snowflake.cli.api.commands.command_docs import (
    CommandDocs,
    Example,
    bullet,
    bullet_list,
    code,
    link,
    plain_text,
)
from snowflake.cli.api.commands.flags import SecretTypeParser
from snowflake.cli.api.output.types import CommandResult
from snowflake.cli.api.plugins.command.interface import (
    CommandDef,
    CommandGroupSpec,
    CommandHandler,
    ParamDef,
    ParamKind,
)
from snowflake.cli.api.secret import SecretType


class PostgresConnectionErrorCode(IntEnum):
    """Code identifying the failed check of `snow postgres test-connection`.

    This is not the process exit code. A failed check raises
    `CliConnectionError`, so the command exits with 1, or with 3 under
    `--enhanced-exit-codes`. The code starts the error message (for example
    `5411: ...`) and is reported in the `code` column of the result. The 54
    prefix is for Postgres and 10 for this command.
    """

    SUCCESS = 0
    DNS_RESOLUTION_FAILED = 5410
    TCP_TIMEOUT = 5411
    TCP_REFUSED = 5412
    TLS_HANDSHAKE_FAILED = 5413
    AUTHENTICATION_FAILED = 5414


_RELATED = (
    link("/developer-guide/snowflake-cli/index"),
    link(
        "/developer-guide/snowflake-cli/command-reference/overview",
        "Snowflake CLI command reference",
    ),
)

TEST_CONNECTION_DOCS = CommandDocs(
    related=_RELATED,
    usage_notes=(
        plain_text(
            "Tests network connectivity from this machine to a Snowflake Postgres "
            "instance. The result has one row per check with the columns "
            "check, status (PASS, FAIL, or SKIP), code, and detail. The code "
            "is 0 for PASS and SKIP, and the failure code below for FAIL."
        ),
        plain_text(
            "The instance is identified by an optional URL argument, which may be "
            "fully qualified (postgres://user:password@host:5432/database) or "
            "partial (for example just a host name). Anything the URL leaves out "
            "can be given with ",
            code("--pg-host"),
            ", ",
            code("--pg-port"),
            ", ",
            code("--pg-database"),
            ", ",
            code("--pg-username"),
            " and ",
            code("--pg-password"),
            ". When both are given, the option wins over the URL. A host is "
            "required, and the port defaults to 5432.",
        ),
        plain_text(
            "Alternatively, give ",
            code("--instance-name"),
            " to look up the host with DESCRIBE POSTGRES INSTANCE over a "
            "Snowflake connection, instead of copying the URL. The Snowflake "
            "connection uses the standard connection options, such as ",
            code("--connection"),
            " and ",
            code("--temporary-connection"),
            ", and is opened only for this lookup. The port and database still "
            "default to 5432 and postgres, and can be overridden with ",
            code("--pg-port"),
            " and ",
            code("--pg-database"),
            ". Credentials for the authentication check are still given with ",
            code("--pg-username"),
            " and ",
            code("--pg-password"),
            ". ",
            code("--instance-name"),
            " cannot be combined with a URL argument or ",
            code("--pg-host"),
            ". The lookup needs OPERATE or OWNERSHIP on the instance.",
        ),
        plain_text("Checks run in order and stop at the first failure:"),
        bullet_list(
            bullet("DNS resolution of the host."),
            bullet("TCP reachability of the host and port."),
            bullet("TLS handshake."),
            bullet(
                "Authenticated login, only when both a user name and a "
                "password are supplied, in the URL or as options."
            ),
        ),
        plain_text(
            "When a check fails, the command prints the result, then fails with "
            "a connection error whose message starts with the failure code: "
            "5410 DNS resolution, 5411 TCP timeout, 5412 TCP connection refused, "
            "5413 TLS handshake, 5414 authentication. The command exits with 1, "
            "or with 3 when ",
            code("--enhanced-exit-codes"),
            " is set, and with 0 when every check passed.",
        ),
        plain_text(
            "Standard output carries the result table, one row per check, and is "
            "the place to look for which check failed. Standard error carries the "
            "single-line error that starts with the failure code. Scripts should "
            "read the exit code and the code column rather than the error text. "
            "The login check needs the psql client on PATH. Without it, the login "
            "row shows SKIP and a warning is printed.",
        ),
    ),
    examples=(
        Example(
            description=plain_text("Test connectivity using a host name:"),
            command="snow postgres test-connection abc123.postgres.snowflake.app",
        ),
        Example(
            description=plain_text("Test connectivity and login using a full URL:"),
            command="snow postgres test-connection postgres://snowflake_admin:...@abc123.postgres.snowflake.app:5432/postgres",
        ),
        Example(
            description=plain_text(
                "Look up the host from the instance name and test login:"
            ),
            command="snow postgres test-connection --instance-name my_instance --connection my_snowflake --pg-username snowflake_admin --pg-password ...",
        ),
        Example(
            description=plain_text("Supply each part as a separate option:"),
            command="snow postgres test-connection --pg-host abc123.postgres.snowflake.app --pg-port 5432 --pg-database postgres --pg-username snowflake_admin --pg-password ...",
        ),
        Example(
            description=plain_text(
                "A failed check prints the result table on standard output, then "
                "the error on standard error. The check stops the run. Here the "
                "TCP connection was refused:"
            ),
            command="snow postgres test-connection localhost --pg-port 1",
            output=(
                "+--------------------------------------------------------------+\n"
                "| check | status | code | detail                               |\n"
                "|-------+--------+------+--------------------------------------|\n"
                "| dns   | PASS   | 0    | Resolved localhost to ::1, 127.0.0.1 |\n"
                "| tcp   | FAIL   | 5412 | Connection refused on port 1         |\n"
                "+--------------------------------------------------------------+\n"
                "\n"
                "╭─ Error ──────────────────────────────────────────────────────────────╮\n"
                "│ 5412: tcp check failed. Connection refused on port 1. Check that the │\n"
                "│ instance is running and the port is correct.                         │\n"
                "╰──────────────────────────────────────────────────────────────────────╯"
            ),
        ),
        Example(
            description=plain_text(
                "A host that is reachable but does not speak the Postgres protocol "
                "fails the TLS check:"
            ),
            command="snow postgres test-connection example.com --pg-port 443 --timeout 5",
            output=(
                "+-------------------------------------------------------------------------------+\n"
                "| check | status | code | detail                                                |\n"
                "|-------+--------+------+-------------------------------------------------------|\n"
                "| dns   | PASS   | 0    | Resolved example.com to 104.20.23.154, 172.66.147.243 |\n"
                "| tcp   | PASS   | 0    | Connected to 104.20.23.154:443 in 5 ms                |\n"
                "| tls   | FAIL   | 5413 | The server did not answer the Postgres SSLRequest     |\n"
                "+-------------------------------------------------------------------------------+\n"
                "\n"
                "5413: tls check failed. The server did not answer the Postgres SSLRequest. "
                "A proxy or firewall may be blocking or intercepting TLS on this port."
            ),
        ),
    ),
)

POSTGRES_SPEC = CommandGroupSpec(
    name="postgres",
    help="Manages Snowflake Postgres instances.",
    parent_path=(),
    commands=(
        CommandDef(
            name="test-connection",
            help="Tests network connectivity to a Snowflake Postgres instance.",
            handler_method="test_connection",
            # Adds the standard Snowflake connection options for --instance-name.
            # The connection is opened lazily, so a URL-only run never connects.
            # Postgres options use the --pg- prefix to avoid clashing with them.
            requires_connection=True,
            params=(
                ParamDef(
                    name="url",
                    type=Optional[SecretType],
                    kind=ParamKind.ARGUMENT,
                    help="Full or partial URL, for example postgres://user:password@host:5432/database or just a host name. Options override URL parts.",
                    default=None,
                    show_default=False,
                    click_type=SecretTypeParser(),
                ),
                ParamDef(
                    name="instance_name",
                    type=Optional[str],
                    kind=ParamKind.OPTION,
                    cli_names=("--instance-name",),
                    help="Name of the Snowflake Postgres instance. Looks up the host over the Snowflake connection. Cannot be combined with a URL or --pg-host.",
                    default=None,
                ),
                ParamDef(
                    name="pg_host",
                    type=Optional[str],
                    kind=ParamKind.OPTION,
                    cli_names=("--pg-host",),
                    help="Host name of the Postgres instance. Required unless given in the URL or looked up with --instance-name.",
                    default=None,
                ),
                ParamDef(
                    name="pg_port",
                    type=Optional[int],
                    kind=ParamKind.OPTION,
                    cli_names=("--pg-port",),
                    help="Port of the Postgres instance. Defaults to 5432.",
                    default=None,
                    show_default=False,
                ),
                ParamDef(
                    name="pg_database",
                    type=Optional[str],
                    kind=ParamKind.OPTION,
                    cli_names=("--pg-database",),
                    help="Database for the authentication check. Defaults to postgres.",
                    default=None,
                    show_default=False,
                ),
                ParamDef(
                    name="pg_username",
                    type=Optional[str],
                    kind=ParamKind.OPTION,
                    cli_names=("--pg-username",),
                    help="User name for the authentication check. The check is skipped without a user name and password.",
                    default=None,
                ),
                ParamDef(
                    name="pg_password",
                    type=Optional[SecretType],
                    kind=ParamKind.OPTION,
                    cli_names=("--pg-password",),
                    help="Password for the authentication check. The check is skipped without a user name and password.",
                    default=None,
                    show_default=False,
                    click_type=SecretTypeParser(),
                ),
                ParamDef(
                    name="timeout",
                    type=int,
                    kind=ParamKind.OPTION,
                    cli_names=("--timeout",),
                    help="Timeout in seconds for each check.",
                    default=10,
                ),
            ),
            output_type="CollectionResult",
            docs=TEST_CONNECTION_DOCS,
        ),
    ),
)


class PostgresHandler(CommandHandler):
    @abstractmethod
    def test_connection(
        self,
        url: Optional[SecretType],
        instance_name: Optional[str],
        pg_host: Optional[str],
        pg_port: Optional[int],
        pg_database: Optional[str],
        pg_username: Optional[str],
        pg_password: Optional[SecretType],
        timeout: int,
    ) -> CommandResult:
        ...
