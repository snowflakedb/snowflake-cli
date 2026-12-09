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

"""Implementation behind the ``snow postgres`` command surface."""

from __future__ import annotations

import shutil
from typing import List, Optional

from snowflake.cli._app.printing import print_result
from snowflake.cli._plugins.postgres import checks
from snowflake.cli._plugins.postgres.interface import (
    PostgresConnectionErrorCode,
    PostgresHandler,
)
from snowflake.cli._plugins.postgres.manager import PostgresManager
from snowflake.cli._plugins.postgres.target import (
    PostgresTarget,
    UrlParts,
    build_target,
    parse_url,
)
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.exceptions import (
    CliArgumentError,
    CliConnectionError,
    IncompatibleParametersError,
)
from snowflake.cli.api.output.types import CollectionResult, CommandResult
from snowflake.cli.api.secret import SecretType

_FAILURE_HINTS = {
    PostgresConnectionErrorCode.DNS_RESOLUTION_FAILED: (
        "Check the host name, your DNS settings, and any VPN or PrivateLink setup."
    ),
    PostgresConnectionErrorCode.TCP_TIMEOUT: (
        "Check the network policy on the instance and any firewall between this "
        "machine and the host."
    ),
    PostgresConnectionErrorCode.TCP_REFUSED: (
        "Check that the instance is running and the port is correct."
    ),
    PostgresConnectionErrorCode.TLS_HANDSHAKE_FAILED: (
        "A proxy or firewall may be blocking or intercepting TLS on this port."
    ),
    PostgresConnectionErrorCode.AUTHENTICATION_FAILED: (
        "Check the user name, password, and database."
    ),
}


def _secret_value(secret: Optional[SecretType]) -> Optional[str]:
    return secret.value if secret else None


class PostgresHandlerImpl(PostgresHandler):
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
        if instance_name and url:
            raise IncompatibleParametersError(["--instance-name", "URL"])
        if instance_name and pg_host:
            raise IncompatibleParametersError(["--instance-name", "--pg-host"])
        if timeout < 1:
            raise CliArgumentError("--timeout must be at least 1 second.")

        url_parts = parse_url(_secret_value(url)) if url else UrlParts()
        if instance_name:
            pg_host = PostgresManager().describe_instance_host(instance_name)
        target = build_target(
            url_parts,
            pg_host,
            pg_port,
            pg_database,
            pg_username,
            _secret_value(pg_password),
        )

        psql_path = None
        if target.username and target.password:
            psql_path = shutil.which("psql")
            if psql_path is None:
                cli_console.warning(
                    "psql was not found on PATH, so the login check will be "
                    "skipped. Install a PostgreSQL client to enable it."
                )

        results = self._run_checks(target, psql_path, float(timeout))

        rows = CollectionResult(result.as_row() for result in results)
        failed = next((r for r in results if r.status == checks.FAIL), None)
        if failed is None:
            return rows

        print_result(rows)
        code = PostgresConnectionErrorCode(failed.code)
        raise CliConnectionError(
            f"{failed.code}: {failed.check} check failed. {failed.detail}. "
            f"{_FAILURE_HINTS[code]}"
        )

    @staticmethod
    def _run_checks(
        target: PostgresTarget, psql_path: Optional[str], timeout: float
    ) -> List[checks.CheckResult]:
        results: List[checks.CheckResult] = []

        dns, infos = checks.check_dns(target.host, target.port, timeout)
        results.append(dns)
        if dns.status == checks.FAIL:
            return results

        tcp = checks.check_tcp(infos, target.port, timeout)
        results.append(tcp)
        if tcp.status == checks.FAIL:
            return results

        tls = checks.check_tls(target.host, infos[0], timeout)
        results.append(tls)
        if tls.status == checks.FAIL:
            return results

        if not (target.username and target.password):
            results.append(
                checks.skip(
                    "login",
                    "Both a user name and a password are needed for the login check",
                )
            )
        elif psql_path is None:
            results.append(
                checks.skip(
                    "login",
                    "psql not found on PATH. Install a PostgreSQL client to "
                    "enable this check",
                )
            )
        else:
            results.append(
                checks.check_login(
                    psql_path,
                    target.host,
                    target.port,
                    target.database,
                    target.username,
                    target.password,
                    timeout,
                )
            )
        return results
