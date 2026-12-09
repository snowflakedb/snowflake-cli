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

"""Network checks behind ``snow postgres test-connection``.

Each check returns a ``CheckResult`` and never raises for an expected network
failure, so the handler decides how to report it.
"""

from __future__ import annotations

import logging
import os
import socket
import ssl
import struct
import subprocess
import threading
import time
from dataclasses import dataclass
from typing import List, Optional, Tuple

from snowflake.cli._plugins.postgres.interface import PostgresConnectionErrorCode
from snowflake.cli.api.sanitizers import sanitize_for_terminal

log = logging.getLogger(__name__)

PASS = "PASS"
FAIL = "FAIL"
SKIP = "SKIP"

# Postgres protocol: length 8, then the SSLRequest code 80877103.
_SSL_REQUEST = struct.pack("!II", 8, 80877103)
_MAX_DETAIL_CHARS = 300

AddrInfo = Tuple[int, int, int, str, tuple]


@dataclass(frozen=True)
class CheckResult:
    check: str
    status: str
    code: int
    detail: str

    def as_row(self) -> dict:
        return {
            "check": self.check,
            "status": self.status,
            "code": self.code,
            "detail": self.detail,
        }


def _ok(check: str, detail: str) -> CheckResult:
    return CheckResult(check, PASS, int(PostgresConnectionErrorCode.SUCCESS), detail)


def _fail(check: str, code: PostgresConnectionErrorCode, detail: str) -> CheckResult:
    return CheckResult(check, FAIL, int(code), detail)


def skip(check: str, detail: str) -> CheckResult:
    return CheckResult(check, SKIP, int(PostgresConnectionErrorCode.SUCCESS), detail)


def _elapsed_ms(start: float) -> int:
    return round((time.monotonic() - start) * 1000)


def _resolve(host: str, port: int, timeout: float) -> List[AddrInfo]:
    """getaddrinfo has no timeout, so run it in a daemon thread."""
    outcome: dict = {}

    def work() -> None:
        try:
            outcome["result"] = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        except OSError as err:
            outcome["error"] = err

    thread = threading.Thread(target=work, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        raise TimeoutError(f"no answer within {timeout:g} s")
    if "error" in outcome:
        raise outcome["error"]
    return outcome["result"]


def check_dns(
    host: str, port: int, timeout: float
) -> Tuple[CheckResult, List[AddrInfo]]:
    try:
        infos = _resolve(host, port, timeout)
    except OSError as err:
        reason = err.strerror or str(err)
        return (
            _fail("dns", PostgresConnectionErrorCode.DNS_RESOLUTION_FAILED, reason),
            [],
        )
    addresses = list(dict.fromkeys(info[4][0] for info in infos))
    return _ok("dns", f"Resolved {host} to {', '.join(addresses)}"), infos


def _connect(info: AddrInfo, timeout: float) -> socket.socket:
    family, socktype, proto, _, sockaddr = info
    sock = socket.socket(family, socktype, proto)
    try:
        sock.settimeout(timeout)
        sock.connect(sockaddr)
    except BaseException:
        sock.close()
        raise
    return sock


def check_tcp(infos: List[AddrInfo], port: int, timeout: float) -> CheckResult:
    last_error: Optional[OSError] = None
    for info in infos:
        start = time.monotonic()
        try:
            _connect(info, timeout).close()
        except OSError as err:
            last_error = err
            log.debug("TCP connect to %s failed: %s", info[4][0], err)
            continue
        return _ok(
            "tcp", f"Connected to {info[4][0]}:{port} in {_elapsed_ms(start)} ms"
        )

    if isinstance(last_error, ConnectionRefusedError):
        return _fail(
            "tcp",
            PostgresConnectionErrorCode.TCP_REFUSED,
            f"Connection refused on port {port}",
        )
    if isinstance(last_error, TimeoutError):
        reason = f"Timed out after {timeout:g} s on port {port}"
    else:
        reason = f"{last_error.strerror or last_error} on port {port}"  # type: ignore[union-attr]
    return _fail("tcp", PostgresConnectionErrorCode.TCP_TIMEOUT, reason)


def check_tls(host: str, info: AddrInfo, timeout: float) -> CheckResult:
    """Send an SSLRequest, then complete a TLS handshake.

    Certificate validation is off on purpose: this checks that the network path
    carries TLS, and Snowflake Postgres uses its own CA.
    """
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    try:
        sock = _connect(info, timeout)
        try:
            sock.sendall(_SSL_REQUEST)
            reply = sock.recv(1)
            if reply != b"S":
                reason = (
                    "The server answered the Postgres SSLRequest with N and does "
                    "not offer TLS"
                    if reply == b"N"
                    else "The server did not answer the Postgres SSLRequest"
                )
                return _fail(
                    "tls", PostgresConnectionErrorCode.TLS_HANDSHAKE_FAILED, reason
                )
            with context.wrap_socket(sock, server_hostname=host) as tls:
                cipher = tls.cipher()
                return _ok(
                    "tls",
                    f"{tls.version()}, cipher {cipher[0] if cipher else 'unknown'}",
                )
        finally:
            sock.close()
    except OSError as err:
        reason = getattr(err, "reason", None) or err.strerror or str(err)
        return _fail(
            "tls", PostgresConnectionErrorCode.TLS_HANDSHAKE_FAILED, str(reason)
        )


def _scrub(text: str, secret: str) -> str:
    if secret:
        text = text.replace(secret, "***")
    text = sanitize_for_terminal(text.strip()) or ""
    return text[:_MAX_DETAIL_CHARS]


def check_login(
    psql_path: str,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    timeout: float,
) -> CheckResult:
    """Log in with ``psql`` and run ``SELECT 1``.

    Connection details and the password go through the environment, never the
    command line, so they do not show up in the process list.
    """
    env = dict(os.environ)
    env.update(
        PGHOST=host,
        PGPORT=str(port),
        PGDATABASE=database,
        PGUSER=username,
        PGPASSWORD=password,
        PGSSLMODE="require",
        PGCONNECT_TIMEOUT=str(max(1, round(timeout))),
    )
    for inherited in ("PGSERVICE", "PGSERVICEFILE", "PGPASSFILE"):
        env.pop(inherited, None)

    start = time.monotonic()
    try:
        completed = subprocess.run(
            [
                psql_path,
                "--no-psqlrc",
                "--no-password",
                "--tuples-only",
                "-c",
                "SELECT 1",
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout + 5,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return _fail(
            "login",
            PostgresConnectionErrorCode.AUTHENTICATION_FAILED,
            f"psql did not finish within {timeout + 5:g} s",
        )
    except OSError as err:
        return _fail(
            "login",
            PostgresConnectionErrorCode.AUTHENTICATION_FAILED,
            _scrub(f"Could not run psql: {err}", password),
        )

    if completed.returncode == 0:
        return _ok(
            "login",
            f"Logged in as {username} to database {database} in {_elapsed_ms(start)} ms",
        )
    log.debug("psql exited with %s", completed.returncode)
    return _fail(
        "login",
        PostgresConnectionErrorCode.AUTHENTICATION_FAILED,
        _scrub(
            completed.stderr or f"psql exited with {completed.returncode}", password
        ),
    )
