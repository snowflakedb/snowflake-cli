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

import shutil
import socket
import ssl
import stat
import subprocess
import threading
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

import pytest
from snowflake.cli._plugins.postgres import checks
from snowflake.cli._plugins.postgres.interface import PostgresConnectionErrorCode
from snowflake.cli.api.constants import IS_WINDOWS


@contextmanager
def _server(handler):
    """Run ``handler(conn)`` for each connection on a local port."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    stop = threading.Event()

    def serve():
        listener.settimeout(0.2)
        while not stop.is_set():
            try:
                conn, _ = listener.accept()
            except (socket.timeout, OSError):
                continue
            try:
                handler(conn)
            except OSError:
                pass
            finally:
                conn.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield listener.getsockname()[1]
    finally:
        stop.set()
        thread.join()
        listener.close()


def _infos(port):
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))]


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_dns_pass_for_localhost():
    result, infos = checks.check_dns("localhost", 5432, 5)
    assert (result.check, result.status, result.code) == ("dns", checks.PASS, 0)
    assert infos


def test_dns_failure_uses_dns_code():
    with mock.patch.object(
        checks.socket, "getaddrinfo", side_effect=socket.gaierror(8, "no such host")
    ):
        result, infos = checks.check_dns("nope.invalid", 5432, 5)
    assert result.status == checks.FAIL
    assert result.code == PostgresConnectionErrorCode.DNS_RESOLUTION_FAILED
    assert "no such host" in result.detail
    assert infos == []


def test_dns_timeout_uses_dns_code():
    release = threading.Event()
    with mock.patch.object(
        checks.socket, "getaddrinfo", side_effect=lambda *a, **k: release.wait(5)
    ):
        result, _ = checks.check_dns("slow.example.com", 5432, 0.1)
    release.set()
    assert result.code == PostgresConnectionErrorCode.DNS_RESOLUTION_FAILED
    assert "no answer" in result.detail


def test_tcp_pass():
    with _server(lambda conn: None) as port:
        result = checks.check_tcp(_infos(port), port, 5)
    assert result.status == checks.PASS
    assert f"127.0.0.1:{port}" in result.detail


def test_tcp_refused():
    port = _free_port()
    result = checks.check_tcp(_infos(port), port, 5)
    assert result.status == checks.FAIL
    assert result.code == PostgresConnectionErrorCode.TCP_REFUSED


def test_tcp_timeout():
    with mock.patch.object(checks, "_connect", side_effect=TimeoutError("timed out")):
        result = checks.check_tcp(_infos(5432), 5432, 2)
    assert result.code == PostgresConnectionErrorCode.TCP_TIMEOUT
    assert "Timed out" in result.detail


def test_tcp_other_os_error_uses_timeout_code():
    with mock.patch.object(
        checks, "_connect", side_effect=OSError(65, "No route to host")
    ):
        result = checks.check_tcp(_infos(5432), 5432, 2)
    assert result.code == PostgresConnectionErrorCode.TCP_TIMEOUT
    assert "No route to host" in result.detail


def test_tcp_tries_next_address():
    good = _infos(1)[0]
    with _server(lambda conn: None) as port:
        result = checks.check_tcp([good, _infos(port)[0]], port, 5)
    assert result.status == checks.PASS


def test_tls_rejects_server_answering_n():
    with _server(lambda conn: (conn.recv(8), conn.sendall(b"N"))) as port:
        result = checks.check_tls("localhost", _infos(port)[0], 5)
    assert result.code == PostgresConnectionErrorCode.TLS_HANDSHAKE_FAILED
    assert "does not offer TLS" in result.detail


def test_tls_rejects_server_that_does_not_answer():
    with _server(lambda conn: conn.recv(8)) as port:
        result = checks.check_tls("localhost", _infos(port)[0], 5)
    assert result.code == PostgresConnectionErrorCode.TLS_HANDSHAKE_FAILED
    assert "did not answer" in result.detail


def test_tls_sends_postgres_ssl_request():
    received = []
    with _server(
        lambda conn: (received.append(conn.recv(8)), conn.sendall(b"N"))
    ) as port:
        checks.check_tls("localhost", _infos(port)[0], 5)
    assert received == [bytes.fromhex("0000000804d2162f")]


@pytest.mark.skipif(shutil.which("openssl") is None, reason="openssl is not installed")
def test_tls_handshake_passes_with_self_signed_certificate(tmp_path):
    key, cert = tmp_path / "key.pem", tmp_path / "cert.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
        ],
        check=True,
        capture_output=True,
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)

    def handler(conn):
        conn.recv(8)
        conn.sendall(b"S")
        with context.wrap_socket(conn, server_side=True):
            pass

    with _server(handler) as port:
        result = checks.check_tls("localhost", _infos(port)[0], 5)
    assert result.status == checks.PASS, result.detail
    assert "TLSv1" in result.detail


def _fake_psql(tmp_path: Path, exit_code: int, stderr: str = "") -> Path:
    script = tmp_path / "psql"
    script.write_text(
        "#!/bin/sh\n"
        f'printf "%s\\n" "$@" > "{tmp_path}/args"\n'
        f'env > "{tmp_path}/env"\n'
        f'echo "{stderr}" >&2\n'
        f"exit {exit_code}\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return script


needs_posix_shell = pytest.mark.skipif(IS_WINDOWS, reason="fake psql is a shell script")


@needs_posix_shell
def test_login_pass_keeps_secrets_off_the_command_line(tmp_path):
    psql = _fake_psql(tmp_path, 0)
    result = checks.check_login(
        str(psql), "h.example.com", 5433, "mydb", "admin", "s3cret", 5
    )
    assert result.status == checks.PASS
    assert "admin" in result.detail and "mydb" in result.detail

    args = (tmp_path / "args").read_text()
    assert "s3cret" not in args and "h.example.com" not in args and "admin" not in args
    env = dict(
        line.split("=", 1)
        for line in (tmp_path / "env").read_text().splitlines()
        if "=" in line
    )
    assert env["PGPASSWORD"] == "s3cret"
    assert (env["PGHOST"], env["PGPORT"], env["PGDATABASE"], env["PGUSER"]) == (
        "h.example.com",
        "5433",
        "mydb",
        "admin",
    )
    assert env["PGSSLMODE"] == "require"


@needs_posix_shell
def test_login_failure_uses_auth_code_and_redacts_password(tmp_path):
    psql = _fake_psql(tmp_path, 2, "FATAL: password authentication failed (s3cret)")
    result = checks.check_login(str(psql), "h", 5432, "postgres", "admin", "s3cret", 5)
    assert result.code == PostgresConnectionErrorCode.AUTHENTICATION_FAILED
    assert "s3cret" not in result.detail
    assert "password authentication failed" in result.detail


@needs_posix_shell
def test_login_detail_is_truncated(tmp_path):
    psql = _fake_psql(tmp_path, 2, "x" * 2000)
    result = checks.check_login(str(psql), "h", 5432, "postgres", "admin", "pw", 5)
    assert len(result.detail) <= 300


def test_login_timeout():
    with mock.patch.object(
        checks.subprocess, "run", side_effect=subprocess.TimeoutExpired("psql", 1)
    ):
        result = checks.check_login("psql", "h", 5432, "postgres", "admin", "pw", 1)
    assert result.code == PostgresConnectionErrorCode.AUTHENTICATION_FAILED
    assert "did not finish" in result.detail


def test_login_psql_cannot_be_executed():
    result = checks.check_login(
        "/nonexistent/psql", "h", 5432, "postgres", "admin", "pw", 1
    )
    assert result.code == PostgresConnectionErrorCode.AUTHENTICATION_FAILED


def test_skip_row_has_code_zero():
    assert checks.skip("login", "why").as_row() == {
        "check": "login",
        "status": "SKIP",
        "code": 0,
        "detail": "why",
    }
