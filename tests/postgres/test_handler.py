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

import json
import socket
from unittest import mock

import pytest
from snowflake.cli._plugins.postgres import checks
from snowflake.cli._plugins.postgres.handler import PostgresHandlerImpl
from snowflake.cli._plugins.postgres.interface import POSTGRES_SPEC
from snowflake.cli.api.plugins.command.testing import (
    assert_builds_valid_spec,
    assert_handler_satisfies,
)

HANDLER = "snowflake.cli._plugins.postgres.handler"
INFOS = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.0.0.1", 5432))]


def _pass(name):
    return checks.CheckResult(name, checks.PASS, 0, f"{name} ok")


def _fail(name, code):
    return checks.CheckResult(name, checks.FAIL, code, f"{name} broke")


@pytest.fixture
def check_mocks():
    with mock.patch(f"{HANDLER}.checks.check_dns") as dns, mock.patch(
        f"{HANDLER}.checks.check_tcp"
    ) as tcp, mock.patch(f"{HANDLER}.checks.check_tls") as tls, mock.patch(
        f"{HANDLER}.checks.check_login"
    ) as login, mock.patch(
        f"{HANDLER}.shutil.which"
    ) as which:
        dns.return_value = (_pass("dns"), INFOS)
        tcp.return_value = _pass("tcp")
        tls.return_value = _pass("tls")
        login.return_value = _pass("login")
        which.return_value = "/usr/bin/psql"
        yield mock.Mock(dns=dns, tcp=tcp, tls=tls, login=login, which=which)


def _invoke(runner, *args):
    return runner.invoke(["postgres", "test-connection", *args, "--format", "json"])


def test_handler_matches_interface():
    assert_handler_satisfies(POSTGRES_SPEC, PostgresHandlerImpl())
    assert_builds_valid_spec(POSTGRES_SPEC, PostgresHandlerImpl())


def test_all_checks_pass_with_credentials(runner, check_mocks):
    result = _invoke(
        runner, "db.example.com", "--pg-username", "u", "--pg-password", "p"
    )
    assert result.exit_code == 0, result.output
    rows = json.loads(result.output)
    assert [(r["check"], r["status"], r["code"]) for r in rows] == [
        ("dns", "PASS", 0),
        ("tcp", "PASS", 0),
        ("tls", "PASS", 0),
        ("login", "PASS", 0),
    ]
    check_mocks.login.assert_called_once_with(
        "/usr/bin/psql", "db.example.com", 5432, "postgres", "u", "p", 10.0
    )


def test_login_is_skipped_without_credentials(runner, check_mocks):
    result = _invoke(runner, "db.example.com", "--pg-username", "u")
    assert result.exit_code == 0, result.output
    rows = json.loads(result.output)
    assert rows[-1]["check"] == "login" and rows[-1]["status"] == "SKIP"
    assert rows[-1]["code"] == 0
    check_mocks.login.assert_not_called()


def test_login_is_skipped_with_warning_when_psql_missing(runner, check_mocks):
    check_mocks.which.return_value = None
    result = runner.invoke(
        [
            "postgres",
            "test-connection",
            "db.example.com",
            "--pg-username",
            "u",
            "--pg-password",
            "p",
            "--format",
            "json",
        ]
    )
    assert result.exit_code == 0, result.output
    rows = json.loads(result.output)
    assert rows[-1]["status"] == "SKIP"
    assert "psql not found" in rows[-1]["detail"]
    check_mocks.login.assert_not_called()


def test_url_parts_reach_the_checks_and_options_override(runner, check_mocks):
    result = _invoke(
        runner,
        "postgres://u:p@urlhost:1111/urldb",
        "--pg-host",
        "opthost",
        "--pg-port",
        "2222",
    )
    assert result.exit_code == 0, result.output
    check_mocks.dns.assert_called_once_with("opthost", 2222, 10.0)
    check_mocks.login.assert_called_once_with(
        "/usr/bin/psql", "opthost", 2222, "urldb", "u", "p", 10.0
    )


@pytest.mark.parametrize(
    "failing, code, expected_stops_after",
    [
        ("dns", 5410, ["dns"]),
        ("tcp", 5411, ["dns", "tcp"]),
        ("tcp", 5412, ["dns", "tcp"]),
        ("tls", 5413, ["dns", "tcp", "tls"]),
        ("login", 5414, ["dns", "tcp", "tls", "login"]),
    ],
)
def test_failure_prints_rows_then_fails_with_code(
    runner, check_mocks, failing, code, expected_stops_after
):
    if failing == "dns":
        check_mocks.dns.return_value = (_fail("dns", code), [])
    else:
        getattr(check_mocks, failing).return_value = _fail(failing, code)

    result = _invoke(
        runner, "db.example.com", "--pg-username", "u", "--pg-password", "p"
    )

    assert result.exit_code == 1
    assert f"{code}: {failing} check failed" in result.output
    printed = json.loads(result.output[: result.output.index("]") + 1])
    assert [r["check"] for r in printed] == expected_stops_after
    assert printed[-1]["status"] == "FAIL" and printed[-1]["code"] == code


def test_failure_uses_connection_exit_code_when_enhanced(runner, check_mocks):
    check_mocks.tcp.return_value = _fail("tcp", 5412)
    result = runner.invoke(
        [
            "postgres",
            "test-connection",
            "h",
            "--enhanced-exit-codes",
            "--format",
            "json",
        ]
    )
    assert result.exit_code == 3


def test_later_checks_do_not_run_after_a_failure(runner, check_mocks):
    check_mocks.tcp.return_value = _fail("tcp", 5411)
    _invoke(runner, "h")
    check_mocks.tls.assert_not_called()
    check_mocks.login.assert_not_called()


def test_tls_uses_the_first_resolved_address(runner, check_mocks):
    _invoke(runner, "h")
    check_mocks.tls.assert_called_once_with("h", INFOS[0], 10.0)


def test_password_is_never_printed(runner, check_mocks):
    check_mocks.login.return_value = _fail("login", 5414)
    result = _invoke(runner, "postgres://u:hunter2@h/db")
    assert "hunter2" not in result.output


def test_host_is_required(runner, check_mocks):
    result = _invoke(runner)
    assert result.exit_code == 1
    assert "host is required" in result.output


def test_instance_name_conflicts_with_url_and_host(runner, check_mocks):
    for extra in (["h"], ["--pg-host", "h"]):
        result = _invoke(runner, "--instance-name", "i", *extra)
        assert result.exit_code != 0
        assert "incompatible" in result.output


@pytest.mark.parametrize("value", ["0", "-1"])
def test_timeout_must_be_positive(runner, check_mocks, value):
    result = _invoke(runner, "h", "--timeout", value)
    assert result.exit_code == 1
    assert "--timeout" in result.output


def test_instance_name_looks_up_host(runner, check_mocks, mock_cursor):
    cursor = mock_cursor(
        rows=[
            ("state", "READY"),
            ("host", "abc.postgres.snowflake.app"),
        ],
        columns=["PROPERTY", "VALUE"],
    )
    with mock.patch(
        "snowflake.cli._plugins.postgres.manager.PostgresManager.execute_query",
        return_value=cursor,
    ) as execute:
        result = _invoke(runner, "--instance-name", "my_instance")

    assert result.exit_code == 0, result.output
    execute.assert_called_once_with(
        "DESCRIBE POSTGRES INSTANCE IDENTIFIER('my_instance')"
    )
    check_mocks.dns.assert_called_once_with("abc.postgres.snowflake.app", 5432, 10.0)


def test_instance_name_with_host_column(runner, check_mocks, mock_cursor):
    cursor = mock_cursor(rows=[("h.example.com",)], columns=["HOST"])
    with mock.patch(
        "snowflake.cli._plugins.postgres.manager.PostgresManager.execute_query",
        return_value=cursor,
    ):
        result = _invoke(runner, "--instance-name", "i")
    assert result.exit_code == 0, result.output
    check_mocks.dns.assert_called_once_with("h.example.com", 5432, 10.0)


def test_instance_without_host_fails(runner, check_mocks, mock_cursor):
    cursor = mock_cursor(rows=[("state", "CREATING")], columns=["PROPERTY", "VALUE"])
    with mock.patch(
        "snowflake.cli._plugins.postgres.manager.PostgresManager.execute_query",
        return_value=cursor,
    ):
        result = _invoke(runner, "--instance-name", "i")
    assert result.exit_code == 1
    assert "Could not find a host" in result.output
    check_mocks.dns.assert_not_called()


def test_invalid_url_does_not_leak_password_in_debug_output(runner, check_mocks):
    password = "pa\uff20ss"
    result = runner.invoke(
        [
            "postgres",
            "test-connection",
            f"postgres://u:{password}@host/db",
            "--debug",
            "--format",
            "json",
        ]
    )
    assert result.exit_code != 0
    assert "The URL is not valid" in result.output
    assert password not in result.output
    assert "pa\\uff20ss" not in result.output
    assert "NFKC" not in result.output
