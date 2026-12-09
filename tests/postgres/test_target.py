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

import pytest
from snowflake.cli._plugins.postgres.target import (
    UrlParts,
    build_target,
    parse_url,
)
from snowflake.cli.api.exceptions import CliArgumentError


def test_parse_full_url():
    parts = parse_url("postgres://admin:p%40ss@abc.example.com:6543/mydb")
    assert parts == UrlParts("abc.example.com", 6543, "mydb", "admin", "p@ss")


@pytest.mark.parametrize("scheme", ["postgres", "postgresql"])
def test_parse_accepts_both_schemes(scheme):
    assert parse_url(f"{scheme}://h").host == "h"


def test_parse_bare_host_and_host_port():
    assert parse_url("abc.example.com") == UrlParts(host="abc.example.com")
    assert parse_url("abc.example.com:5433").port == 5433


def test_parse_user_and_password_without_scheme():
    parts = parse_url("admin:secret@abc.example.com")
    assert (parts.username, parts.password, parts.host) == (
        "admin",
        "secret",
        "abc.example.com",
    )


def test_parse_ipv6_host():
    assert parse_url("postgres://[::1]:5432/db").host == "::1"


@pytest.mark.parametrize("url", ["https://host", "mysql://host"])
def test_parse_rejects_other_schemes(url):
    with pytest.raises(CliArgumentError, match="scheme"):
        parse_url(url)


def test_parse_invalid_port_error_does_not_leak_url():
    with pytest.raises(CliArgumentError) as err:
        parse_url("postgres://admin:topsecret@host:notaport/db")
    assert "topsecret" not in str(err.value.message)


def test_build_target_defaults():
    target = build_target(UrlParts(host="h"), None, None, None, None, None)
    assert (target.host, target.port, target.database) == ("h", 5432, "postgres")
    assert target.username is None and target.password is None


def test_options_override_url_parts():
    url = parse_url("postgres://u:p@urlhost:1111/urldb")
    target = build_target(url, "opthost", 2222, "optdb", "optuser", "optpass")
    assert target == build_target(
        UrlParts("opthost", 2222, "optdb", "optuser", "optpass"),
        None,
        None,
        None,
        None,
        None,
    )


def test_host_is_required():
    with pytest.raises(CliArgumentError, match="host is required"):
        build_target(UrlParts(), None, None, None, None, None)


@pytest.mark.parametrize("port", [0, 65536])
def test_port_range(port):
    with pytest.raises(CliArgumentError, match="port"):
        build_target(UrlParts(host="h"), None, port, None, None, None)
