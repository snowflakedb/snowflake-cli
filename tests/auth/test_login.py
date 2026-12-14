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

import json
import webbrowser
from textwrap import dedent
from types import SimpleNamespace

import pytest
import snowflake.connector
import tomlkit
from snowflake.cli._plugins.auth import connector_adapter, connector_oauth
from snowflake.cli._plugins.auth.sign_in_target import SignInTarget
from snowflake.cli.api.exceptions import CliConnectionError
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.connector.auth._oauth_base import AuthByOAuthBase
from snowflake.connector.errors import DatabaseError
from snowflake.connector.errors import Error as SnowflakeError
from snowflake.connector.token_cache import TokenCache, TokenKey, TokenType

from tests_common.feature_flag_utils import with_feature_flags


def _enable_auth():
    return with_feature_flags({FeatureFlag.ENABLE_AUTH_COMMANDS: True})


def _panel_text(output: str) -> str:
    """Error panel text with the box border removed, so wrapping does not split a sentence."""
    lines = []
    for line in output.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("+"):
            continue
        if stripped.startswith("|"):
            stripped = stripped[1:]
        if stripped.endswith("|"):
            stripped = stripped[:-1]
        lines.append(stripped.strip())
    return " ".join(lines)


class _Cursor:
    def __init__(self, user: str, error: BaseException | None = None):
        self._user = user
        self._error = error

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, _query, *_args, **_kwargs):
        if self._error is not None:
            raise self._error
        return self

    def fetchone(self):
        return (self._user,)


class _Connection:
    def __init__(self, user: str, query_error: BaseException | None = None):
        self._user = user
        self._query_error = query_error
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        return _Cursor(self._user, self._query_error)

    def close(self):
        self.closed = True


def _connector_version(monkeypatch, version: str) -> None:
    """Pretend the installed connector is ``version``, for both version checks."""
    monkeypatch.setattr("snowflake.connector.__version__", version)
    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_adapter.IS_V5_DRIVER",
        int(version.split(".")[0]) >= 5,
    )


_IDP_HOST = "myorg-myacct.snowflakecomputing.com"
_SAME_AS_USER = object()


class _TokenCacheRecorder:
    """Stands in for the connector's token cache. Nothing reaches a keychain."""

    def __init__(self):
        self.stored: list[tuple[TokenKey, str]] = []
        self.removed: list[TokenKey] = []
        self.error: Exception | None = None
        # The connector's real caches swallow their own write errors, and a
        # machine with no keyring gets a cache that keeps nothing.
        self.keeps_nothing = False

    def store(self, key, token):
        if self.error is not None:
            raise self.error
        self.stored.append((key, token))

    def remove(self, key):
        self.removed.append(key)

    def retrieve(self, key):
        if self.keeps_nothing:
            return None
        for stored_key, token in reversed(self.stored):
            if stored_key.string_key() == key.string_key():
                return token
        return None

    def string_keys(self) -> list[str]:
        return [key.string_key() for key, _token in self.stored]


class _SignInCalls(list):
    """The kwargs of every ``connect()``, the connections it returned, and the token cache."""

    cache: _TokenCacheRecorder
    connections: list[_Connection]


def _patch_token_cache(monkeypatch) -> _TokenCacheRecorder:
    cache = _TokenCacheRecorder()
    monkeypatch.setattr(
        TokenCache, "make", staticmethod(lambda *_args, **_kwargs: cache)
    )
    return cache


@pytest.fixture(autouse=True)
def not_on_windows(monkeypatch) -> None:
    """Login is blocked on Windows with connector 4. Tests opt in to that."""
    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_adapter.IS_WINDOWS", False
    )


@pytest.fixture(autouse=True)
def token_cache(monkeypatch) -> _TokenCacheRecorder:
    """Every test logs in against a recording cache, never the real keychain."""
    return _patch_token_cache(monkeypatch)


def _patch_sign_in(
    monkeypatch,
    users: list[str],
    *,
    username=_SAME_AS_USER,
    access_token: str = "access-token-1",
    refresh_token: str | None = "refresh-token-1",
    capture_tokens: bool = True,
    query_error: BaseException | None = None,
):
    """Supply what each ``connect()`` returns. No browser, no keychain.

    On connector 4, login connects once per login. ``users`` has one
    ``CURRENT_USER()`` per login. The token response carries ``username``
    (the same user unless given; ``None`` leaves the field out) and the tokens,
    through the connector hook login captures them from. ``capture_tokens=False``
    skips that hook, as if the connector never asked the IdP. ``query_error`` is
    raised by the ``CURRENT_USER()`` query. The IdP host the connector reports is
    the ``host`` login passes to ``connect()``, or the account host without one.

    With the connector mocked to 5.x, login connects twice per login, so
    ``users`` has two entries per login and no token response is read.
    """
    calls = _SignInCalls()
    calls.cache = TokenCache.make()
    calls.connections = []
    remaining = list(users)
    current: dict[str, str] = {}

    def post_token_request(self, connection, fields):
        body: dict = {"access_token": access_token}
        if refresh_token is not None:
            body["refresh_token"] = refresh_token
        reported = current["user"] if username is _SAME_AS_USER else username
        if reported is not None:
            body["username"] = reported
        return SimpleNamespace(status=200, data=json.dumps(body).encode())

    monkeypatch.setattr(AuthByOAuthBase, "_post_token_request", post_token_request)

    def connect(**kwargs):
        calls.append(kwargs)
        if not remaining:
            raise AssertionError("login connected again after the session was stored")
        current["user"] = remaining.pop(0)
        if capture_tokens and not connector_adapter.IS_V5_DRIVER:
            # The connector asks the IdP for tokens while it connects. Its
            # IdP host is the host of this connection.
            idp_host = (
                kwargs.get("host") or f"{kwargs['account']}.snowflakecomputing.com"
            )
            AuthByOAuthBase._post_token_request(  # noqa: SLF001
                SimpleNamespace(_idp_host=idp_host), None, {}
            )
        connection = _Connection(current["user"], query_error)
        calls.connections.append(connection)
        return connection

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect,
    )
    return calls


_OTHER_CONNECTION = dedent(
    """\
    [connections.keypair]
    account = "other-acct"
    user = "JDOE"
    database = "ANALYTICS"
    schema = "PUBLIC"
    authenticator = "SNOWFLAKE_JWT"
    """
)


def test_login_writes_a_local_oauth_connection_and_sets_the_default(
    runner, snowflake_home, config_file, monkeypatch
):
    _connector_version(monkeypatch, "4.8.1")
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )

        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "changed the default connection to myorg-myacct-JDOE" in result.output
    assert str(path) in result.output
    assert calls == [
        {
            "account": "myorg-myacct",
            "authenticator": "OAUTH_AUTHORIZATION_CODE",
            "application": "SNOWCLI.AUTH.LOGIN",
            "client_store_temporary_credential": False,
            "oauth_scope": "refresh_token",
            "oauth_enable_refresh_tokens": True,
        },
    ]
    connection = written["connections"]["myorg-myacct-JDOE"]
    assert dict(connection) == {
        "account": "myorg-myacct",
        "user": "JDOE",
        "authenticator": "OAUTH_AUTHORIZATION_CODE",
        "client_store_temporary_credential": True,
        "oauth_scope": "refresh_token",
        "oauth_enable_refresh_tokens": True,
    }
    assert written["default_connection_name"] == "myorg-myacct-JDOE"
    assert written["connections"]["keypair"]["database"] == "ANALYTICS"
    assert written["connections"]["keypair"]["schema"] == "PUBLIC"
    assert not (snowflake_home / "connections.toml").exists()


def test_login_is_hidden_when_the_feature_flag_is_off(runner):
    result = runner.invoke(["auth", "--help"])

    assert result.exit_code == 0, result.output
    assert "login" not in result.output
    assert "oidc" in result.output


def test_login_is_shown_when_the_feature_flag_is_on(runner):
    with _enable_auth():
        result = runner.invoke(["auth", "--help"])

    assert result.exit_code == 0, result.output
    assert "login" in result.output
    assert "list" in result.output
    assert "oidc" in result.output


def test_login_help_says_the_default_connection_changes(runner):
    with _enable_auth():
        result = runner.invoke(["auth", "login", "--help"])

    assert result.exit_code == 0, result.output
    flat = _panel_text(result.output)
    assert "Signs in to your Snowflake account." in flat
    assert "This command is not supported on Windows." in flat
    assert "Connections are keyed by account, user, host, and role." in flat
    assert "makes that connection the default for further use" in flat
    assert "every saved local OAuth connection" not in flat
    assert "connection named for the account" not in flat
    assert "uses the public account host and stores no host" in flat
    assert "A connection with a different host, or none, is a different" in flat
    assert "Login signs in each time" in flat
    assert "The role is part of the connection's identity." in flat
    assert "Omitting --role uses the connection with no role" in flat
    assert "An omitted warehouse, database, or schema keeps its stored value" in flat
    assert "When omitted, derived from the account, the session user" in flat
    assert "--host" in result.output
    assert "--connection-name" in result.output
    assert "--connection-name dev" in flat
    assert "--role SYSADMIN --database my_db --warehouse my_wh" in flat
    assert "the role when one is passed" in flat
    assert "--clear-role" not in result.output
    # Behavior sentences live in the usage notes, not on every option.
    assert "A different host writes a different connection." not in flat
    assert "A different role writes a different connection." not in flat
    assert "Omitted uses the connection with no role." not in flat
    assert "Omitted leaves the stored" not in flat
    assert "asks before a rename" not in flat


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            "http://localhost:8001/?code=AUTH&state=STATE",
            "http://localhost:8001/?code=***&state=***",
        ),
        (
            "access_token=abc refresh_token=def client_secret=ghi",
            "access_token=*** refresh_token=*** client_secret=***",
        ),
        ("CODE=UPPER", "CODE=***"),
        ("error_code=250001 sqlstate=08001", "error_code=250001 sqlstate=08001"),
        ("The account refused the sign-in.", "The account refused the sign-in."),
    ],
)
def test_redact_oauth_parameters(text, expected):
    assert connector_adapter.redact_oauth_parameters(text) == expected


def test_a_failed_sign_in_message_has_no_oauth_values(runner, config_file, monkeypatch):
    def connect(**_kwargs):
        raise DatabaseError(
            msg="Bad redirect http://localhost:8001/?code=AUTHCODE123&state=STATE456",
            errno=250001,
        )

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect,
    )
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )

    assert result.exit_code == 1, result.output
    panel = _panel_text(result.output)
    assert "code=***" in panel
    assert "AUTHCODE123" not in result.output
    assert "STATE456" not in result.output


def test_a_failed_sign_in_keeps_oauth_values_out_of_the_error_chain(
    runner, config_file, monkeypatch
):
    """``--format json --debug`` prints the traceback, including the cause."""

    def connect(**_kwargs):
        raise DatabaseError(
            msg="Bad redirect http://localhost:8001/?code=AUTHCODE123&state=STATE456",
            errno=250001,
            sqlstate="08001",
        )

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect,
    )
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--format", "json", "--debug"],
            )

    assert result.exit_code == 1, result.output
    payload = json.loads(result.output[result.output.index("{") :])
    assert "code=***" in payload["error"]
    assert "DatabaseError" in payload["traceback"]
    assert "code=***" in payload["traceback"]
    for text in (result.output, payload["traceback"]):
        assert "AUTHCODE123" not in text
        assert "STATE456" not in text


def test_redacting_the_cause_keeps_what_telemetry_reads_from_it(monkeypatch):
    def connect(**_kwargs):
        raise DatabaseError(
            msg="Bad redirect ?code=AUTHCODE123", errno=250001, sqlstate="08001"
        )

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect,
    )

    with pytest.raises(CliConnectionError) as raised:
        connector_oauth.sign_in(
            target=SignInTarget("myorg-myacct", None), application="SNOWCLI.AUTH.LOGIN"
        )

    cause = raised.value.__cause__
    assert isinstance(cause, DatabaseError)
    assert "AUTHCODE123" not in str(raised.value)
    assert "AUTHCODE123" not in str(cause)
    assert "AUTHCODE123" not in repr(cause.args)
    assert cause.errno == 250001
    assert cause.sqlstate == "08001"


def test_login_prompts_for_the_account_and_nothing_else(
    runner, snowflake_home, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login"], input="myorg-myacct\n"
            )

    assert result.exit_code == 0, result.output
    assert "Enter account" in result.output
    assert "Enter user" not in result.output
    assert "Enter password" not in result.output
    assert "Enter role" not in result.output
    assert "changed the default connection to myorg-myacct-JDOE" in result.output


def test_login_without_an_account_writes_nothing(runner, config_file, monkeypatch):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(str(path), ["auth", "login", "   "])
        written = tomlkit.parse(path.read_text())

    assert result.exit_code != 0, result.output
    assert "Enter an account" in result.output
    assert calls == []
    assert set(written["connections"]) == {"keypair"}
    assert "default_connection_name" not in written


@pytest.mark.parametrize(
    ("argument", "host_flag", "account", "host"),
    [
        (
            "myorg-myacct",
            "myorg-myacct.privatelink.snowflakecomputing.com",
            "myorg-myacct",
            "myorg-myacct.privatelink.snowflakecomputing.com",
        ),
        (
            "https://myorg-myacct.qa6.snowflakecomputing.com/console",
            None,
            "myorg-myacct",
            "myorg-myacct.qa6.snowflakecomputing.com",
        ),
        (
            "https://myorg-myacct.snowflakecomputing.mil",
            None,
            "myorg-myacct",
            "myorg-myacct.snowflakecomputing.mil",
        ),
        (
            "xy12345-extid.global.snowflakecomputing.com",
            None,
            "xy12345",
            "xy12345-extid.global.snowflakecomputing.com",
        ),
        (
            "https://myorg-myacct.privatelink.snowflakecomputing.com",
            "myorg-myacct.snowflakecomputing.mil",
            "myorg-myacct",
            "myorg-myacct.snowflakecomputing.mil",
        ),
    ],
)
def test_login_stores_a_host_only_when_given_one(
    runner,
    config_file,
    monkeypatch,
    argument,
    host_flag,
    account,
    host,
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    args = ["auth", "login", argument]
    if host_flag:
        args.extend(["--host", host_flag])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(str(path), args)
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert calls[0]["account"] == account
    assert calls[0]["host"] == host
    assert "user" not in calls[0]
    assert calls[0]["client_store_temporary_credential"] is False
    name = f"{account}-JDOE"
    connection = written["connections"][name]
    assert connection["account"] == account
    assert connection["host"] == host
    assert connection["user"] == "JDOE"
    assert "database" not in connection
    assert "schema" not in connection
    assert written["default_connection_name"] == name


def test_login_writes_to_the_connections_file_when_it_already_exists(
    runner, snowflake_home, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    connections_file = snowflake_home / "connections.toml"
    connections_file.write_text(
        dedent(
            """\
            [keypair]
            account = "other-acct"
            user = "JDOE"
            database = "ANALYTICS"
            schema = "PUBLIC"
            authenticator = "SNOWFLAKE_JWT"
            """
        )
    )
    connections_file.chmod(0o600)
    with config_file("") as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        config = tomlkit.parse(path.read_text())
    connections = tomlkit.parse(connections_file.read_text())

    assert result.exit_code == 0, result.output
    assert str(connections_file) in result.output
    assert "changed the default connection to myorg-myacct-JDOE" in result.output
    assert calls[0]["account"] == "myorg-myacct"
    assert "host" not in calls[0]
    assert "connections" not in config
    assert config["default_connection_name"] == "myorg-myacct-JDOE"
    assert connections["keypair"]["database"] == "ANALYTICS"
    assert connections["keypair"]["schema"] == "PUBLIC"
    assert "database" not in connections["myorg-myacct-JDOE"]
    assert "schema" not in connections["myorg-myacct-JDOE"]
    assert connections["myorg-myacct-JDOE"]["user"] == "JDOE"
    assert (
        connections["myorg-myacct-JDOE"]["authenticator"] == "OAUTH_AUTHORIZATION_CODE"
    )


def test_login_finishes_through_the_connector_without_opening_a_browser(
    runner, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE"])

    def explode(*_args, **_kwargs):
        raise AssertionError("login opened a browser")

    monkeypatch.setattr(webbrowser, "open", explode)
    monkeypatch.setattr(webbrowser, "open_new", explode)
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )

    assert result.exit_code == 0, result.output
    assert "changed the default connection to myorg-myacct-JDOE" in result.output


def test_a_rejected_warehouse_on_a_new_login_writes_nothing(
    runner, config_file, monkeypatch
):
    calls: list[dict] = []

    def connect(**kwargs):
        calls.append(kwargs)
        raise SnowflakeError(
            "The warehouse 'IdontExist' does not exist or not authorized."
        )

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect,
    )
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--warehouse", "IdontExist"],
            )
        after = path.read_text()

    assert result.exit_code != 0, result.output
    assert "IdontExist" in _panel_text(result.output)
    assert after == before
    assert len(calls) == 1
    assert "user" not in calls[0]
    assert calls[0]["warehouse"] == "IdontExist"
    assert calls[0]["validate_default_parameters"] is True
    assert calls[0]["client_store_temporary_credential"] is False


def test_a_rejected_sign_in_writes_nothing(
    runner, config_file, monkeypatch, token_cache
):
    def connect(**_kwargs):
        raise SnowflakeError("The account refused the sign-in.")

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect,
    )
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        after = path.read_text()

    assert result.exit_code != 0, result.output
    assert "refused the sign-in" in result.output
    assert "Check the account and try again." in _panel_text(result.output)
    assert after == before
    assert token_cache.stored == []


def test_a_second_sign_in_as_someone_else_writes_nothing_on_connector_5(
    runner, config_file, monkeypatch
):
    _connector_version(monkeypatch, "5.1.0")
    _patch_sign_in(monkeypatch, ["JDOE", "SSMITH"])
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        after = path.read_text()

    assert result.exit_code != 0, result.output
    assert "SSMITH" in result.output
    assert "JDOE" in result.output
    assert after == before


_SAVED_LOCAL_OAUTH = dedent(
    """\
    [connections.work]
    account = "myorg-myacct"
    user = "JDOE"
    database = "ANALYTICS"
    schema = "PUBLIC"
    warehouse = "COMPUTE_WH"
    role = "SYSADMIN"
    authenticator = "OAUTH_AUTHORIZATION_CODE"
    client_store_temporary_credential = true

    [connections.keypair]
    account = "other-acct"
    user = "JDOE"
    authenticator = "SNOWFLAKE_JWT"
    """
)


def test_a_second_login_updates_the_existing_local_oauth_connection(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", "SYSADMIN"],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "changed the default connection to work" in result.output
    assert set(written["connections"]) == {"work", "keypair"}
    connection = written["connections"]["work"]
    assert connection["user"] == "JDOE"
    assert connection["role"] == "SYSADMIN"
    assert connection["warehouse"] == "COMPUTE_WH"
    assert connection["database"] == "ANALYTICS"
    assert connection["schema"] == "PUBLIC"
    assert connection["authenticator"] == "OAUTH_AUTHORIZATION_CODE"
    assert written["default_connection_name"] == "work"
    assert connection["oauth_scope"] == "refresh_token session:role:SYSADMIN"
    assert calls[0]["account"] == "myorg-myacct"
    assert len(calls) == 1
    assert "user" not in calls[0]
    assert calls[0]["role"] == "SYSADMIN"


def test_a_saved_connection_still_signs_in_so_another_user_can_be_chosen(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["SSMITH"])
    host = "myorg-myacct.privatelink.snowflakecomputing.com"
    config = _SAVED_LOCAL_OAUTH.replace(
        'user = "JDOE"\n',
        f'user = "JDOE"\nhost = "{host}"\n',
        1,
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert "user" not in calls[0]
    assert "role" not in calls[0]
    assert "host" not in calls[0]
    assert calls[0]["client_store_temporary_credential"] is False
    assert set(written["connections"]) == {"work", "keypair", "myorg-myacct-SSMITH"}
    assert written["connections"]["work"]["user"] == "JDOE"
    assert written["connections"]["work"]["role"] == "SYSADMIN"
    assert written["connections"]["work"]["host"] == host
    ssmith = written["connections"]["myorg-myacct-SSMITH"]
    assert ssmith["user"] == "SSMITH"
    assert ssmith["account"] == "myorg-myacct"
    assert "role" not in ssmith
    assert "host" not in ssmith
    assert ssmith["authenticator"] == "OAUTH_AUTHORIZATION_CODE"
    assert written["default_connection_name"] == "myorg-myacct-SSMITH"


_PRIVATELINK = "myorg-myacct.privatelink.snowflakecomputing.com"
_OTHER_PRIVATELINK = "other.privatelink.snowflakecomputing.com"


def _saved_oauth(*connections: tuple[str, str, str | None, str | None]) -> str:
    """Local OAuth connections for ``myorg-myacct``: ``(name, user, host, role)``."""
    blocks = []
    for name, user, host, role in connections:
        lines = [
            f"[connections.{name}]",
            'account = "myorg-myacct"',
            f'user = "{user}"',
        ]
        if host:
            lines.append(f'host = "{host}"')
        if role:
            lines.append(f'role = "{role}"')
        lines += [
            'authenticator = "OAUTH_AUTHORIZATION_CODE"',
            "client_store_temporary_credential = true",
        ]
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks) + "\n"


@pytest.mark.parametrize(
    "saved",
    [
        pytest.param(
            [("work", "JDOE", _PRIVATELINK, "SYSADMIN")], id="one-saved-connection"
        ),
        pytest.param(
            [
                ("jdoe", "JDOE", _PRIVATELINK, "SYSADMIN"),
                ("ssmith", "SSMITH", _PRIVATELINK, "PUBLIC"),
            ],
            id="every-saved-connection-shares-a-host",
        ),
        pytest.param(
            [
                ("myorg-myacct", "JDOE", _PRIVATELINK, "SYSADMIN"),
                ("ssmith", "SSMITH", _OTHER_PRIVATELINK, "PUBLIC"),
            ],
            id="account-named-connection-with-another-host-around",
        ),
        pytest.param(
            [
                ("jdoe", "JDOE", _PRIVATELINK, "SYSADMIN"),
                ("ssmith", "SSMITH", _OTHER_PRIVATELINK, "PUBLIC"),
            ],
            id="saved-hosts-differ",
        ),
    ],
)
def test_a_bare_login_on_connector_4_never_guesses_a_host(
    runner, config_file, monkeypatch, saved
):
    """No host flag and no account URL: sign in on the public host, whatever is saved."""
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_saved_oauth(*saved)) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert "host" not in calls[0]
    assert "role" not in calls[0]
    assert "host" not in written["connections"]["myorg-myacct-JDOE"]
    for name, _user, host, _role in saved:
        assert written["connections"][name]["host"] == host


def test_a_login_without_a_host_leaves_a_connection_with_a_host_alone(
    runner, config_file, monkeypatch
):
    """A connection that stores a host is a different connection from one with none."""
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    config = _saved_oauth(
        ("work", "JDOE", _PRIVATELINK, "SYSADMIN"),
        ("analyst", "JDOE", _OTHER_PRIVATELINK, "ANALYST"),
    )
    with config_file(config) as path:
        before = tomlkit.parse(path.read_text())
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", "SYSADMIN"],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert "host" not in calls[0]
    assert calls[0]["role"] == "SYSADMIN"
    created = "myorg-myacct-JDOE-SYSADMIN"
    assert set(written["connections"]) == {"work", "analyst", created}
    assert "host" not in written["connections"][created]
    assert written["connections"][created]["role"] == "SYSADMIN"
    for name in ("work", "analyst"):
        assert written["connections"][name] == before["connections"][name]
    assert written["default_connection_name"] == created


def test_a_login_with_a_host_leaves_a_connection_with_no_host_alone(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        before = tomlkit.parse(path.read_text())
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--host",
                    _PRIVATELINK,
                ],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert calls[0]["host"] == _PRIVATELINK
    created = "myorg-myacct-JDOE-SYSADMIN"
    assert set(written["connections"]) == {"work", "keypair", created}
    assert written["connections"][created]["host"] == _PRIVATELINK
    assert written["connections"]["work"] == before["connections"]["work"]
    assert "host" not in written["connections"]["work"]


def test_a_login_with_the_same_host_updates_that_connection(
    runner, config_file, monkeypatch
):
    """Hosts compare without regard to case, and the matched connection is updated."""
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    config = _saved_oauth(("work", "JDOE", _PRIVATELINK, "SYSADMIN"))
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--host",
                    _PRIVATELINK.upper(),
                ],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert set(written["connections"]) == {"work"}
    assert written["connections"]["work"]["user"] == "JDOE"
    assert written["default_connection_name"] == "work"


def test_a_login_without_a_host_updates_a_connection_with_no_host(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", "--role", "SYSADMIN"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "host" not in calls[0]
    assert set(written["connections"]) == {"work", "keypair"}
    assert written["connections"]["work"]["database"] == "ANALYTICS"
    assert written["default_connection_name"] == "work"


def test_two_saved_users_on_one_account_still_sign_in(runner, config_file, monkeypatch):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    config = dedent(
        """\
        [connections.jdoe]
        account = "myorg-myacct"
        user = "JDOE"
        host = "myorg-myacct.privatelink.snowflakecomputing.com"
        role = "SYSADMIN"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true

        [connections.ssmith]
        account = "myorg-myacct"
        user = "SSMITH"
        role = "PUBLIC"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true
        """
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert "user" not in calls[0]
    assert "role" not in calls[0]
    assert "host" not in calls[0]
    assert set(written["connections"]) == {"jdoe", "ssmith", "myorg-myacct-JDOE"}
    assert written["connections"]["jdoe"]["user"] == "JDOE"
    assert written["connections"]["jdoe"]["role"] == "SYSADMIN"
    assert (
        written["connections"]["jdoe"]["host"]
        == "myorg-myacct.privatelink.snowflakecomputing.com"
    )
    assert written["connections"]["ssmith"]["user"] == "SSMITH"
    assert written["connections"]["ssmith"]["role"] == "PUBLIC"
    assert "host" not in written["connections"]["ssmith"]
    created = written["connections"]["myorg-myacct-JDOE"]
    assert created["user"] == "JDOE"
    assert "role" not in created
    assert "host" not in created
    assert written["default_connection_name"] == "myorg-myacct-JDOE"


@pytest.mark.parametrize(
    ("flag", "field"),
    [
        ("--warehouse", "warehouse"),
        ("--database", "database"),
        ("--schema", "schema"),
    ],
)
def test_a_rejected_warehouse_database_or_schema_is_not_stored(
    runner, config_file, monkeypatch, flag, field
):
    calls: list[dict] = []

    def connect(**kwargs):
        calls.append(kwargs)
        raise SnowflakeError(
            f"The {field} 'IdontExist' does not exist or not authorized."
        )

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect,
    )
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", flag, "IdontExist"],
            )
        after = path.read_text()

    assert result.exit_code != 0, result.output
    assert "IdontExist" in _panel_text(result.output)
    assert after == before
    assert len(calls) == 1
    assert "user" not in calls[0]
    assert calls[0][field] == "IdontExist"
    assert calls[0]["validate_default_parameters"] is True
    assert calls[0]["client_store_temporary_credential"] is False


@pytest.mark.parametrize(
    ("extra", "exit_code"),
    [([], 1), (["--enhanced-exit-codes"], 3)],
)
def test_a_rejected_role_is_not_stored(
    runner, config_file, monkeypatch, token_cache, extra, exit_code
):
    calls: list[dict] = []

    def connect(**kwargs):
        calls.append(kwargs)
        raise SnowflakeError(
            "Role 'ANALYST' specified in the connect string does not exist "
            "or not authorized."
        )

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect,
    )
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", "ANALYST", *extra],
            )
        after = path.read_text()

    assert result.exit_code == exit_code, result.output
    panel = _panel_text(result.output)
    assert "Sign-in failed:" in panel
    assert "ANALYST" in panel
    assert "Check the account and try again." in panel
    assert after == before
    assert token_cache.stored == []
    assert len(calls) == 1
    assert "user" not in calls[0]
    assert calls[0]["role"] == "ANALYST"
    assert calls[0]["oauth_scope"] == "refresh_token session:role:ANALYST"
    assert calls[0]["validate_default_parameters"] is True
    assert calls[0]["client_store_temporary_credential"] is False


def test_a_passed_role_or_warehouse_is_stored_after_sign_in(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "ANALYST",
                    "--warehouse",
                    "NEW_WH",
                    "--database",
                    "NEW_DB",
                    "--schema",
                    "NEW_SCHEMA",
                ],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert "user" not in calls[0]
    assert calls[0]["client_store_temporary_credential"] is False
    for call in calls:
        assert call["role"] == "ANALYST"
        assert call["oauth_scope"] == "refresh_token session:role:ANALYST"
        assert call["warehouse"] == "NEW_WH"
        assert call["database"] == "NEW_DB"
        assert call["schema"] == "NEW_SCHEMA"
        assert call["validate_default_parameters"] is True
    assert written["connections"]["work"]["role"] == "SYSADMIN"
    assert written["connections"]["work"]["warehouse"] == "COMPUTE_WH"
    assert written["connections"]["work"]["database"] == "ANALYTICS"
    assert written["connections"]["work"]["schema"] == "PUBLIC"
    connection = written["connections"]["myorg-myacct-JDOE-ANALYST"]
    assert connection["oauth_scope"] == "refresh_token session:role:ANALYST"
    assert connection["role"] == "ANALYST"
    assert connection["warehouse"] == "NEW_WH"
    assert connection["database"] == "NEW_DB"
    assert connection["schema"] == "NEW_SCHEMA"
    assert connection["user"] == "JDOE"
    assert set(written["connections"]) == {
        "work",
        "keypair",
        "myorg-myacct-JDOE-ANALYST",
    }


@pytest.mark.parametrize(
    ("flag", "removed", "kept_field", "kept_value"),
    [
        ("--clear-warehouse", "warehouse", "role", "SYSADMIN"),
        ("--clear-database", "database", "schema", "PUBLIC"),
        ("--clear-schema", "schema", "database", "ANALYTICS"),
    ],
)
def test_clear_flags_remove_a_stored_connection_field(
    runner, config_file, monkeypatch, flag, removed, kept_field, kept_value
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", "SYSADMIN", flag],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert "user" not in calls[0]
    for call in calls:
        assert call["role"] == "SYSADMIN"
    connection = written["connections"]["work"]
    assert removed not in connection
    assert connection[kept_field] == kept_value
    assert connection["user"] == "JDOE"
    assert set(written["connections"]) == {"work", "keypair"}


@pytest.mark.parametrize(
    ("value_flag", "value", "clear_flag"),
    [
        ("--warehouse", "NEW_WH", "--clear-warehouse"),
        ("--database", "NEW_DB", "--clear-database"),
        ("--schema", "NEW_SCHEMA", "--clear-schema"),
    ],
)
def test_a_value_and_its_clear_flag_write_nothing(
    runner, config_file, monkeypatch, value_flag, value, clear_flag
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", value_flag, value, clear_flag],
            )
        after = path.read_text()

    assert result.exit_code == 2, result.output
    assert "incompatible" in result.output
    assert value_flag in result.output
    assert clear_flag in result.output
    assert after == before
    assert calls == []


def test_a_new_login_checks_warehouse_database_and_schema(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "ANALYST",
                    "--warehouse",
                    "NEW_WH",
                    "--database",
                    "NEW_DB",
                    "--schema",
                    "NEW_SCHEMA",
                ],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    for call in calls:
        assert call["role"] == "ANALYST"
        assert call["oauth_scope"] == "refresh_token session:role:ANALYST"
        assert call["warehouse"] == "NEW_WH"
        assert call["database"] == "NEW_DB"
        assert call["schema"] == "NEW_SCHEMA"
        assert call["validate_default_parameters"] is True
    assert "user" not in calls[0]
    assert calls[0]["client_store_temporary_credential"] is False
    connection = written["connections"]["myorg-myacct-JDOE-ANALYST"]
    assert connection["role"] == "ANALYST"
    assert connection["oauth_scope"] == "refresh_token session:role:ANALYST"
    assert connection["warehouse"] == "NEW_WH"
    assert connection["database"] == "NEW_DB"
    assert connection["schema"] == "NEW_SCHEMA"


def test_a_login_with_no_role_targets_the_role_less_connection(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        before = tomlkit.parse(path.read_text())
        before_work = dict(before["connections"]["work"])
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    for call in calls:
        assert "role" not in call
        assert call["oauth_scope"] == "refresh_token"
        assert "session:role" not in call["oauth_scope"]
        assert "warehouse" not in call
        assert "database" not in call
        assert "schema" not in call
    assert dict(written["connections"]["work"]) == before_work
    created = written["connections"]["myorg-myacct-JDOE"]
    assert "role" not in created
    assert created["oauth_scope"] == "refresh_token"
    assert "warehouse" not in created
    assert "database" not in created
    assert "schema" not in created
    assert written["default_connection_name"] == "myorg-myacct-JDOE"


def test_a_different_role_writes_a_new_connection(runner, config_file, monkeypatch):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        before = tomlkit.parse(path.read_text())
        before_work = dict(before["connections"]["work"])
        before_keypair = dict(before["connections"]["keypair"])
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", "ANALYST"],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    for call in calls:
        assert call["role"] == "ANALYST"
        assert call["oauth_scope"] == "refresh_token session:role:ANALYST"
        assert call["validate_default_parameters"] is True
        assert "warehouse" not in call
        assert "database" not in call
        assert "schema" not in call
    assert dict(written["connections"]["work"]) == before_work
    assert dict(written["connections"]["keypair"]) == before_keypair
    created = written["connections"]["myorg-myacct-JDOE-ANALYST"]
    assert created["role"] == "ANALYST"
    assert created["oauth_scope"] == "refresh_token session:role:ANALYST"
    assert "warehouse" not in created
    assert "database" not in created
    assert "schema" not in created
    assert written["default_connection_name"] == "myorg-myacct-JDOE-ANALYST"


def test_clear_role_is_rejected_and_writes_nothing(runner, config_file, monkeypatch):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", "--clear-role"]
            )
        after = path.read_text()

    assert result.exit_code == 2, result.output
    assert "No such option" in result.output
    assert "--clear-role" in result.output
    assert calls == []
    assert after == before


@pytest.mark.parametrize(
    ("version", "writes_refresh_flag"),
    [("4.8.1", True), ("5.1.0", False)],
)
def test_login_stores_refresh_settings_and_a_later_command_keeps_them(
    runner, config_file, monkeypatch, version, writes_refresh_flag
):
    """Login writes the refresh defaults. A later command sends those stored values."""
    _connector_version(monkeypatch, version)
    calls = _patch_sign_in(
        monkeypatch, ["JDOE"] if writes_refresh_flag else ["JDOE", "JDOE"]
    )
    saved = dedent(
        """\
        [connections.work]
        account = "myorg-myacct"
        user = "JDOE"
        role = "SYSADMIN"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = false
        oauth_enable_refresh_tokens = false
        oauth_scope = "session:role:PUBLIC"

        [connections.other]
        account = "other-acct"
        user = "SSMITH"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        oauth_scope = "leave-this"
        oauth_enable_refresh_tokens = false
        client_store_temporary_credential = false
        """
    )
    with config_file(saved) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", "SYSADMIN"],
            )
        written = tomlkit.parse(path.read_text())
        before_later = path.read_text()
        later_calls: list[dict] = []

        def later_connect(**kwargs):
            later_calls.append(kwargs)
            raise DatabaseError(msg="stop after the later connect", errno=250001)

        _connector_version(monkeypatch, "4.7.5" if not writes_refresh_flag else "5.1.0")
        monkeypatch.setattr(
            "snowflake.cli._app.snow_connector.snowflake.connector.connect",
            later_connect,
        )
        later = runner.invoke_with_config_file(
            str(path),
            ["sql", "-q", "select 1", "--connection", "work"],
        )
        after_later = path.read_text()

    assert result.exit_code == 0, result.output
    assert calls[0]["client_store_temporary_credential"] is False
    assert calls[0]["role"] == "SYSADMIN"
    assert calls[0]["oauth_scope"] == "refresh_token session:role:SYSADMIN"
    assert len(calls) == (1 if writes_refresh_flag else 2)
    for call in calls[1:]:
        assert call["client_store_temporary_credential"] is True
        assert call["role"] == "SYSADMIN"
        assert call["oauth_scope"] == "refresh_token session:role:SYSADMIN"
    for call in calls:
        _assert_refresh_flag(call, writes_refresh_flag)
    connection = written["connections"]["work"]
    assert connection["oauth_scope"] == "refresh_token session:role:SYSADMIN"
    assert connection["client_store_temporary_credential"] is True
    _assert_refresh_flag(connection, writes_refresh_flag)
    untouched = written["connections"]["other"]
    assert untouched["oauth_scope"] == "leave-this"
    assert untouched["oauth_enable_refresh_tokens"] is False
    assert untouched["client_store_temporary_credential"] is False
    assert later.exit_code != 0, later.output
    assert "stop after the later connect" in _panel_text(later.output)
    assert len(later_calls) == 1
    sent = later_calls[0]
    assert sent["oauth_scope"] == "refresh_token session:role:SYSADMIN"
    assert sent["role"] == "SYSADMIN"
    assert sent["client_store_temporary_credential"] is True
    _assert_refresh_flag(sent, writes_refresh_flag)
    assert after_later == before_later


def _assert_refresh_flag(mapping, enabled: bool) -> None:
    if enabled:
        assert mapping["oauth_enable_refresh_tokens"] is True
    else:
        assert "oauth_enable_refresh_tokens" not in mapping


def test_login_does_not_clear_database_or_schema_on_an_existing_connection(
    runner, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    config = dedent(
        """\
        [connections.myorg-myacct]
        account = "myorg-myacct"
        user = "OLD"
        database = "ANALYTICS"
        schema = "PUBLIC"
        warehouse = "COMPUTE_WH"
        authenticator = "SNOWFLAKE_JWT"
        """
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    kept = written["connections"]["myorg-myacct"]
    assert kept["database"] == "ANALYTICS"
    assert kept["schema"] == "PUBLIC"
    assert kept["warehouse"] == "COMPUTE_WH"
    assert kept["user"] == "OLD"
    assert kept["authenticator"] == "SNOWFLAKE_JWT"
    created = written["connections"]["myorg-myacct-JDOE"]
    assert created["user"] == "JDOE"
    assert created["authenticator"] == "OAUTH_AUTHORIZATION_CODE"
    assert "database" not in created
    assert "schema" not in created
    assert "warehouse" not in created
    assert written["default_connection_name"] == "myorg-myacct-JDOE"


def test_a_bare_account_login_does_not_borrow_the_host_of_the_account_named_connection(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    stored_host = "myorg-myacct.privatelink.snowflakecomputing.com"
    config = dedent(
        f"""\
        [connections.myorg-myacct]
        account = "myorg-myacct"
        user = "OLD"
        host = "{stored_host}"
        database = "ANALYTICS"
        authenticator = "SNOWFLAKE_JWT"
        """
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "host" not in calls[0]
    assert calls[0]["client_store_temporary_credential"] is False
    kept = written["connections"]["myorg-myacct"]
    assert kept["host"] == stored_host
    assert kept["user"] == "OLD"
    assert kept["database"] == "ANALYTICS"
    assert kept["authenticator"] == "SNOWFLAKE_JWT"
    created = written["connections"]["myorg-myacct-JDOE"]
    assert "host" not in created
    assert created["user"] == "JDOE"
    assert "database" not in created
    assert created["authenticator"] == "OAUTH_AUTHORIZATION_CODE"
    assert written["default_connection_name"] == "myorg-myacct-JDOE"


def test_a_host_flag_is_stored_on_the_new_connection(runner, config_file, monkeypatch):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    replacement = "myorg-myacct.snowflakecomputing.mil"
    config = dedent(
        """\
        [connections.myorg-myacct]
        account = "myorg-myacct"
        user = "OLD"
        host = "myorg-myacct.privatelink.snowflakecomputing.com"
        authenticator = "SNOWFLAKE_JWT"
        """
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "--host", replacement, "myorg-myacct"],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert calls[0]["host"] == replacement
    assert len(calls) == 1
    kept = written["connections"]["myorg-myacct"]
    assert kept["host"] == "myorg-myacct.privatelink.snowflakecomputing.com"
    assert kept["user"] == "OLD"
    assert kept["authenticator"] == "SNOWFLAKE_JWT"
    created = written["connections"]["myorg-myacct-JDOE"]
    assert created["host"] == replacement
    assert created["user"] == "JDOE"


def test_connector_5_stores_the_session_user_when_only_the_case_differs(
    runner, config_file, monkeypatch
):
    _connector_version(monkeypatch, "5.1.0")
    calls = _patch_sign_in(monkeypatch, ["JDOE", "jdoe"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert calls[1]["user"] == "JDOE"
    assert written["connections"]["myorg-myacct-JDOE"]["user"] == "JDOE"
    assert "myorg-myacct-jdoe" not in written["connections"]


def test_connector_4_stores_the_login_name_when_current_user_differs_in_case(
    runner, config_file, monkeypatch
):
    _connector_version(monkeypatch, "4.8.1")
    calls = _patch_sign_in(monkeypatch, ["jdoe"], username="JDOE")
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert written["connections"]["myorg-myacct-JDOE"]["user"] == "JDOE"
    assert "myorg-myacct-jdoe" not in written["connections"]


def test_login_prints_an_account_name_that_looks_like_rich_markup(
    runner, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    account = "org[/x]acct"
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", account]
            )
        written = tomlkit.parse(path.read_text())

    name = f"{account}-JDOE"
    assert result.exit_code == 0, result.output
    assert f"changed the default connection to {name}" in result.output
    assert written["connections"][name]["user"] == "JDOE"
    assert written["default_connection_name"] == name


def test_a_quoted_session_user_that_differs_by_case_is_rejected_on_connector_5(
    runner, config_file, monkeypatch
):
    _connector_version(monkeypatch, "5.1.0")
    _patch_sign_in(monkeypatch, ['"JDoe"', '"jdoe"'])
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        after = path.read_text()

    assert result.exit_code != 0, result.output
    flat = _panel_text(result.output)
    assert '"JDoe"' in flat
    assert '"jdoe"' in flat
    assert "Sign in as the same user and try again." in flat
    assert after == before


def test_connector_4_stores_a_quoted_login_name_as_written(
    runner, config_file, monkeypatch
):
    _connector_version(monkeypatch, "4.8.1")
    calls = _patch_sign_in(monkeypatch, ['"jdoe"'], username='"JDoe"')
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert written["connections"]['myorg-myacct-"JDoe"']["user"] == '"JDoe"'


@pytest.mark.parametrize("connector_v5", [False, True])
def test_a_matching_quoted_session_user_keeps_that_spelling_in_the_name(
    runner, config_file, monkeypatch, connector_v5
):
    _connector_version(monkeypatch, "5.1.0" if connector_v5 else "4.8.1")
    _patch_sign_in(monkeypatch, ['"JDoe"', '"JDoe"'] if connector_v5 else ['"JDoe"'])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert written["connections"]['myorg-myacct-"JDoe"']["user"] == '"JDoe"'
    assert written["default_connection_name"] == 'myorg-myacct-"JDoe"'


def test_two_people_on_one_account_get_different_connection_names(
    runner, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE", "SSMITH"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            first = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
            second = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert first.exit_code == 0, first.output
    assert second.exit_code == 0, second.output
    assert set(written["connections"]) == {
        "keypair",
        "myorg-myacct-JDOE",
        "myorg-myacct-SSMITH",
    }
    assert written["connections"]["myorg-myacct-JDOE"]["user"] == "JDOE"
    assert written["connections"]["myorg-myacct-SSMITH"]["user"] == "SSMITH"
    assert written["connections"]["keypair"]["authenticator"] == "SNOWFLAKE_JWT"
    assert written["default_connection_name"] == "myorg-myacct-SSMITH"


@pytest.mark.parametrize(
    ("role_args", "taken_name"),
    [
        ([], "myorg-myacct-JDOE"),
        (["--role", "ANALYST"], "myorg-myacct-JDOE-ANALYST"),
    ],
)
def test_a_taken_derived_name_gets_a_short_suffix_and_is_printed(
    runner, config_file, monkeypatch, role_args, taken_name
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    config = dedent(
        f"""\
        [connections.{taken_name}]
        account = "other-acct"
        user = "OLD"
        authenticator = "SNOWFLAKE_JWT"
        """
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", *role_args]
            )
        written = tomlkit.parse(path.read_text())

    created = set(written["connections"]) - {taken_name}
    assert result.exit_code == 0, result.output
    assert len(created) == 1
    name = created.pop()
    suffix = name.removeprefix(f"{taken_name}-")
    assert name.startswith(f"{taken_name}-")
    assert len(suffix) == 4
    assert all(character in "0123456789abcdef" for character in suffix)
    assert f"changed the default connection to {name}" in result.output
    assert written["default_connection_name"] == name
    assert written["connections"][taken_name]["user"] == "OLD"
    assert written["connections"][taken_name]["authenticator"] == "SNOWFLAKE_JWT"
    assert written["connections"][name]["user"] == "JDOE"
    assert written["connections"][name]["account"] == "myorg-myacct"
    if role_args:
        assert written["connections"][name]["role"] == "ANALYST"


def test_an_explicit_connection_name_is_what_gets_written(
    runner, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--connection-name", "personal"],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "changed the default connection to personal" in result.output
    assert set(written["connections"]) == {"keypair", "personal"}
    assert written["connections"]["personal"]["user"] == "JDOE"
    assert written["connections"]["personal"]["account"] == "myorg-myacct"
    assert written["default_connection_name"] == "personal"


def test_a_blank_connection_name_writes_nothing(runner, config_file, monkeypatch):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--connection-name", "   "],
            )
        after = path.read_text()

    assert result.exit_code != 0, result.output
    assert "--connection-name" in result.output
    assert calls == []
    assert after == before


def test_an_explicit_name_owned_by_another_authenticator_stops_before_sign_in(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--connection-name", "keypair"],
            )
        after = path.read_text()

    assert result.exit_code != 0, result.output
    flat = _panel_text(result.output)
    assert "keypair" in flat
    assert "does not use Snowflake OAuth" in flat
    assert "Choose a different connection name." in flat
    assert calls == []
    assert after == before


def test_an_explicit_name_for_a_different_user_and_account_stops_after_sign_in(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    config = dedent(
        """\
        [connections.shared]
        account = "other-acct"
        user = "SSMITH"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true
        """
    )
    with config_file(config) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--connection-name", "shared"],
            )
        after = path.read_text()

    assert result.exit_code != 0, result.output
    flat = _panel_text(result.output)
    assert "shared" in flat
    assert "different user, account, role, or host" in flat
    assert "Choose a different connection name." in flat
    assert len(calls) == 1
    assert after == before
    assert calls.cache.stored == []


def test_an_explicit_name_for_another_user_on_the_same_account_writes_nothing(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    config = dedent(
        """\
        [connections.ssmith]
        account = "myorg-myacct"
        user = "SSMITH"
        role = "PUBLIC"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true
        """
    )
    with config_file(config) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--connection-name", "ssmith"],
            )
        after = path.read_text()

    assert result.exit_code != 0, result.output
    flat = _panel_text(result.output)
    assert "ssmith" in flat
    assert "different user, account, role, or host" in flat
    assert len(calls) == 1
    assert "user" not in calls[0]
    assert after == before
    assert calls.cache.stored == []


_RENAME_CONNECTION = dedent(
    """\
    default_connection_name = "work"

    [connections.work]
    account = "myorg-myacct"
    user = "JDOE"
    database = "ANALYTICS"
    schema = "PUBLIC"
    warehouse = "COMPUTE_WH"
    role = "SYSADMIN"
    authenticator = "OAUTH_AUTHORIZATION_CODE"
    client_store_temporary_credential = true

    [connections.keypair]
    account = "other-acct"
    user = "JDOE"
    authenticator = "SNOWFLAKE_JWT"
    """
)


def _tty(monkeypatch, interactive: bool) -> None:
    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.manager.is_tty_interactive",
        lambda: interactive,
    )


def test_a_terminal_rename_moves_the_default_when_the_old_name_was_the_default(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    _tty(monkeypatch, True)
    with config_file(_RENAME_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--connection-name",
                    "personal",
                ],
                input="y\n",
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "Rename connection work to personal?" in result.output
    assert "[y/N]" in result.output
    assert len(calls) == 1
    assert "work" not in written["connections"]
    personal = written["connections"]["personal"]
    assert personal["user"] == "JDOE"
    assert personal["database"] == "ANALYTICS"
    assert personal["schema"] == "PUBLIC"
    assert personal["warehouse"] == "COMPUTE_WH"
    assert personal["role"] == "SYSADMIN"
    assert personal["authenticator"] == "OAUTH_AUTHORIZATION_CODE"
    assert written["connections"]["keypair"]["authenticator"] == "SNOWFLAKE_JWT"
    assert written["default_connection_name"] == "personal"
    assert "changed the default connection to personal" in result.output


def test_accepting_a_rename_sets_the_default_when_the_old_name_was_not(
    runner, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    _tty(monkeypatch, True)
    config = dedent(
        """\
        default_connection_name = "other"

        [connections.other]
        account = "other-acct"
        user = "SSMITH"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true

        [connections.work]
        account = "myorg-myacct"
        user = "JDOE"
        database = "ANALYTICS"
        role = "SYSADMIN"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true
        """
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--connection-name",
                    "personal",
                ],
                input="y\n",
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "work" not in written["connections"]
    assert "personal" in written["connections"]
    assert written["connections"]["other"]["user"] == "SSMITH"
    assert written["default_connection_name"] == "personal"


def test_declining_a_rename_keeps_the_old_name(runner, config_file, monkeypatch):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    _tty(monkeypatch, True)
    with config_file(_RENAME_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--connection-name",
                    "personal",
                ],
                input="\n",
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "Rename connection work to personal?" in result.output
    assert "[y/N]" in result.output
    assert len(calls) == 1
    assert "user" not in calls[0]
    assert set(written["connections"]) == {"work", "keypair"}
    assert written["connections"]["work"]["database"] == "ANALYTICS"
    assert written["connections"]["work"]["user"] == "JDOE"
    assert written["default_connection_name"] == "work"
    assert "changed the default connection to work" in result.output


def test_with_no_terminal_the_original_name_stays_and_login_says_so(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    _tty(monkeypatch, False)
    with config_file(_RENAME_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--connection-name",
                    "personal",
                ],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "Kept connection name work." in result.output
    assert "A terminal is required to rename it to personal." in result.output
    assert "Rename connection" not in result.output
    assert len(calls) == 1
    assert "user" not in calls[0]
    assert set(written["connections"]) == {"work", "keypair"}
    assert written["connections"]["work"]["role"] == "SYSADMIN"
    assert written["default_connection_name"] == "work"


def test_the_same_connection_name_does_not_ask(runner, config_file, monkeypatch):
    _patch_sign_in(monkeypatch, ["JDOE"])
    _tty(monkeypatch, True)
    with config_file(_RENAME_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--connection-name",
                    "work",
                ],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "Rename connection" not in result.output
    assert "Kept connection name" not in result.output
    assert set(written["connections"]) == {"work", "keypair"}
    assert written["default_connection_name"] == "work"


def test_a_derived_name_includes_the_role_when_one_is_passed(
    runner, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE", "JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            bare = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
            with_role = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", "sysadmin"],
            )
        written = tomlkit.parse(path.read_text())

    assert bare.exit_code == 0, bare.output
    assert with_role.exit_code == 0, with_role.output
    assert "myorg-myacct-JDOE-sysadmin" in with_role.output
    assert set(written["connections"]) == {
        "keypair",
        "myorg-myacct-JDOE",
        "myorg-myacct-JDOE-sysadmin",
    }
    assert "role" not in written["connections"]["myorg-myacct-JDOE"]
    assert written["connections"]["myorg-myacct-JDOE-sysadmin"]["role"] == "sysadmin"
    assert written["default_connection_name"] == "myorg-myacct-JDOE-sysadmin"


@pytest.mark.parametrize(
    ("stored_role", "passed_role", "same_connection"),
    [
        ("SYSADMIN", "sysadmin", True),
        ('"Sys Admin"', '"Sys Admin"', True),
        ('"Sys Admin"', '"SYS ADMIN"', False),
        ('"SYSADMIN"', "SYSADMIN", False),
    ],
)
def test_an_unquoted_role_matches_without_case_and_a_quoted_role_matches_exactly(
    runner, config_file, monkeypatch, stored_role, passed_role, same_connection
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    config = dedent(
        f"""\
        [connections.work]
        account = "myorg-myacct"
        user = "JDOE"
        role = {json.dumps(stored_role)}
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true
        """
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", passed_role],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert written["connections"]["work"]["user"] == "JDOE"
    if same_connection:
        assert set(written["connections"]) == {"work"}
        assert written["connections"]["work"]["role"] == passed_role
        assert written["default_connection_name"] == "work"
        return
    assert written["connections"]["work"]["role"] == stored_role
    created_name = f"myorg-myacct-JDOE-{passed_role}"
    assert set(written["connections"]) == {"work", created_name}
    assert written["connections"][created_name]["role"] == passed_role
    assert written["default_connection_name"] == created_name


@pytest.mark.parametrize(
    ("saved_role", "role_args"),
    [
        ("SYSADMIN", ["--role", "ANALYST"]),
        ("SYSADMIN", []),
        (None, ["--role", "SYSADMIN"]),
    ],
)
def test_an_explicit_name_for_a_different_role_writes_nothing(
    runner, config_file, monkeypatch, saved_role, role_args
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    lines = [
        "[connections.work]",
        'account = "myorg-myacct"',
        'user = "JDOE"',
    ]
    if saved_role is not None:
        lines.append(f"role = {json.dumps(saved_role)}")
    lines.extend(
        [
            'authenticator = "OAUTH_AUTHORIZATION_CODE"',
            "client_store_temporary_credential = true",
        ]
    )
    config = "\n".join(lines) + "\n"
    with config_file(config) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--connection-name",
                    "work",
                    *role_args,
                ],
            )
        after = path.read_text()

    assert result.exit_code == 1, result.output
    flat = _panel_text(result.output)
    assert "work" in flat
    assert "different user, account, role, or host" in flat
    assert "Choose a different connection name." in flat
    assert len(calls) == 1
    assert after == before
    assert calls.cache.stored == []


def test_a_new_role_stores_only_the_context_this_login_names(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    host = "myorg-myacct.privatelink.snowflakecomputing.com"
    config = dedent(
        f"""\
        [connections.plain]
        account = "myorg-myacct"
        user = "JDOE"
        host = "{host}"
        warehouse = "COMPUTE_WH"
        database = "ANALYTICS"
        schema = "PUBLIC"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true
        """
    )
    with config_file(config) as path:
        before_plain = dict(tomlkit.parse(path.read_text())["connections"]["plain"])
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", "ANALYST"],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    for call in calls:
        assert call["role"] == "ANALYST"
        assert "host" not in call
        assert "warehouse" not in call
        assert "database" not in call
        assert "schema" not in call
    assert dict(written["connections"]["plain"]) == before_plain
    created = written["connections"]["myorg-myacct-JDOE-ANALYST"]
    assert created["role"] == "ANALYST"
    assert "host" not in created
    assert "warehouse" not in created
    assert "database" not in created
    assert "schema" not in created


@pytest.mark.parametrize(
    ("args", "updated", "untouched"),
    [
        (["--role", "SYSADMIN"], "work", "plain"),
        ([], "plain", "work"),
    ],
)
def test_a_saved_connection_matches_by_its_stored_role(
    runner, config_file, monkeypatch, args, updated, untouched
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    config = dedent(
        """\
        [connections.work]
        account = "myorg-myacct"
        user = "JDOE"
        role = "SYSADMIN"
        warehouse = "COMPUTE_WH"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true

        [connections.plain]
        account = "myorg-myacct"
        user = "JDOE"
        database = "ANALYTICS"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true

        [connections.ssmith]
        account = "myorg-myacct"
        user = "SSMITH"
        role = "SYSADMIN"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true
        """
    )
    with config_file(config) as path:
        before = tomlkit.parse(path.read_text())
        before_untouched = dict(before["connections"][untouched])
        before_ssmith = dict(before["connections"]["ssmith"])
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", *args]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert set(written["connections"]) == {"work", "plain", "ssmith"}
    assert dict(written["connections"][untouched]) == before_untouched
    assert dict(written["connections"]["ssmith"]) == before_ssmith
    assert written["default_connection_name"] == updated
    assert written["connections"][updated]["user"] == "JDOE"


@pytest.mark.parametrize("role", ["[bold]X[/bold]", '"My Role"'])
def test_a_role_with_markup_or_quotes_is_printed_and_stored(
    runner, config_file, monkeypatch, role
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", role],
            )
        written = tomlkit.parse(path.read_text())

    name = f"myorg-myacct-JDOE-{role}"
    assert result.exit_code == 0, result.output
    assert f"changed the default connection to {name}" in result.output
    assert written["connections"][name]["role"] == role
    assert written["default_connection_name"] == name


@pytest.mark.parametrize(
    ("role", "extra", "exit_code"),
    [
        ("", [], 1),
        ("   ", [], 1),
        ("", ["--enhanced-exit-codes"], 2),
    ],
)
def test_a_blank_role_writes_nothing(
    runner, config_file, monkeypatch, role, extra, exit_code
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                ["auth", "login", "myorg-myacct", "--role", role, *extra],
            )
        after = path.read_text()

    assert result.exit_code == exit_code, result.output
    assert "Role is blank. Enter a role, or omit --role." in result.output
    assert calls == []
    assert after == before


# ---- one sign-in on connector 4 -------------------------------------------

_SINGLE_SIGN_IN_BASE = {
    "account": "myorg-myacct",
    "authenticator": "OAUTH_AUTHORIZATION_CODE",
    "application": "SNOWCLI.AUTH.LOGIN",
    "client_store_temporary_credential": False,
    "oauth_scope": "refresh_token",
    "oauth_enable_refresh_tokens": True,
}


def _access_key(user: str = "JDOE", host: str = _IDP_HOST) -> TokenKey:
    return TokenKey(user, host, TokenType.OAUTH_ACCESS_TOKEN)


def _refresh_key(user: str = "JDOE", host: str = _IDP_HOST) -> TokenKey:
    return TokenKey(user, host, TokenType.OAUTH_REFRESH_TOKEN)


@pytest.mark.parametrize(
    ("config", "args", "extra_kwargs"),
    [
        pytest.param(_OTHER_CONNECTION, [], {}, id="first-login"),
        pytest.param(
            _SAVED_LOCAL_OAUTH,
            ["--role", "SYSADMIN"],
            {
                "role": "SYSADMIN",
                "oauth_scope": "refresh_token session:role:SYSADMIN",
                "validate_default_parameters": True,
            },
            id="repeat-login-with-a-cached-session",
        ),
        pytest.param(
            _OTHER_CONNECTION,
            [
                "--role",
                "ANALYST",
                "--warehouse",
                "WH",
                "--database",
                "DB",
                "--schema",
                "SC",
            ],
            {
                "role": "ANALYST",
                "oauth_scope": "refresh_token session:role:ANALYST",
                "warehouse": "WH",
                "database": "DB",
                "schema": "SC",
                "validate_default_parameters": True,
            },
            id="role-warehouse-database-and-schema",
        ),
    ],
)
def test_login_connects_once_with_no_user_and_no_caching(
    runner, config_file, monkeypatch, token_cache, config, args, extra_kwargs
):
    """AC-1: one connect, no user, no caching. The kwargs match the old caching connect."""
    _connector_version(monkeypatch, "4.8.1")
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    # A session for this user is already cached from an earlier login. Login
    # never reads it, so the connect is the same.
    token_cache.stored.append((_access_key(), "old-access-token"))
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", *args]
            )

    assert result.exit_code == 0, result.output
    assert calls == [{**_SINGLE_SIGN_IN_BASE, **extra_kwargs}]


def test_login_asks_for_the_redirect_url_once_when_there_is_no_browser(
    runner, config_file, monkeypatch
):
    """AC-1, paste path: the connector's own prompt is the only one, and it runs once."""
    _connector_version(monkeypatch, "4.8.1")
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    pasted: list[str] = []
    real_connect = snowflake.connector.connect

    def connect_without_a_browser(**kwargs):
        connection = real_connect(**kwargs)
        pasted.append(input("Enter the URL the OAuth flow redirected you to: "))
        return connection

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect_without_a_browser,
    )
    monkeypatch.setattr("builtins.input", lambda _prompt="": "http://localhost/?code=x")
    monkeypatch.setattr(webbrowser, "open", lambda *_a, **_k: False)
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert pasted == ["http://localhost/?code=x"]
    assert "Enter user" not in result.output


@pytest.mark.parametrize(
    ("username", "current_user", "stored_user"),
    [
        pytest.param(_SAME_AS_USER, "JDOE", "JDOE", id="response-username"),
        pytest.param("J_DOE", "JDOE", "J_DOE", id="login-name-beats-current-user"),
        pytest.param(None, "JDOE", "JDOE", id="no-username-field"),
        pytest.param("", "JDOE", "JDOE", id="blank-username"),
        pytest.param("   ", "JDOE", "JDOE", id="whitespace-username"),
    ],
)
def test_the_stored_user_is_the_token_response_username_or_current_user(
    runner, config_file, monkeypatch, username, current_user, stored_user
):
    """AC-2: the login name, else CURRENT_USER() on the same connection. One connect."""
    calls = _patch_sign_in(monkeypatch, [current_user], username=username)
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    name = f"myorg-myacct-{stored_user}"
    assert written["connections"][name]["user"] == stored_user
    assert written["default_connection_name"] == name


@pytest.mark.parametrize(
    ("refresh_token", "host_args", "idp_host"),
    [
        pytest.param("refresh-token-1", [], _IDP_HOST, id="access-and-refresh"),
        pytest.param(None, [], _IDP_HOST, id="no-refresh-token"),
        pytest.param(
            "refresh-token-1",
            ["--host", "myorg-myacct.privatelink.snowflakecomputing.com"],
            "myorg-myacct.privatelink.snowflakecomputing.com",
            id="idp-host-of-the-sign-in",
        ),
    ],
)
def test_login_stores_the_tokens_under_the_user_and_idp_host(
    runner, config_file, monkeypatch, refresh_token, host_args, idp_host
):
    """AC-3: store under (user, IdP host, type). Never remove."""
    calls = _patch_sign_in(monkeypatch, ["JDOE"], refresh_token=refresh_token)
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", *host_args]
            )

    assert result.exit_code == 0, result.output
    expected = [(_access_key("JDOE", idp_host), "access-token-1")]
    if refresh_token is not None:
        expected.append((_refresh_key("JDOE", idp_host), refresh_token))
    assert calls.cache.stored == expected
    assert calls.cache.removed == []


@pytest.mark.parametrize(
    "host_args", [[], ["--host", "acct.qa6.snowflakecomputing.com"]]
)
def test_a_later_command_asks_the_cache_for_the_tokens_login_stored(
    runner, config_file, monkeypatch, host_args
):
    """AC-4: user and host on the written connection build the stored cache key."""
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            login = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", *host_args]
            )
        later_calls: list[dict] = []

        def later_connect(**kwargs):
            later_calls.append(kwargs)
            raise DatabaseError(msg="stop after the later connect", errno=250001)

        monkeypatch.setattr(
            "snowflake.cli._app.snow_connector.snowflake.connector.connect",
            later_connect,
        )
        later = runner.invoke_with_config_file(
            str(path), ["sql", "-q", "select 1", "--connection", "myorg-myacct-JDOE"]
        )

    assert login.exit_code == 0, login.output
    assert later.exit_code != 0, later.output
    assert len(later_calls) == 1
    sent = later_calls[0]
    host = sent.get("host") or f"{sent['account']}.snowflakecomputing.com"
    key = TokenKey(sent["user"], host, TokenType.OAUTH_ACCESS_TOKEN)
    assert key.string_key() in calls.cache.string_keys()
    assert sent["client_store_temporary_credential"] is True


def test_a_later_command_reads_the_tokens_of_the_connection_login_wrote_without_a_host(
    runner, config_file, monkeypatch
):
    """A saved connection has a host, so login writes a new one with none.

    The token key login stores must equal the key a later command on the new
    connection reads, with no host to send. The saved connection is untouched.
    """
    config = _saved_oauth(("work", "JDOE", _PRIVATELINK, "SYSADMIN"))
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    created = "myorg-myacct-JDOE-SYSADMIN"
    with config_file(config) as path:
        with _enable_auth():
            login = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", "--role", "SYSADMIN"]
            )
        later_calls: list[dict] = []

        def later_connect(**kwargs):
            later_calls.append(kwargs)
            raise DatabaseError(msg="stop after the later connect", errno=250001)

        monkeypatch.setattr(
            "snowflake.cli._app.snow_connector.snowflake.connector.connect",
            later_connect,
        )
        later = runner.invoke_with_config_file(
            str(path), ["sql", "-q", "select 1", "--connection", created]
        )

    assert login.exit_code == 0, login.output
    assert later.exit_code != 0, later.output
    sent = later_calls[0]
    assert "host" not in sent
    key = TokenKey(
        sent["user"],
        f"{sent['account']}.snowflakecomputing.com",
        TokenType.OAUTH_ACCESS_TOKEN,
    )
    assert key.string_key() in calls.cache.string_keys()
    assert calls.cache.removed == []


def test_a_connection_on_another_host_is_not_matched_by_the_sign_in_host(
    runner, config_file, monkeypatch
):
    """AC-5: a login on a new host writes a new connection and tokens for that host."""
    new_host = "myorg-myacct.snowflakecomputing.mil"
    config = _saved_oauth(("work", "JDOE", _PRIVATELINK, "SYSADMIN"))
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--host",
                    new_host,
                ],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert calls[0]["host"] == new_host
    assert written["connections"]["work"]["host"] == _PRIVATELINK
    assert written["connections"]["myorg-myacct-JDOE-SYSADMIN"]["host"] == new_host
    assert calls.cache.stored[0][0] == _access_key("JDOE", new_host)


@pytest.mark.parametrize(
    ("extra", "exit_code"),
    [([], 1), (["--enhanced-exit-codes"], 3)],
)
def test_a_failed_sign_in_exits_nonzero_and_caches_nothing(
    runner, config_file, monkeypatch, token_cache, extra, exit_code
):
    """AC-6: the failure message, the exit code, an unchanged config, no cache entry."""

    def connect(**_kwargs):
        raise SnowflakeError("The account refused the sign-in.")

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect,
    )
    with config_file(_SAVED_LOCAL_OAUTH) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", *extra]
            )
        after = path.read_text()

    assert result.exit_code == exit_code, result.output
    panel = _panel_text(result.output)
    assert "Sign-in failed: The account refused the sign-in." in panel
    assert "Check the account and try again." in panel
    assert after == before
    assert token_cache.stored == []


@pytest.mark.parametrize("current_user", ["", "   "])
def test_a_sign_in_with_no_user_writes_nothing(
    runner, config_file, monkeypatch, token_cache, current_user
):
    """AC-7: no username and a blank CURRENT_USER() is an error and writes nothing."""
    calls = _patch_sign_in(monkeypatch, [current_user], username=None)
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        after = path.read_text()

    assert result.exit_code == 1, result.output
    assert "Sign-in did not return a user. Try again." in _panel_text(result.output)
    assert after == before
    assert token_cache.stored == []
    assert [connection.closed for connection in calls.connections] == [True]


def test_a_failed_current_user_query_is_a_sign_in_failure_that_writes_nothing(
    runner, config_file, monkeypatch, token_cache
):
    """No username in the token response, and CURRENT_USER() fails: close, write nothing."""
    calls = _patch_sign_in(
        monkeypatch,
        ["JDOE"],
        username=None,
        query_error=SnowflakeError("The query was refused."),
    )
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        after = path.read_text()

    assert result.exit_code == 1, result.output
    assert "Sign-in failed: The query was refused." in _panel_text(result.output)
    assert after == before
    assert token_cache.stored == []
    assert [connection.closed for connection in calls.connections] == [True]


def test_ctrl_c_while_reading_the_session_user_is_a_cancelled_sign_in(
    runner, config_file, monkeypatch, token_cache
):
    """Ctrl+C after the browser step, during CURRENT_USER(): same message, connection closed."""
    calls = _patch_sign_in(
        monkeypatch, ["JDOE"], username=None, query_error=KeyboardInterrupt()
    )
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        after = path.read_text()

    assert result.exit_code == 1, result.output
    assert "Sign-in failed: Sign-in was cancelled." in _panel_text(result.output)
    assert after == before
    assert token_cache.stored == []
    assert [connection.closed for connection in calls.connections] == [True]


_SESSION_NOT_SAVED = (
    "Could not save the sign-in session, so the next command opens the browser again."
)


def _ends_with_session_note(output: str) -> bool:
    """The note closes the message, after the sentence that says the login worked."""
    flat = " ".join(output.split())
    return flat.endswith(_SESSION_NOT_SAVED) and flat.index("Wrote connection") == 0


@pytest.mark.parametrize("silent", [[], ["--silent"]])
def test_a_token_cache_failure_still_writes_the_connection(
    runner, config_file, monkeypatch, silent
):
    """AC-9: the connection and default are written, exit 0, the note follows, no token leaks."""
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    calls.cache.error = PermissionError("keychain denied for access-token-1")
    logged: list[str] = []
    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.manager.log",
        SimpleNamespace(
            debug=lambda message, *args, **_kwargs: logged.append(message % args)
        ),
    )
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", *silent]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert written["default_connection_name"] == "myorg-myacct-JDOE"
    assert written["connections"]["myorg-myacct-JDOE"]["user"] == "JDOE"
    assert _ends_with_session_note(result.output)
    assert "Wrote connection myorg-myacct-JDOE" in result.output
    assert len(logged) == 1
    assert "PermissionError" in logged[0]
    assert "keychain denied" in logged[0]
    for token in ("access-token-1", "refresh-token-1"):
        assert token not in result.output
        assert token not in logged[0]


def test_a_cache_that_swallows_the_write_still_says_the_session_is_not_saved(
    runner, config_file, monkeypatch
):
    """The connector's caches hide their own failures, so login reads each token back."""
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    calls.cache.keeps_nothing = True
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert _ends_with_session_note(result.output)
    assert written["default_connection_name"] == "myorg-myacct-JDOE"


@pytest.mark.parametrize(
    ("extra", "exit_code"),
    [([], 1), (["--enhanced-exit-codes"], 3)],
)
def test_ctrl_c_during_sign_in_is_a_sign_in_failure_that_writes_nothing(
    runner, config_file, monkeypatch, token_cache, extra, exit_code
):
    def connect(**_kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_oauth.snowflake.connector.connect",
        connect,
    )
    original = AuthByOAuthBase.__dict__["_post_token_request"]
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", *extra]
            )
        after = path.read_text()

    assert result.exit_code == exit_code, result.output
    panel = _panel_text(result.output)
    assert "Sign-in failed: Sign-in was cancelled." in panel
    assert "Check the account and try again." in panel
    assert after == before
    assert token_cache.stored == []
    assert AuthByOAuthBase.__dict__["_post_token_request"] is original


def test_a_sign_in_whose_tokens_were_not_captured_says_the_session_is_not_saved(
    runner, config_file, monkeypatch, token_cache
):
    """The connector hook did not run, so there is nothing to cache. Login still finishes."""
    calls = _patch_sign_in(monkeypatch, ["JDOE"], capture_tokens=False)
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )

    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert _ends_with_session_note(result.output)
    assert token_cache.stored == []
    assert "changed the default connection to myorg-myacct-JDOE" in result.output


def test_a_cache_failure_note_comes_after_the_kept_name_and_success_sentences(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    calls.cache.error = OSError("denied")
    _tty(monkeypatch, False)
    with config_file(_RENAME_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--connection-name",
                    "personal",
                ],
            )

    assert result.exit_code == 0, result.output
    flat = " ".join(result.output.split())
    assert flat.index("Kept connection name work.") < flat.index("Wrote connection")
    assert flat.index("Wrote connection") < flat.index(_SESSION_NOT_SAVED)


def test_connector_5_login_keeps_the_two_sign_in_flow(
    runner, config_file, monkeypatch, token_cache
):
    """AC-10: two connects, the same fields, and nothing written to the token cache."""
    _connector_version(monkeypatch, "5.1.0")
    calls = _patch_sign_in(monkeypatch, ["JDOE", "JDOE"])
    host = "myorg-myacct.privatelink.snowflakecomputing.com"
    config = _SAVED_LOCAL_OAUTH.replace(
        'user = "JDOE"\n', f'user = "JDOE"\nhost = "{host}"\n', 1
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", "--role", "SYSADMIN"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert result.output.strip().startswith("Wrote connection work")
    assert len(calls) == 2
    assert "user" not in calls[0]
    assert calls[0]["client_store_temporary_credential"] is False
    assert calls[1]["user"] == "JDOE"
    assert calls[1]["client_store_temporary_credential"] is True
    assert "oauth_enable_refresh_tokens" not in calls[0]
    assert dict(written["connections"]["work"]) == {
        "account": "myorg-myacct",
        "user": "JDOE",
        "host": host,
        "database": "ANALYTICS",
        "schema": "PUBLIC",
        "warehouse": "COMPUTE_WH",
        "role": "SYSADMIN",
        "authenticator": "OAUTH_AUTHORIZATION_CODE",
        "client_store_temporary_credential": True,
        "oauth_scope": "refresh_token session:role:SYSADMIN",
    }
    assert token_cache.stored == []


def test_connector_5_keeps_the_stored_host_of_a_matched_connection(
    runner, config_file, monkeypatch
):
    """AC-10: connector 5 still stores the host a matching connection already has."""
    _connector_version(monkeypatch, "5.1.0")
    calls = _patch_sign_in(monkeypatch, ["JDOE", "JDOE"])
    old_host = "myorg-myacct.privatelink.snowflakecomputing.com"
    other = "other.privatelink.snowflakecomputing.com"
    config = dedent(
        f"""\
        [connections.work]
        account = "myorg-myacct"
        user = "JDOE"
        host = "{old_host}"
        role = "SYSADMIN"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true

        [connections.analyst]
        account = "myorg-myacct"
        user = "JDOE"
        host = "{other}"
        role = "ANALYST"
        authenticator = "OAUTH_AUTHORIZATION_CODE"
        client_store_temporary_credential = true
        """
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", "--role", "SYSADMIN"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "host" not in calls[0]
    assert calls[1]["host"] == old_host
    assert written["connections"]["work"]["host"] == old_host


def _login_on_connector_5(runner, config_file, monkeypatch, config, *args):
    """Log in as JDOE on connector 5: two connects. Returns the connects and the config."""
    _connector_version(monkeypatch, "5.1.0")
    calls = _patch_sign_in(monkeypatch, ["JDOE", "JDOE"])
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", *args]
            )
        written = tomlkit.parse(path.read_text())
    assert result.exit_code == 0, result.output
    assert len(calls) == 2
    return calls, written


def test_connector_5_new_connection_takes_the_host_this_user_already_uses(
    runner, config_file, monkeypatch
):
    """AC-10: both connects and the new connection use the host JDOE's connections share."""
    config = _saved_oauth(("work", "JDOE", _PRIVATELINK, "SYSADMIN"))
    calls, written = _login_on_connector_5(runner, config_file, monkeypatch, config)

    assert calls[0]["host"] == _PRIVATELINK
    assert calls[1]["host"] == _PRIVATELINK
    assert written["connections"]["myorg-myacct-JDOE"]["host"] == _PRIVATELINK


def test_connector_5_does_not_copy_another_persons_host_to_a_new_connection(
    runner, config_file, monkeypatch
):
    """AC-10: the first connect may use a shared host, the connection that caches does not."""
    config = _saved_oauth(("ssmith", "SSMITH", _PRIVATELINK, "PUBLIC"))
    calls, written = _login_on_connector_5(runner, config_file, monkeypatch, config)

    assert calls[0]["host"] == _PRIVATELINK
    assert "host" not in calls[1]
    assert "host" not in written["connections"]["myorg-myacct-JDOE"]
    assert written["connections"]["ssmith"]["host"] == _PRIVATELINK


def test_connector_5_uses_the_account_named_host_when_saved_hosts_differ(
    runner, config_file, monkeypatch
):
    """AC-10: no shared host, so the connection named for the account decides."""
    config = _saved_oauth(
        ("myorg-myacct", "JDOE", _PRIVATELINK, "SYSADMIN"),
        ("ssmith", "SSMITH", _OTHER_PRIVATELINK, "PUBLIC"),
    )
    calls, written = _login_on_connector_5(runner, config_file, monkeypatch, config)

    assert calls[0]["host"] == _PRIVATELINK
    assert calls[1]["host"] == _PRIVATELINK
    assert written["connections"]["myorg-myacct-JDOE"]["host"] == _PRIVATELINK
    assert written["connections"]["ssmith"]["host"] == _OTHER_PRIVATELINK


def test_connector_5_uses_the_host_of_an_account_named_connection_of_another_kind(
    runner, config_file, monkeypatch
):
    """AC-10: a key-pair connection named for the account still supplies the host."""
    config = dedent(
        f"""\
        [connections.myorg-myacct]
        account = "myorg-myacct"
        user = "SVC"
        host = "{_PRIVATELINK}"
        authenticator = "SNOWFLAKE_JWT"
        """
    )
    calls, written = _login_on_connector_5(runner, config_file, monkeypatch, config)

    assert calls[0]["host"] == _PRIVATELINK
    assert calls[1]["host"] == _PRIVATELINK
    assert written["connections"]["myorg-myacct-JDOE"]["host"] == _PRIVATELINK


def test_connector_5_takes_this_users_host_when_saved_hosts_differ(
    runner, config_file, monkeypatch
):
    """AC-10: no shared host and no account-named connection, so the first connect
    has no host and the connect that caches takes the host this user already uses."""
    config = _saved_oauth(
        ("jdoe", "JDOE", _PRIVATELINK, "SYSADMIN"),
        ("ssmith", "SSMITH", _OTHER_PRIVATELINK, "PUBLIC"),
    )
    calls, written = _login_on_connector_5(runner, config_file, monkeypatch, config)

    assert "host" not in calls[0]
    assert calls[1]["host"] == _PRIVATELINK
    assert written["connections"]["myorg-myacct-JDOE"]["host"] == _PRIVATELINK
    assert written["connections"]["ssmith"]["host"] == _OTHER_PRIVATELINK


def test_connector_5_omitted_role_is_not_filled_in_from_a_saved_connection(
    runner, config_file, monkeypatch
):
    """AC-10: no role on either connect, and the role-less connection is its own."""
    config = _saved_oauth(("work", "JDOE", None, "SYSADMIN"))
    calls, written = _login_on_connector_5(runner, config_file, monkeypatch, config)

    for call in calls:
        assert "role" not in call
        assert call["oauth_scope"] == "refresh_token"
    assert "role" not in written["connections"]["myorg-myacct-JDOE"]
    assert written["connections"]["work"]["role"] == "SYSADMIN"


def test_connector_5_passed_role_reaches_both_connects(
    runner, config_file, monkeypatch
):
    """AC-10: the role is sent, with its scope, on the discovery and caching connects."""
    config = _saved_oauth(("other", "SSMITH", None, "PUBLIC"))
    calls, written = _login_on_connector_5(
        runner, config_file, monkeypatch, config, "--role", "SYSADMIN"
    )

    for call in calls:
        assert call["role"] == "SYSADMIN"
        assert call["oauth_scope"] == "refresh_token session:role:SYSADMIN"
    assert written["connections"]["myorg-myacct-JDOE-SYSADMIN"]["role"] == "SYSADMIN"


def test_connector_5_host_flag_reaches_both_connects_and_the_connection(
    runner, config_file, monkeypatch
):
    """AC-10: an explicit host wins over every saved host."""
    config = _saved_oauth(("work", "JDOE", _PRIVATELINK, "SYSADMIN"))
    calls, written = _login_on_connector_5(
        runner, config_file, monkeypatch, config, "--host", _OTHER_PRIVATELINK
    )

    assert calls[0]["host"] == _OTHER_PRIVATELINK
    assert calls[1]["host"] == _OTHER_PRIVATELINK
    assert written["connections"]["myorg-myacct-JDOE"]["host"] == _OTHER_PRIVATELINK
    assert written["connections"]["work"]["host"] == _PRIVATELINK


@pytest.mark.parametrize(
    "username",
    [
        "[bold]X[/bold]",
        "[/x]",
        'A"B',
    ],
)
def test_a_username_with_markup_or_quotes_prints_literally_and_is_a_valid_name(
    runner, config_file, monkeypatch, username
):
    """AC-14: markup prints as typed and the name stays a valid TOML table name."""
    _patch_sign_in(monkeypatch, [username])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    name = f"myorg-myacct-{username}"
    assert result.exit_code == 0, result.output
    assert f"changed the default connection to {name}" in result.output
    assert written["connections"][name]["user"] == username
    assert written["default_connection_name"] == name


def test_a_username_with_ansi_escapes_is_not_printed_raw(
    runner, config_file, monkeypatch
):
    username = "JDOE\x1b[31m"
    _patch_sign_in(monkeypatch, [username])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "\x1b" not in result.output
    assert written["connections"][f"myorg-myacct-{username}"]["user"] == username


_NOT_SUPPORTED_ON_WINDOWS = "not supported on Windows"


def _set_platform_and_connector(monkeypatch, *, windows: bool, connector: str) -> None:
    monkeypatch.setattr(
        "snowflake.cli._plugins.auth.connector_adapter.IS_WINDOWS", windows
    )
    _connector_version(monkeypatch, connector)


@pytest.mark.parametrize(
    "args",
    [["auth", "login", "myorg-myacct"], ["auth", "login"]],
    ids=["with-account", "without-account"],
)
@pytest.mark.parametrize("silent", [[], ["--silent"]], ids=["default", "silent"])
@pytest.mark.parametrize("connector", ["4.8.1", "5.1.0"])
def test_login_is_blocked_on_windows(
    runner, config_file, monkeypatch, token_cache, args, silent, connector
):
    """AC-1, AC-3, AC-8: exit 1, a static message, nothing prompted, opened or written."""
    _set_platform_and_connector(monkeypatch, windows=True, connector=connector)
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    opened: list[str] = []
    monkeypatch.setattr(webbrowser, "open", lambda *a, **k: opened.append("open"))
    monkeypatch.setattr(
        webbrowser, "open_new", lambda *a, **k: opened.append("open_new")
    )
    with config_file(_OTHER_CONNECTION) as path:
        before = path.read_text()
        with _enable_auth():
            result = runner.invoke_with_config_file(str(path), [*args, *silent])
        after = path.read_text()

    assert result.exit_code == 1, result.output
    message = _panel_text(result.output)
    assert _NOT_SUPPORTED_ON_WINDOWS in message
    for leaked in ("connector", "4.x", "backport", "WSL", "authenticator"):
        assert leaked.lower() not in message.lower()
    assert "Enter account" not in result.output
    assert calls == []
    assert opened == []
    assert token_cache.stored == []
    assert token_cache.removed == []
    assert after == before


@pytest.mark.parametrize("connector", ["4.8.1", "5.1.0"])
def test_login_is_not_blocked_off_windows(runner, config_file, monkeypatch, connector):
    """AC-4: other platforms behave as before, including the account prompt."""
    _set_platform_and_connector(monkeypatch, windows=False, connector=connector)
    users = ["JDOE"] if connector.startswith("4") else ["JDOE", "JDOE"]
    _patch_sign_in(monkeypatch, users)
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login"], input="myorg-myacct\n"
            )

    assert result.exit_code == 0, result.output
    assert "Enter account" in result.output
    assert _NOT_SUPPORTED_ON_WINDOWS not in _panel_text(result.output)


def test_auth_list_is_not_blocked_on_windows(runner, config_file, monkeypatch):
    """AC-6."""
    _set_platform_and_connector(monkeypatch, windows=True, connector="4.8.1")
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(str(path), ["auth", "list"])

    assert result.exit_code == 0, result.output
    assert _NOT_SUPPORTED_ON_WINDOWS not in _panel_text(result.output)


@pytest.mark.parametrize(
    ("windows", "connector", "expected"),
    [
        (True, "4.8.1", True),
        (True, "5.1.0", True),
        (False, "4.8.1", False),
        (False, "5.1.0", False),
    ],
)
def test_one_adapter_predicate_decides_the_block(
    monkeypatch, windows, connector, expected
):
    """AC-7."""
    _set_platform_and_connector(monkeypatch, windows=windows, connector=connector)

    assert connector_adapter.login_unsupported_on_this_platform() is expected


def test_the_login_command_asks_the_adapter_predicate(runner, config_file, monkeypatch):
    """AC-7: the command holds no platform condition of its own."""
    monkeypatch.setattr(
        connector_adapter, "login_unsupported_on_this_platform", lambda: True
    )
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )

    assert result.exit_code == 1, result.output
    assert _NOT_SUPPORTED_ON_WINDOWS in _panel_text(result.output)
    assert calls == []


@pytest.mark.parametrize(
    ("windows", "connector"),
    [(True, "4.8.1"), (False, "4.8.1"), (True, "5.1.0")],
)
def test_login_help_says_it_is_not_supported_on_windows_everywhere(
    runner, monkeypatch, windows, connector
):
    """AC-2, AC-3: a static sentence on every platform and connector, with no reason."""
    _set_platform_and_connector(monkeypatch, windows=windows, connector=connector)
    with _enable_auth():
        result = runner.invoke(["auth", "login", "--help"])

    assert result.exit_code == 0, result.output
    flat = _panel_text(result.output)
    assert _NOT_SUPPORTED_ON_WINDOWS in flat
    for leaked in ("connector", "4.x", "backport", "WSL"):
        assert leaked.lower() not in flat.lower()


_DEFAULT_IS_OTHER = dedent(
    """\
    default_connection_name = "keypair"

    [connections.keypair]
    account = "other-acct"
    user = "JDOE"
    authenticator = "SNOWFLAKE_JWT"
    """
)

_NOT_CHANGED = "The default connection was not changed."


def test_no_default_writes_a_new_connection_and_leaves_the_default(
    runner, config_file, monkeypatch
):
    _connector_version(monkeypatch, "4.8.1")
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_DEFAULT_IS_OTHER) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", "--no-default"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "Wrote connection myorg-myacct-JDOE to" in result.output
    assert _NOT_CHANGED in result.output
    assert "changed the default connection" not in result.output
    assert written["default_connection_name"] == "keypair"
    assert written["connections"]["myorg-myacct-JDOE"]["user"] == "JDOE"
    assert len(calls.cache.stored) > 0


def test_no_default_does_not_set_a_default_when_none_was_set(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_OTHER_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct", "--no-default"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "myorg-myacct-JDOE" in written["connections"]
    assert "default_connection_name" not in written
    assert _NOT_CHANGED in result.output
    assert len(calls.cache.stored) > 0


def test_no_default_updates_an_existing_connection_and_leaves_the_default(
    runner, config_file, monkeypatch
):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    config = _RENAME_CONNECTION.replace(
        'default_connection_name = "work"', 'default_connection_name = "keypair"'
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--database",
                    "OTHER_DB",
                    "--no-default",
                ],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert _NOT_CHANGED in result.output
    assert set(written["connections"]) == {"work", "keypair"}
    assert written["connections"]["work"]["database"] == "OTHER_DB"
    assert written["default_connection_name"] == "keypair"
    assert len(calls.cache.stored) > 0


def test_no_default_works_with_a_connection_name(runner, config_file, monkeypatch):
    calls = _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_DEFAULT_IS_OTHER) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--connection-name",
                    "personal",
                    "--no-default",
                ],
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "Wrote connection personal to" in result.output
    assert _NOT_CHANGED in result.output
    assert "personal" in written["connections"]
    assert written["default_connection_name"] == "keypair"
    assert len(calls.cache.stored) > 0


def test_no_default_leaves_another_default_alone_after_a_rename(
    runner, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    _tty(monkeypatch, True)
    config = _RENAME_CONNECTION.replace(
        'default_connection_name = "work"', 'default_connection_name = "keypair"'
    )
    with config_file(config) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--connection-name",
                    "personal",
                    "--no-default",
                ],
                input="y\n",
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "personal" in written["connections"]
    assert "work" not in written["connections"]
    assert written["default_connection_name"] == "keypair"
    assert "You passed --no-default, but work" not in result.output


def test_no_default_follows_a_confirmed_rename_of_the_default(
    runner, config_file, monkeypatch, caplog
):
    caplog.set_level("INFO", logger="snowflake.cli._plugins.auth.manager")
    _patch_sign_in(monkeypatch, ["JDOE"])
    _tty(monkeypatch, True)
    with config_file(_RENAME_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--connection-name",
                    "personal",
                    "--no-default",
                ],
                input="y\n",
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    flat = " ".join(result.output.split())
    assert (
        "Rename connection work to personal? You passed --no-default, but work "
        "is the default connection. If you rename it, the default becomes personal."
    ) in flat
    assert "and updated the default connection accordingly." in flat
    assert _NOT_CHANGED not in flat
    assert (
        "--no-default was passed, but connection work was renamed to personal"
        in caplog.text
    )
    assert set(written["connections"]) == {"personal", "keypair"}
    assert written["default_connection_name"] == "personal"


def test_no_default_keeps_the_default_when_the_rename_is_declined(
    runner, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    _tty(monkeypatch, True)
    with config_file(_RENAME_CONNECTION) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path),
                [
                    "auth",
                    "login",
                    "myorg-myacct",
                    "--role",
                    "SYSADMIN",
                    "--connection-name",
                    "personal",
                    "--no-default",
                ],
                input="n\n",
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert set(written["connections"]) == {"work", "keypair"}
    assert written["default_connection_name"] == "work"
    assert _NOT_CHANGED in result.output


def test_login_without_no_default_still_changes_the_default(
    runner, config_file, monkeypatch
):
    _patch_sign_in(monkeypatch, ["JDOE"])
    with config_file(_DEFAULT_IS_OTHER) as path:
        with _enable_auth():
            result = runner.invoke_with_config_file(
                str(path), ["auth", "login", "myorg-myacct"]
            )
        written = tomlkit.parse(path.read_text())

    assert result.exit_code == 0, result.output
    assert "changed the default connection to myorg-myacct-JDOE" in result.output
    assert _NOT_CHANGED not in result.output
    assert written["default_connection_name"] == "myorg-myacct-JDOE"


def test_login_help_describes_no_default(runner):
    with _enable_auth():
        result = runner.invoke(["auth", "login", "--help"])

    assert result.exit_code == 0, result.output
    flat = _panel_text(result.output)
    assert "--no-default" in result.output
    assert "Leave the default connection unchanged." in flat
    assert "to leave the default connection unchanged." in flat
