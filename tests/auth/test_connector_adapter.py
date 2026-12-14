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

"""Login's single sign-in on connector 4 reads private connector internals.

These tests run against the installed connector, with no mock of its classes,
so they fail when a connector release changes what the capture depends on.
"""

from __future__ import annotations

import inspect
import json
from types import SimpleNamespace

import pytest
import snowflake.connector
from snowflake.cli._plugins.auth import connector_adapter
from snowflake.cli._plugins.auth.connector_adapter import (
    SessionNotCapturedError,
    SessionNotStoredError,
    SessionTokens,
    connect_capturing_session,
    store_session_tokens,
)
from snowflake.connector.auth._oauth_base import AuthByOAuthBase
from snowflake.connector.auth.oauth_code import AuthByOauthCode
from snowflake.connector.token_cache import TokenCache, TokenKey, TokenType

pytestmark = pytest.mark.skipif(
    connector_adapter.IS_V5_DRIVER,
    reason="The capture reads connector 4 internals.",
)

_HOST = "myorg-myacct.snowflakecomputing.com"


def test_the_token_cache_key_shape_is_what_login_stores_under():
    """AC-15: a later connect(user, host) reads HOST:USER:TOKEN_TYPE."""
    assert (
        TokenKey("u", "h", TokenType.OAUTH_ACCESS_TOKEN).string_key()
        == "H:U:OAUTH_ACCESS_TOKEN"
    )
    assert (
        TokenKey("u", "h", TokenType.OAUTH_REFRESH_TOKEN).string_key()
        == "H:U:OAUTH_REFRESH_TOKEN"
    )
    assert list(inspect.signature(TokenCache.store).parameters) == [
        "self",
        "key",
        "token",
    ]
    assert callable(TokenCache.make)


def test_the_connector_hooks_the_capture_depends_on_exist():
    """AC-15: the method that returns the token response, and where the host lives."""
    post_token_request = AuthByOAuthBase._post_token_request  # noqa: SLF001
    assert list(inspect.signature(post_token_request).parameters) == [
        "self",
        "connection",
        "fields",
    ]
    auth = _real_authenticator()
    assert auth._idp_host == _HOST  # noqa: SLF001
    # The capture patches the base class. A subclass override would bypass it.
    assert "_post_token_request" not in vars(AuthByOauthCode)
    assert "_post_token_request" in inspect.getsource(
        AuthByOAuthBase._get_request_token_response  # noqa: SLF001
    )


def _real_authenticator() -> AuthByOauthCode:
    return AuthByOauthCode(
        application="SNOWCLI.AUTH.LOGIN",
        client_id="LOCAL_APPLICATION",
        client_secret="LOCAL_APPLICATION",
        authentication_url=f"https://{_HOST}/oauth/authorize",
        token_request_url=f"https://{_HOST}/oauth/token-request",
        redirect_uri="http://localhost:8001",
        scope="refresh_token",
        host=_HOST,
        refresh_token_enabled=True,
    )


def _connection_for_token_request() -> SimpleNamespace:
    return SimpleNamespace(
        login_timeout=60,
        proxy_host=None,
        proxy_port=None,
        proxy_user=None,
        proxy_password=None,
        _backoff_generator=None,
    )


def _fake_idp_response(monkeypatch, body: bytes, status: int = 200) -> None:
    monkeypatch.setattr(
        "snowflake.connector.vendored.urllib3.PoolManager.request_encode_body",
        lambda *_args, **_kwargs: SimpleNamespace(status=status, data=body),
    )
    for variable in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
        monkeypatch.delenv(variable, raising=False)


def test_the_capture_reads_the_real_token_response(monkeypatch):
    """The username, both tokens and the IdP host come out of the connector's own flow."""
    body = {
        "access_token": "access-1",
        "refresh_token": "refresh-1",
        "username": " JDOE ",
    }
    _fake_idp_response(monkeypatch, json.dumps(body).encode())

    def connect(**_kwargs):
        auth = _real_authenticator()
        access, refresh = auth._get_request_token_response(  # noqa: SLF001
            _connection_for_token_request(), {"grant_type": "authorization_code"}
        )
        # The connector's own result is unchanged by the capture.
        assert (access, refresh) == ("access-1", "refresh-1")
        return "connection"

    monkeypatch.setattr(snowflake.connector, "connect", connect)

    connection, tokens = connect_capturing_session({"account": "a"})

    assert connection == "connection"
    assert tokens.access_token == "access-1"
    assert tokens.refresh_token == "refresh-1"
    assert tokens.username == "JDOE"
    assert tokens.idp_host == _HOST


@pytest.mark.parametrize(
    "body",
    [b"not json", b"[]", b'{"refresh_token": "r"}', b'{"access_token": 5}'],
)
def test_a_malformed_token_response_captures_nothing(monkeypatch, body):
    _fake_idp_response(monkeypatch, body)

    def connect(**_kwargs):
        # The connector reports the bad response itself. Only the capture is checked.
        _real_authenticator()._post_token_request(  # noqa: SLF001
            _connection_for_token_request(), {"grant_type": "authorization_code"}
        )
        return "connection"

    monkeypatch.setattr(snowflake.connector, "connect", connect)

    _connection, tokens = connect_capturing_session({"account": "a"})

    assert tokens.access_token is None
    assert tokens.refresh_token is None


@pytest.mark.parametrize("raises", [False, True])
def test_the_connector_patch_is_undone_after_connect(monkeypatch, raises):
    original = AuthByOAuthBase.__dict__["_post_token_request"]

    def connect(**_kwargs):
        assert AuthByOAuthBase.__dict__["_post_token_request"] is not original
        if raises:
            raise snowflake.connector.errors.Error("rejected")
        return "connection"

    monkeypatch.setattr(snowflake.connector, "connect", connect)

    if raises:
        with pytest.raises(snowflake.connector.errors.Error):
            connect_capturing_session({})
    else:
        connect_capturing_session({})

    assert AuthByOAuthBase.__dict__["_post_token_request"] is original


class _Recorder:
    def __init__(self, keeps_nothing: bool = False):
        self.stored: list[tuple[str, str]] = []
        self.removed: list[object] = []
        self.keeps_nothing = keeps_nothing

    def store(self, key, token):
        self.stored.append((key.string_key(), token))

    def retrieve(self, key):
        if self.keeps_nothing:
            return None
        return dict(self.stored).get(key.string_key())

    def remove(self, key):
        self.removed.append(key)


def test_store_session_tokens_writes_the_keys_a_later_connect_reads(monkeypatch):
    cache = _Recorder()
    monkeypatch.setattr(TokenCache, "make", staticmethod(lambda *_a, **_k: cache))
    tokens = SessionTokens("access-1", "refresh-1", "JDOE", _HOST)

    store_session_tokens("jdoe", tokens)

    assert cache.stored == [
        (f"{_HOST.upper()}:JDOE:OAUTH_ACCESS_TOKEN", "access-1"),
        (f"{_HOST.upper()}:JDOE:OAUTH_REFRESH_TOKEN", "refresh-1"),
    ]
    assert cache.removed == []


@pytest.mark.parametrize(
    "tokens",
    [
        SessionTokens(None, None, "JDOE", _HOST),
        SessionTokens("access-1", None, "JDOE", None),
    ],
)
def test_store_session_tokens_refuses_an_incomplete_capture(monkeypatch, tokens):
    cache = _Recorder()
    monkeypatch.setattr(TokenCache, "make", staticmethod(lambda *_a, **_k: cache))

    with pytest.raises(SessionNotCapturedError):
        store_session_tokens("JDOE", tokens)

    assert cache.stored == []


def test_store_session_tokens_notices_a_cache_that_keeps_nothing(monkeypatch):
    """The connector's caches swallow write errors, so the tokens are read back."""
    cache = _Recorder(keeps_nothing=True)
    monkeypatch.setattr(TokenCache, "make", staticmethod(lambda *_a, **_k: cache))
    tokens = SessionTokens("access-1", "refresh-1", "JDOE", _HOST)

    with pytest.raises(SessionNotStoredError):
        store_session_tokens("JDOE", tokens)


def test_session_tokens_never_show_their_values():
    tokens = SessionTokens("access-1", "refresh-1", "JDOE", _HOST)

    assert "access-1" not in repr(tokens)
    assert "refresh-1" not in repr(tokens)
    assert tokens.redact("denied for access-1 and refresh-1") == (
        "denied for *** and ***"
    )
