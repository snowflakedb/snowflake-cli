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

"""Connector calls that differ between connector 4 and the Universal Driver.

Login goes through this module for every connector API that is not the same
on both. A move to connector 5 deletes the connector 4 branch in each function.

Connector 4.8.1 cannot cache OAuth tokens for a connect that passes no user,
and it drops the token response's ``username``. On connector 4 this module
therefore captures the token response while ``connect()`` runs
(``connect_capturing_session``) and writes the tokens into the connector's own
token cache afterwards (``store_session_tokens``). The capture reads private
connector 4.8.1 internals. The ``==4.8.1`` pin bounds that risk, and a unit
test fails if the attributes it reads change. None of this runs on connector 5.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any

import snowflake.connector
from snowflake.cli.api.connector_errors import IS_V5_DRIVER
from snowflake.cli.api.constants import IS_WINDOWS

log = logging.getLogger(__name__)


def login_unsupported_on_this_platform() -> bool:
    """Whether ``snow auth login`` is blocked here. It is blocked on Windows."""
    return IS_WINDOWS


def session_user_cache_key(name: str) -> str:
    """Spelling this connector stores for the session user.

    Connector 4 uppercases the user. Connector 5 keeps a name that contains
    a double quote as written and lowercases every other name.
    """
    if IS_V5_DRIVER:
        if '"' in name:
            return name
        return name.lower()
    return name.upper()


def signs_in_once() -> bool:
    """Whether login can finish with one ``connect()``.

    Connector 4 does, through ``connect_capturing_session``. Connector 5 has
    no such API yet, so login signs in twice there.
    """
    return not IS_V5_DRIVER


class SessionNotCapturedError(Exception):
    """The token response of the sign-in could not be read.

    Internal. Login turns it into a note on its success message.
    """


class SessionNotStoredError(Exception):
    """The connector's token cache did not keep the tokens it was given.

    Internal. Login turns it into a note on its success message.
    """


# OAuth values that can appear in a connector error, such as a pasted redirect
# URL (``?code=...&state=...``). ``\b`` keeps ``error_code=`` and ``sqlstate=``
# out of the match.
_OAUTH_PARAMETER = re.compile(
    r"\b(code|state|code_verifier|access_token|refresh_token|id_token"
    r"|client_secret)=[^&\s'\"<>]+",
    re.IGNORECASE,
)


def redact_oauth_parameters(text: str) -> str:
    """``text`` with OAuth query values masked, for an error or a log line."""
    return _OAUTH_PARAMETER.sub(lambda match: f"{match.group(1)}=***", text)


@dataclass
class SessionTokens:
    """What one OAuth sign-in returned. Held in memory until it is stored.

    The tokens never reach a log, an error, the output, or telemetry, so the
    dataclass repr leaves them out.
    """

    access_token: str | None = field(default=None, repr=False)
    refresh_token: str | None = field(default=None, repr=False)
    username: str | None = None
    idp_host: str | None = None

    def redact(self, text: str) -> str:
        """``text`` with any token value masked, for a log line."""
        for secret in (self.access_token, self.refresh_token):
            if secret:
                text = text.replace(secret, "***")
        return text


def connect_capturing_session(kwargs: dict[str, Any]) -> tuple[Any, SessionTokens]:
    """``snowflake.connector.connect(**kwargs)`` plus the token response it used.

    Connector 4 needs a user to build the token cache key, so a connect with
    no user caches nothing and forgets the tokens before it returns. Reading
    the response here keeps the tokens, and the ``username`` field the
    connector parses and drops. The connector patch lasts only for this call.
    """
    # Connector 4 only. These modules do not exist on connector 5.
    from snowflake.connector.auth._oauth_base import AuthByOAuthBase

    tokens = SessionTokens()
    original = AuthByOAuthBase._post_token_request  # noqa: SLF001

    def capture(self, connection, fields):
        response = original(self, connection, fields)
        _record_token_response(tokens, getattr(self, "_idp_host", None), response)
        return response

    AuthByOAuthBase._post_token_request = capture  # type: ignore[method-assign]  # noqa: SLF001
    try:
        connection = snowflake.connector.connect(**kwargs)
    finally:
        AuthByOAuthBase._post_token_request = original  # type: ignore[method-assign]  # noqa: SLF001
    return connection, tokens


def _record_token_response(tokens: SessionTokens, idp_host: Any, response: Any) -> None:
    """Remember the last well-formed token response, ignoring anything else."""
    try:
        body = json.loads(response.data)
    except (AttributeError, TypeError, ValueError):
        return
    if not isinstance(body, dict) or not isinstance(body.get("access_token"), str):
        return
    tokens.access_token = body["access_token"]
    refresh_token = body.get("refresh_token")
    tokens.refresh_token = refresh_token if isinstance(refresh_token, str) else None
    username = body.get("username")
    tokens.username = username.strip() if isinstance(username, str) else None
    tokens.idp_host = idp_host if isinstance(idp_host, str) else None


def store_session_tokens(user: str, tokens: SessionTokens) -> None:
    """Put the sign-in's tokens in the connector's token cache for ``user``.

    The keys are the ones a later ``connect(user=..., host=...)`` reads. This
    only stores. A remove followed by a store breaks the macOS Keychain ACL.

    The connector's caches swallow their own write errors, and a machine with
    no keyring gets a cache that keeps nothing. So each token is read back.
    Raises when the tokens were not captured or the cache did not keep them.
    """
    # Connector 4 only. This module does not exist on connector 5.
    from snowflake.connector import token_cache

    if not tokens.access_token or not tokens.idp_host:
        raise SessionNotCapturedError("The token response was not captured.")
    entries = [
        (
            token_cache.TokenKey(
                user, tokens.idp_host, token_cache.TokenType.OAUTH_ACCESS_TOKEN
            ),
            tokens.access_token,
        )
    ]
    if tokens.refresh_token:
        entries.append(
            (
                token_cache.TokenKey(
                    user, tokens.idp_host, token_cache.TokenType.OAUTH_REFRESH_TOKEN
                ),
                tokens.refresh_token,
            )
        )
    cache = token_cache.TokenCache.make()
    for key, token in entries:
        cache.store(key, token)
    if any(cache.retrieve(key) != token for key, token in entries):
        raise SessionNotStoredError("The token cache did not keep the session.")
