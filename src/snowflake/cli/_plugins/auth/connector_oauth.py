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

"""Local OAuth sign-in on the public connector API.

Connector calls that differ between connector 4 and the Universal Driver live
in ``connector_adapter``.

On connector 4, login connects once, including when a session is already
cached. The connect passes no user and does not cache, so the browser or paste
path can choose who is signing in. ``connector_adapter`` captures the token
response during that connect. The session user is the response's ``username``,
or ``CURRENT_USER()`` on the same connection when the response has none. The
caller stores the tokens once it has written the connection.

On connector 5, which cannot cache a userless connect yet, login still
connects twice. The first connection omits the user and does not cache. The
second passes the session user and caches. ``caching_session`` supplies the
host and role for the second connect once the session user is known. When it
is omitted, both connects use the same host and role. ``host`` on the caching
connect is the host login will store, so a later command builds the same cache
key.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any, NamedTuple

import snowflake.connector
from packaging.version import Version
from snowflake.cli._plugins.auth.connector_adapter import (
    SessionTokens,
    connect_capturing_session,
    redact_oauth_parameters,
    session_user_cache_key,
    signs_in_once,
)
from snowflake.cli._plugins.auth.sign_in_target import SignInTarget
from snowflake.cli.api.exceptions import CliConnectionError
from snowflake.connector.errors import Error as SnowflakeError

log = logging.getLogger(__name__)

# Snowflake OAuth for local applications uses the built-in client.
AUTHENTICATOR = "OAUTH_AUTHORIZATION_CODE"
_REFRESH_TOKEN_SCOPE = "refresh_token"


def connector_reads_refresh_token_flag() -> bool:
    """Whether this connector still reads ``oauth_enable_refresh_tokens``.

    Connector 5 warns and ignores the key, so login leaves it unset. The
    choice is made when login writes the connection. A later command sends
    the stored value and does not ask again.
    """
    return Version(snowflake.connector.__version__).major < 5


def local_oauth_scope(role: str | None) -> str:
    """Scope one login connect sends for the role that connect receives.

    The role spelling is the one passed to ``connect()``. No role keeps the
    scope to ``refresh_token``, with no ``session:role``.
    """
    if role:
        return f"{_REFRESH_TOKEN_SCOPE} session:role:{role}"
    return _REFRESH_TOKEN_SCOPE


class SessionUser:
    """The user ``CURRENT_USER()`` returned, in the spelling the connector caches."""

    def __init__(self, returned: str):
        self.value = returned.strip()

    def shares_cache_key_with(self, other: SessionUser) -> bool:
        """Whether ``connect(user=other)`` hits the entry stored for this user."""
        return session_user_cache_key(self.value) == session_user_cache_key(other.value)


class SignedIn(NamedTuple):
    """A finished sign-in whose connection is still open.

    The caller closes ``connection``, or hands it to telemetry, which closes
    it after the command's events are sent. ``tokens`` is set when the session
    is not cached yet: the caller stores it after writing the connection.
    """

    user: str
    connection: Any
    parameters: dict[str, Any]
    tokens: SessionTokens | None = None


def sign_in(
    *,
    target: SignInTarget,
    application: str,
    role: str | None = None,
    warehouse: str | None = None,
    database: str | None = None,
    schema: str | None = None,
    caching_session: Callable[[str], tuple[SignInTarget, str | None]] | None = None,
) -> SignedIn:
    """Open the connector's browser or paste path and return the session user.

    ``user`` is the user a later ``connect()`` must pass. A machine with no
    browser still finishes here: the connector asks for the redirect, and this
    function does not ask for a user.

    ``role`` is the role for the connect. Each connect sends
    ``local_oauth_scope`` for the role that connect receives. A role,
    warehouse, database, or schema is checked on the login request that names
    it. Snowflake rejects one that does not exist or that this user cannot use.

    Connector 4 connects once and ignores ``caching_session``. The returned
    ``tokens`` are not cached yet. Connector 5 connects twice, and
    ``caching_session``, when given, receives the session user and returns the
    target and role for the connect that caches.

    The returned connection stays open.
    """
    if signs_in_once():
        return _sign_in_once(
            target,
            application=application,
            role=role,
            warehouse=warehouse,
            database=database,
            schema=schema,
        )
    return _sign_in_twice(
        target,
        application=application,
        role=role,
        warehouse=warehouse,
        database=database,
        schema=schema,
        caching_session=caching_session,
    )


def _sign_in_once(
    target: SignInTarget,
    *,
    application: str,
    role: str | None,
    warehouse: str | None,
    database: str | None,
    schema: str | None,
) -> SignedIn:
    """One connect with no user and no caching, then the user from its response.

    The user is the token response's ``username``, which is the login name.
    Without one, it is ``CURRENT_USER()`` on the same connection.
    """
    kwargs = _session_kwargs(
        target,
        user=None,
        application=application,
        store=False,
        role=role,
        warehouse=warehouse,
        database=database,
        schema=schema,
    )
    log.debug("Signing in to account %s (single connect)", target.account)
    try:
        connection, tokens = connect_capturing_session(kwargs)
    except CliConnectionError:
        raise
    except KeyboardInterrupt as error:
        raise _sign_in_cancelled(target) from error
    except SnowflakeError as error:
        raise _sign_in_failed(target, error) from error
    try:
        user = tokens.username or _read_session_user(target, connection)
        return SignedIn(user.strip(), connection, kwargs, tokens)
    except KeyboardInterrupt as error:
        # Ctrl+C while asking for CURRENT_USER() is still a cancelled sign-in.
        _close_quietly(connection)
        raise _sign_in_cancelled(target) from error
    except Exception:
        _close_quietly(connection)
        raise


def _sign_in_twice(
    target: SignInTarget,
    *,
    application: str,
    role: str | None,
    warehouse: str | None,
    database: str | None,
    schema: str | None,
    caching_session: Callable[[str], tuple[SignInTarget, str | None]] | None,
) -> SignedIn:
    """Connector 5: discover the user without caching, then connect and cache.

    The first attempt is not cached. The discovery connection is closed here.
    """
    discovered = SessionUser(
        _open_session(
            target,
            user=None,
            application=application,
            store=False,
            role=role,
            warehouse=warehouse,
            database=database,
            schema=schema,
        )
    )
    cache_target = target
    cache_role = role
    if caching_session is not None:
        cache_target, cache_role = caching_session(discovered.value)
    connection, parameters = _connect_for_session(
        cache_target,
        user=discovered.value,
        application=application,
        store=True,
        role=cache_role,
        warehouse=warehouse,
        database=database,
        schema=schema,
    )
    try:
        confirmed = SessionUser(_read_session_user(cache_target, connection))
        if not discovered.shares_cache_key_with(confirmed):
            raise CliConnectionError(
                f"Signed in as {confirmed.value}. "
                f"The first sign-in was {discovered.value}. "
                "Sign in as the same user and try again."
            )
        return SignedIn(discovered.value, connection, parameters)
    except Exception:
        _close_quietly(connection)
        raise


def _session_kwargs(
    target: SignInTarget,
    *,
    user: str | None,
    application: str,
    store: bool,
    role: str | None = None,
    warehouse: str | None = None,
    database: str | None = None,
    schema: str | None = None,
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "account": target.account,
        "authenticator": AUTHENTICATOR,
        "application": application,
        "client_store_temporary_credential": store,
        "oauth_scope": local_oauth_scope(role),
    }
    if connector_reads_refresh_token_flag():
        kwargs["oauth_enable_refresh_tokens"] = True
    if user is not None:
        kwargs["user"] = user
    if target.host:
        kwargs["host"] = target.host
    if role:
        kwargs["role"] = role
        kwargs["validate_default_parameters"] = True
    named_context = False
    if warehouse:
        kwargs["warehouse"] = warehouse
        named_context = True
    if database:
        kwargs["database"] = database
        named_context = True
    if schema:
        kwargs["schema"] = schema
        named_context = True
    if named_context:
        kwargs["validate_default_parameters"] = True
    return kwargs


def _connect_or_raise(target: SignInTarget, kwargs: dict[str, Any]):
    try:
        return snowflake.connector.connect(**kwargs)
    except CliConnectionError:
        raise
    except SnowflakeError as error:
        raise _sign_in_failed(target, error) from error


def _sign_in_cancelled(target: SignInTarget) -> CliConnectionError:
    log.debug("Sign-in cancelled for account %s", target.account)
    return CliConnectionError(
        "Sign-in failed: Sign-in was cancelled. Check the account and try again."
    )


def _sign_in_failed(target: SignInTarget, error: SnowflakeError) -> CliConnectionError:
    _redact_in_place(error)
    detail = str(error).strip().rstrip(".")
    # No exc_info: a traceback adds nothing the redacted detail does not say.
    log.debug("Sign-in failed for account %s: %s", target.account, detail)
    return CliConnectionError(
        f"Sign-in failed: {detail}. Check the account and try again."
    )


def _redact_in_place(error: SnowflakeError) -> None:
    """Mask OAuth query values in the connector error itself.

    Callers raise the CLI error ``from error``, so this exception stays on
    ``__cause__``. The ``--debug`` traceback, the JSON error payload and the
    log file print its message. The class, ``errno`` and ``sqlstate`` stay as
    they are, because telemetry reads them from the cause.
    """
    for name in ("msg", "raw_msg"):
        value = getattr(error, name, None)
        if isinstance(value, str):
            setattr(error, name, redact_oauth_parameters(value))
    error.args = tuple(
        redact_oauth_parameters(arg) if isinstance(arg, str) else arg
        for arg in error.args
    )


def _close_quietly(connection: Any) -> None:
    try:
        connection.close()
    except Exception:
        log.debug("Failed to close sign-in connection", exc_info=True)


def _connect_for_session(
    target: SignInTarget,
    *,
    user: str | None,
    application: str,
    store: bool,
    role: str | None = None,
    warehouse: str | None = None,
    database: str | None = None,
    schema: str | None = None,
) -> tuple[Any, dict[str, Any]]:
    kwargs = _session_kwargs(
        target,
        user=user,
        application=application,
        store=store,
        role=role,
        warehouse=warehouse,
        database=database,
        schema=schema,
    )
    log.debug(
        "Signing in to account %s as %s (store=%s)",
        target.account,
        user or "",
        store,
    )
    return _connect_or_raise(target, kwargs), kwargs


def _read_session_user(target: SignInTarget, connection: Any) -> str:
    try:
        return _session_user(connection)
    except CliConnectionError:
        raise
    except SnowflakeError as error:
        raise _sign_in_failed(target, error) from error


def _open_session(
    target: SignInTarget,
    *,
    user: str | None,
    application: str,
    store: bool,
    role: str | None = None,
    warehouse: str | None = None,
    database: str | None = None,
    schema: str | None = None,
) -> str:
    connection, _parameters = _connect_for_session(
        target,
        user=user,
        application=application,
        store=store,
        role=role,
        warehouse=warehouse,
        database=database,
        schema=schema,
    )
    try:
        return _read_session_user(target, connection)
    finally:
        _close_quietly(connection)


def _session_user(connection) -> str:
    with connection.cursor() as cursor:
        cursor.execute("SELECT CURRENT_USER()")
        row = cursor.fetchone()
    user = row[0] if row else None
    if not isinstance(user, str) or not user.strip():
        raise CliConnectionError("Sign-in did not return a user. Try again.")
    return user.strip()
