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

import logging
import secrets
from collections.abc import Callable
from dataclasses import dataclass

import typer
from snowflake.cli._plugins.auth.connector_adapter import (
    signs_in_once,
    store_session_tokens,
)
from snowflake.cli._plugins.auth.connector_oauth import (
    AUTHENTICATOR,
    SessionUser,
    SignedIn,
    connector_reads_refresh_token_flag,
    local_oauth_scope,
    sign_in,
)
from snowflake.cli._plugins.auth.sign_in_target import SignInTarget
from snowflake.cli.api.config import (
    ConnectionConfig,
    add_connection_to_proper_file,
    get_all_connections,
    get_connections_file,
    get_default_connection_name,
    remove_connection_from_proper_file,
    set_config_value,
)
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.exceptions import CliArgumentError, CliError
from snowflake.cli.api.output.types import CollectionResult, MessageResult
from snowflake.cli.api.sanitizers import sanitize_for_terminal
from snowflake.cli.api.utils.tty import is_tty_interactive

log = logging.getLogger(__name__)

_SESSION_NOT_SAVED_NOTE = (
    "Could not save the sign-in session, so the next command opens the browser again."
)


@dataclass(frozen=True)
class _ConnectionEdits:
    """Connection fields this login sets or clears.

    A passed role is sent on every connect and checked there. An omitted
    role sends none, including when this user already has a role stored on
    another connection. A named warehouse, database, or schema is checked
    with the login and then stored.
    """

    role: str | None = None
    warehouse: str | None = None
    database: str | None = None
    schema: str | None = None
    clear_warehouse: bool = False
    clear_database: bool = False
    clear_schema: bool = False

    def apply(self, config: ConnectionConfig) -> None:
        if self.role is not None:
            config.role = self.role
        if self.clear_warehouse:
            config.warehouse = None
        elif self.warehouse is not None:
            config.warehouse = self.warehouse
        if self.clear_database:
            config.database = None
        elif self.database is not None:
            config.database = self.database
        if self.clear_schema:
            config.schema = None
        elif self.schema is not None:
            config.schema = self.schema

    def context_to_check(self) -> dict[str, str]:
        """Warehouse, database, and schema this login named.

        Omitted fields are absent, so a repeat login does not recheck them.
        """
        context: dict[str, str] = {}
        if self.warehouse:
            context["warehouse"] = self.warehouse
        if self.database:
            context["database"] = self.database
        if self.schema:
            context["schema"] = self.schema
        return context


@dataclass(frozen=True)
class _NameChoice:
    """Where this login writes, and which saved connection it copies."""

    name: str
    source_name: str | None
    kept_name_note: str | None = None


@dataclass(frozen=True)
class _SessionUserAtAccount:
    """One local OAuth connection: account, session user, and connection role.

    The derived name uses the session user Snowflake returned. Connector 4
    uppercases the cache key and connector 5 lowercases it, so a name built
    from that key would differ between them. No role is its own connection.
    A different role is a different connection.

    On connector 4 (``by_host``) the host is part of the key too, and no host
    is its own value. A saved connection with another host, or with none,
    is a different connection. On connector 5 a host can change without this
    becoming a different connection.
    """

    account: str
    session_user: str
    role: str | None = None
    host: str | None = None
    by_host: bool = False

    def derived_name(self) -> str:
        """Account, session user, and the role when this login passed one."""
        base = f"{self.account}-{self.session_user}"
        if self.role is None:
            return base
        return f"{base}-{self.role}"

    def matches(self, config: ConnectionConfig) -> bool:
        """True when this saved connection is local OAuth for this key."""
        if not _is_local_oauth(config):
            return False
        if (config.account or "").casefold() != self.account.casefold():
            return False
        if not _same_session_user(config.user, self.session_user):
            return False
        if self.by_host and not _same_host(config.host, self.host):
            return False
        return _same_connection_role(config.role, self.role)


_SUFFIX_ATTEMPTS = 8


class AuthManager:
    """Saved Snowflake OAuth connections, and the login that writes one."""

    def login(
        self,
        account: str | None,
        host: str | None,
        *,
        role: str | None = None,
        warehouse: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        clear_warehouse: bool = False,
        clear_database: bool = False,
        clear_schema: bool = False,
        connection_name: str | None = None,
        set_default: bool = True,
    ) -> MessageResult:
        """Sign in and, unless ``set_default`` is False, make that connection the default.

        ``set_default=False`` leaves ``default_connection_name`` as it was,
        unless the person confirms renaming the connection that is the
        default. The prompt and the success message say the default follows.

        The account is the only prompt. Login always signs in, including when
        a session for this account is already cached, so the person can choose
        a different user. One local OAuth connection per account, session
        user, and connection role, and on connector 4 per host. A matching
        login updates that connection. A different role, or on connector 4 a
        different host, writes a new one and leaves the others alone. No role
        and no host are each their own value. A login that omits the role
        sends no role. It stores only the warehouse, database, and schema this
        login names. A new connection is named from the account, the session user, and the
        role when one is passed, or from ``connection_name`` when one is
        passed.

        On connector 4 login connects once and stores the sign-in's tokens in
        the connector's token cache after it writes the connection. Login
        never guesses the host. It signs in on the host flag or the account
        URL, or on the public account host when neither is given, and stores
        exactly that. A connection that stores another host, or none, is a
        different connection, so login never changes the host of a saved
        connection. The session user is the token response's login name.

        On connector 5 login connects twice. A matching connection keeps its
        stored host. A new connection stores a host shared by this session
        user's connections for the account, then the account-named host.
        """
        # Imported here to avoid a cycle through the CLI app while plugins load.
        from snowflake.cli._app.telemetry import command_info

        role = _explicit_role(role)
        requested_name = _explicit_connection_name(connection_name)
        _reject_name_owned_by_another_authenticator(requested_name)
        requested = SignInTarget.from_login(account, host)
        edits = _ConnectionEdits(
            role=role,
            warehouse=warehouse,
            database=database,
            schema=schema,
            clear_warehouse=clear_warehouse,
            clear_database=clear_database,
            clear_schema=clear_schema,
        )
        single_sign_in = signs_in_once()
        if single_sign_in:
            sign_in_host = requested.host
        else:
            sign_in_host = _host_for_discovery(
                requested, _local_oauth_for_account(requested.account)
            )

        def caching_session(user: str) -> tuple[SignInTarget, str | None]:
            return _caching_session(requested, edits.role, user)

        signed = sign_in(
            target=SignInTarget(requested.account, sign_in_host),
            application=command_info(),
            role=edits.role,
            caching_session=caching_session,
            **edits.context_to_check(),
        )
        # The connection stays open so the command's telemetry can leave on
        # it. Close it here when login does not finish.
        held = False
        try:
            session_user = signed.user
            signed_in = _SessionUserAtAccount(
                requested.account,
                session_user,
                role,
                host=sign_in_host if single_sign_in else None,
                by_host=single_sign_in,
            )
            # Connector 4 caches under the host it signed in on, so that is the
            # host to store. Connector 5 picks the host to store once the
            # session user is known.
            stored_host = (
                sign_in_host if single_sign_in else _host_to_store(requested, signed_in)
            )
            target = SignInTarget(requested.account, stored_host)
            choice = _choose_connection_name(
                signed_in,
                existing_name=_existing_local_oauth_name(signed_in),
                requested_name=requested_name,
                set_default=set_default,
            )
            result = _save_connection(
                choice.name,
                target,
                user=session_user,
                edits=edits,
                source_name=choice.source_name,
                kept_name_note=choice.kept_name_note,
                store_session=lambda: _store_session(signed, requested.account),
                set_default=set_default,
            )
            from snowflake.cli._app.telemetry import hold_login_connection

            hold_login_connection(signed.connection, signed.parameters)
            held = True
            return result
        finally:
            if not held:
                try:
                    signed.connection.close()
                except Exception:
                    pass

    def list_connections(self) -> CollectionResult:
        """Saved connections, including ones with no session."""
        connections_file = get_connections_file()
        if connections_file.exists():
            path = sanitize_for_terminal(str(connections_file))
            cli_console.warning(
                f"Reading connections from {path}. Entries from config.toml are ignored."
            )
        default_name = get_default_connection_name()
        rows = (
            {
                "connection_name": name,
                "account": config.account or "",
                "user": config.user or "",
                "host": config.host or "",
                "database": config.database or "",
                "schema": config.schema or "",
                "warehouse": config.warehouse or "",
                "role": config.role or "",
                "is_default": name == default_name,
            }
            for name, config in get_all_connections().items()
            if _is_local_oauth(config)
        )
        return CollectionResult(rows)


def _caching_session(
    requested: SignInTarget,
    role: str | None,
    session_user: str,
) -> tuple[SignInTarget, str | None]:
    """Host and role for the connect that caches this session user.

    The role is the one this login passed. An omitted role is not filled in
    from a saved connection.
    """
    signed_in = _SessionUserAtAccount(requested.account, session_user, role)
    return (
        SignInTarget(requested.account, _host_to_store(requested, signed_in)),
        role,
    )


def _host_for_discovery(
    requested: SignInTarget,
    saved: list[tuple[str, ConnectionConfig]],
) -> str | None:
    """Host for connector 5's first connect, before the session user is known.

    A host flag or an account URL is used. A bare account uses the host when
    every saved local OAuth connection for that account stores that same
    host. Otherwise it uses the host on the connection whose name is the
    account. With no stored host, ``connect()`` omits it and the connector
    uses the public account host.
    """
    return _shared_or_account_named_host(requested, saved)


def _host_to_store(
    requested: SignInTarget,
    signed_in: _SessionUserAtAccount,
) -> str | None:
    """Host this login writes, which the caching ``connect()`` must use.

    A host flag or an account URL replaces a stored host. A matching
    connection keeps the host it already stores. A new connection takes a
    host every local OAuth connection this session user has for the account
    shares, then the host on the connection whose name is the account.
    Another person's local OAuth host is not copied. With no stored host,
    ``connect()`` omits it and the connector uses the public account host.
    """
    if requested.host:
        return requested.host
    saved = _saved_local_oauth(signed_in)
    if saved is not None:
        return saved[1].host or None
    return _shared_or_account_named_host(
        requested,
        _local_oauth_for_session_user(signed_in),
    )


def _shared_or_account_named_host(
    requested: SignInTarget,
    saved: list[tuple[str, ConnectionConfig]],
) -> str | None:
    """Explicit host, a host every connection stores, or the account-named host."""
    if requested.host:
        return requested.host
    shared = _shared_host(saved)
    if shared is not None:
        return shared
    return _host_on_account_named_connection(requested.account)


def _shared_host(saved: list[tuple[str, ConnectionConfig]]) -> str | None:
    """The host when every connection stores that same host."""
    if not saved:
        return None
    hosts = [config.host or None for _, config in saved]
    first = hosts[0]
    if first and all(host == first for host in hosts):
        return first
    return None


def _host_on_account_named_connection(account: str) -> str | None:
    existing = get_all_connections().get(account)
    if existing is None or not existing.host:
        return None
    return existing.host


def _save_connection(
    name: str,
    target: SignInTarget,
    *,
    user: str,
    edits: _ConnectionEdits,
    source_name: str | None,
    store_session: Callable[[], str | None],
    kept_name_note: str | None = None,
    set_default: bool = True,
) -> MessageResult:
    """Write the connection, then ``store_session``, and describe both.

    ``store_session`` runs only after the config file is written, so a login
    that fails earlier caches nothing. It returns a note when the session
    could not be saved, and that note follows the success sentence.
    """
    written = add_connection_to_proper_file(
        name,
        _connection_to_write(
            source_name,
            target,
            user=user,
            edits=edits,
        ),
    )
    renamed = source_name is not None and source_name != name
    default_follows_rename = (
        not set_default and renamed and get_default_connection_name() == source_name
    )
    if default_follows_rename:
        log.info(
            "--no-default was passed, but connection %s was renamed to %s "
            "and it was the default connection, so the default is now %s.",
            source_name,
            name,
            name,
        )
        set_default = True
    if set_default:
        set_config_value(path=["default_connection_name"], value=name)
    if renamed:
        remove_connection_from_proper_file(source_name)
    if default_follows_rename:
        message = (
            f"Wrote connection {name} to {written} "
            "and updated the default connection accordingly."
        )
    elif set_default:
        message = (
            f"Wrote connection {name} to {written} "
            f"and changed the default connection to {name}."
        )
    else:
        message = (
            f"Wrote connection {name} to {written}. "
            "The default connection was not changed."
        )
    if kept_name_note:
        message = f"{kept_name_note} {message}"
    session_note = store_session()
    if session_note:
        message = f"{message} {session_note}"
    return MessageResult(message)


def _store_session(signed: SignedIn, account: str) -> str | None:
    """Cache the sign-in's tokens. Returns a note when that did not work.

    A failure here never fails login: the connection is already written, and
    the next command signs in again. Tokens are not logged.
    """
    tokens = signed.tokens
    if tokens is None:
        return None
    try:
        store_session_tokens(signed.user, tokens)
    except Exception as error:
        log.debug(
            "Could not store the sign-in session for account %s: %s: %s",
            account,
            type(error).__name__,
            tokens.redact(str(error)),
        )
        return _SESSION_NOT_SAVED_NOTE
    return None


def _explicit_role(role: str | None) -> str | None:
    if role is None:
        return None
    if not role.strip():
        raise CliArgumentError("Role is blank. Enter a role, or omit --role.")
    return role


def _explicit_connection_name(connection_name: str | None) -> str | None:
    if connection_name is None:
        return None
    name = connection_name.strip()
    if not name:
        raise CliArgumentError("Enter a connection name, or omit --connection-name.")
    return name


def _reject_name_owned_by_another_authenticator(name: str | None) -> None:
    """Stop before the browser when the explicit name is not local OAuth."""
    if name is None:
        return
    owner = get_all_connections().get(name)
    if owner is None or _is_local_oauth(owner):
        return
    raise CliError(
        f"Connection {name} already exists and does not use Snowflake OAuth "
        "for local applications. Choose a different connection name."
    )


def _choose_connection_name(
    signed_in: _SessionUserAtAccount,
    *,
    existing_name: str | None,
    requested_name: str | None,
    set_default: bool,
) -> _NameChoice:
    """The connection name this login writes.

    An explicit name that belongs to another connection raises and writes
    nothing. A derived name that is already taken gets a short suffix.
    """
    if requested_name is not None:
        return _choose_explicit_name(
            signed_in,
            existing_name=existing_name,
            requested_name=requested_name,
            set_default=set_default,
        )
    if existing_name is not None:
        return _NameChoice(name=existing_name, source_name=existing_name)
    derived = signed_in.derived_name()
    taken = set(get_all_connections())
    if derived not in taken:
        return _NameChoice(name=derived, source_name=None)
    return _NameChoice(
        name=_suffixed_connection_name(derived, taken),
        source_name=None,
    )


def _choose_explicit_name(
    signed_in: _SessionUserAtAccount,
    *,
    existing_name: str | None,
    requested_name: str,
    set_default: bool,
) -> _NameChoice:
    owner = get_all_connections().get(requested_name)
    if owner is not None and requested_name != existing_name:
        if signed_in.matches(owner):
            return _NameChoice(name=requested_name, source_name=requested_name)
        differs = "user, account, or role"
        if signed_in.by_host:
            differs = "user, account, role, or host"
        raise CliError(
            f"Connection {requested_name} belongs to a different {differs}. "
            "Choose a different connection name."
        )
    if existing_name is None or requested_name == existing_name:
        source = existing_name if requested_name == existing_name else None
        return _NameChoice(name=requested_name, source_name=source)
    return _rename_or_keep(existing_name, requested_name, set_default=set_default)


def _rename_or_keep(
    existing_name: str, requested_name: str, *, set_default: bool
) -> _NameChoice:
    """Ask before a rename. With no terminal, keep the original name."""
    if not is_tty_interactive():
        return _NameChoice(
            name=existing_name,
            source_name=existing_name,
            kept_name_note=(
                f"Kept connection name {existing_name}. "
                f"A terminal is required to rename it to {requested_name}."
            ),
        )
    prompt = f"Rename connection {existing_name} to {requested_name}?"
    if not set_default and get_default_connection_name() == existing_name:
        prompt += (
            f" You passed --no-default, but {existing_name} is the default "
            f"connection. If you rename it, the default becomes {requested_name}."
        )
    if typer.confirm(prompt, default=False):
        return _NameChoice(name=requested_name, source_name=existing_name)
    return _NameChoice(name=existing_name, source_name=existing_name)


def _suffixed_connection_name(base: str, taken: set[str]) -> str:
    for _ in range(_SUFFIX_ATTEMPTS):
        candidate = f"{base}-{secrets.token_hex(2)}"
        if candidate not in taken:
            return candidate
    raise CliError(
        f"Connection name {base} is already taken. "
        "Pass --connection-name to choose another."
    )


def _existing_local_oauth_name(signed_in: _SessionUserAtAccount) -> str | None:
    """The saved local OAuth connection for this account, user, and role."""
    saved = _saved_local_oauth(signed_in)
    if saved is None:
        return None
    return saved[0]


def _saved_local_oauth(
    signed_in: _SessionUserAtAccount,
) -> tuple[str, ConnectionConfig] | None:
    """The saved local OAuth connection for this account, user, and role."""
    matched = [
        (name, config)
        for name, config in _local_oauth_for_account(signed_in.account)
        if signed_in.matches(config)
    ]
    if len(matched) == 1:
        return matched[0]
    return None


def _local_oauth_for_account(account: str) -> list[tuple[str, ConnectionConfig]]:
    wanted = account.casefold()
    return [
        (name, config)
        for name, config in get_all_connections().items()
        if _is_local_oauth(config) and (config.account or "").casefold() == wanted
    ]


def _local_oauth_for_session_user(
    signed_in: _SessionUserAtAccount,
) -> list[tuple[str, ConnectionConfig]]:
    """Local OAuth connections this session user has for the account, any role."""
    return [
        (name, config)
        for name, config in _local_oauth_for_account(signed_in.account)
        if _same_session_user(config.user, signed_in.session_user)
    ]


def _same_session_user(stored: str | None, session_user: str) -> bool:
    if stored is None or not stored.strip():
        return False
    return SessionUser(stored).shares_cache_key_with(SessionUser(session_user))


def _same_host(stored: str | None, given: str | None) -> bool:
    """Hosts compare case-insensitively. No host is its own value."""
    stored_host = (stored or "").strip().casefold()
    given_host = (given or "").strip().casefold()
    return stored_host == given_host


def _same_connection_role(stored: str | None, given: str | None) -> bool:
    """Unquoted roles compare case-insensitively. A quoted role matches only itself.

    No role is its own key. A quoted spelling and an unquoted spelling stay
    different connections, even when Snowflake would treat them as one role.
    """
    stored_blank = stored is None or not stored.strip()
    given_blank = given is None or not given.strip()
    if stored_blank or given_blank:
        return stored_blank and given_blank
    if stored is None or given is None:
        return False
    if _quoted_role(stored) or _quoted_role(given):
        return stored == given
    return stored.casefold() == given.casefold()


def _quoted_role(role: str) -> bool:
    return len(role) >= 2 and role.startswith('"') and role.endswith('"')


def _connection_to_write(
    source_name: str | None,
    target: SignInTarget,
    *,
    user: str,
    edits: _ConnectionEdits,
) -> ConnectionConfig:
    """OAuth fields for this sign-in.

    A new connection omits every connection field this sign-in did not name.
    An existing connection keeps every field this sign-in does not name.
    ``source_name`` is that existing connection, including when the login
    renames it. Login always rewrites the local OAuth scope, the refresh-token
    flag, and credential caching. It does not keep a previous value.
    """
    existing = None if source_name is None else get_all_connections().get(source_name)
    if existing is None:
        config = ConnectionConfig(
            account=target.account,
            user=user,
            host=target.host,
            authenticator=AUTHENTICATOR,
        )
    else:
        config = ConnectionConfig.from_dict(existing.to_dict_of_all_non_empty_values())
        config.account = target.account
        config.user = user
        config.authenticator = AUTHENTICATOR
        if target.host:
            config.host = target.host
    edits.apply(config)
    config.oauth_scope = local_oauth_scope(edits.role)
    config.client_store_temporary_credential = True
    if connector_reads_refresh_token_flag():
        config.oauth_enable_refresh_tokens = True
    else:
        config.oauth_enable_refresh_tokens = None
    return config


def _is_local_oauth(config: ConnectionConfig) -> bool:
    """Snowflake OAuth for local applications, which uses the built-in client.

    A client id or secret of ``LOCAL_APPLICATION`` still counts as a custom
    client here. Command telemetry classifies that literal as the built-in
    client, ``oauth_local_application``. The two checks are intentionally
    different.
    """
    if (config.authenticator or "").upper() != AUTHENTICATOR:
        return False
    return not config.oauth_client_id and not config.oauth_client_secret
