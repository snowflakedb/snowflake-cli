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

import asyncio
import logging
import re
import threading
import warnings
from contextlib import nullcontext
from dataclasses import asdict, dataclass, field, fields, replace
from hashlib import sha256
from pathlib import Path
from typing import Optional

from snowflake.cli.api.config import get_connection_dict, get_default_connection_name
from snowflake.cli.api.constants import IS_WINDOWS
from snowflake.cli.api.exceptions import InvalidSchemaError
from snowflake.connector import SnowflakeConnection

logger = logging.getLogger(__name__)

schema_pattern = re.compile(r".+\..+")

# Placeholder rendered in lieu of a credential value. Kept identical to
# ``snowflake.cli.api.config_ng.masking.MASKED_VALUE`` so all log/debug
# surfaces use one redaction style — that module isn't imported directly
# to avoid a circular import via ``config_ng/__init__.py`` →
# ``presentation`` → ``console`` → ``cli_global_context`` → this module.
# See ``test_redacted_constant_matches_masking_module`` for the regression
# guard that keeps the two in sync.
_REDACTED: str = "****"

# Length of the truncated hash fingerprint used in debug log lines. Long
# enough that collisions among live cached connections are vanishingly
# unlikely, short enough to stay readable.
_KEY_FINGERPRINT_LEN: int = 12


@dataclass
class ConnectionContext:
    # FIXME: can reduce duplication using config.ConnectionConfig
    connection_name: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = None
    protocol: Optional[str] = None
    account: Optional[str] = None
    database: Optional[str] = None
    role: Optional[str] = None
    schema: Optional[str] = None
    user: Optional[str] = None
    password: Optional[str] = field(default=None, repr=False)
    authenticator: Optional[str] = None
    workload_identity_provider: Optional[str] = None
    private_key_file: Optional[str] = None
    private_key_raw: Optional[str] = field(default=None, repr=False)
    private_key_passphrase: Optional[str] = field(default=None, repr=False)
    warehouse: Optional[str] = None
    mfa_passcode: Optional[str] = field(default=None, repr=False)
    token: Optional[str] = field(default=None, repr=False)
    enable_diag: Optional[bool] = False
    diag_log_path: Optional[Path] = None
    diag_allowlist_path: Optional[Path] = None
    temporary_connection: bool = False
    session_token: Optional[str] = field(default=None, repr=False)
    master_token: Optional[str] = field(default=None, repr=False)
    token_file_path: Optional[Path] = None
    oauth_client_id: Optional[str] = None
    oauth_client_secret: Optional[str] = field(default=None, repr=False)
    oauth_authorization_url: Optional[str] = None
    oauth_token_request_url: Optional[str] = None
    oauth_redirect_uri: Optional[str] = None
    oauth_scope: Optional[str] = None
    oauth_disable_pkce: Optional[bool] = None
    oauth_enable_refresh_tokens: Optional[bool] = None
    oauth_enable_single_use_refresh_tokens: Optional[bool] = None
    client_store_temporary_credential: Optional[bool] = None
    secondary_roles: Optional[str] = None
    server_session_keep_alive: Optional[bool] = None

    # Internal flag to track if config has been loaded
    _config_loaded: bool = field(default=False, repr=False, init=False)

    VALIDATED_FIELD_NAMES = ["schema"]

    def present_values_as_dict(self) -> dict:
        """Dictionary representation of this ConnectionContext for values that are not None.

        Values are returned verbatim, including credential fields, because callers
        use this dict to build a live Snowflake connection. Never pass the result
        to a logger or other display sink — use :meth:`safe_values_as_dict` instead.
        """
        return {
            k: v
            for (k, v) in asdict(self).items()
            if v is not None and not k.startswith("_")
        }

    @classmethod
    def _sensitive_field_names(cls) -> frozenset[str]:
        """Fields that must never appear unredacted in repr / debug logs.

        Derived from the dataclass metadata: any field declared with
        ``field(repr=False)`` is considered sensitive. Using the field
        metadata as the single source of truth means that adding a new
        credential to the dataclass with ``repr=False`` automatically
        redacts it everywhere — there is no parallel allowlist to keep
        in sync. Internal/private fields (``_config_loaded``) are
        excluded.
        """
        return frozenset(
            f.name for f in fields(cls) if not f.repr and not f.name.startswith("_")
        )

    def safe_values_as_dict(self) -> dict:
        """Like :meth:`present_values_as_dict` but with credentials redacted.

        Safe to pass to loggers or other display sinks. Sensitive fields whose
        value is not ``None`` are replaced with a placeholder so the presence of
        the field is still visible without leaking its contents.
        """
        sensitive = self._sensitive_field_names()
        return {
            k: (_REDACTED if k in sensitive else v)
            for (k, v) in self.present_values_as_dict().items()
        }

    def clone(self) -> ConnectionContext:
        return replace(self)

    def update(self, **updates):
        """
        Given a dictionary of property (key, value) mappings, update properties
        of this context object with equivalent names to the keys.

        Raises KeyError if a non-property is specified as a key.
        """
        field_map = {field.name: field for field in fields(self)}
        for key, value in updates.items():
            # ensure key represents a property
            if key not in field_map:
                raise KeyError(f"{key} is not a field of {self.__class__.__name__}")
            setattr(self, key, value)

    def merge_with_config(self, **updates) -> ConnectionContext:
        """
        Updates missing fields from the config, but does not overwrite existing.
        """
        field_map = {field.name for field in fields(self)}
        for key, value in updates.items():
            if key in field_map and getattr(self, key) is None:
                setattr(self, key, value)

        return self

    def update_from_config(self) -> ConnectionContext:
        if self.temporary_connection:
            # For temporary connections, all parameters come from CLI/env rather
            # than a named connection in config.toml, so there is no config to merge.
            self._config_loaded = True
            return self

        connection_config = get_connection_dict(connection_name=self.connection_name)
        if "private_key_path" in connection_config:
            connection_config["private_key_file"] = connection_config[
                "private_key_path"
            ]
            del connection_config["private_key_path"]

        self.merge_with_config(**connection_config)
        self._config_loaded = True
        return self

    def __repr__(self) -> str:
        """Minimal repr where None values have their keys omitted.

        Credential-bearing fields are redacted so that repr can safely appear in
        logs, telemetry, and error messages. Do NOT use ``repr(ctx)`` as a cache
        or equality key — two distinct connections that differ only in their
        credentials would produce the same repr. :class:`OpenConnectionCache`
        uses :meth:`_full_cache_key` instead.
        """
        items = [f"{k}={repr(v)}" for (k, v) in self.safe_values_as_dict().items()]
        return f"{self.__class__.__name__}({', '.join(items)})"

    def _full_cache_key(self) -> str:
        """Unique key including credential values, for internal cache use only.

        Hashing rather than concatenating means we don't retain raw passwords
        / tokens as a long-lived dict-key string in the cache (which would
        keep them pinned in memory and potentially expose them via core /
        heap dumps). The hash is stable across the lifetime of the process
        and unique enough to disambiguate two ``ConnectionContext`` objects
        that share every non-secret field but differ by credential.

        Distinct from ``repr(self)`` so that the credential-redacted repr
        cannot collapse two distinct connections into the same cache entry.
        Never log or display the raw hash; use ``key[:_KEY_FINGERPRINT_LEN]``
        for diagnostic identifiers instead.
        """
        items = sorted(self.present_values_as_dict().items())
        return sha256(repr(items).encode("utf-8")).hexdigest()

    def __setattr__(self, prop, val):
        """Runs registered validators before setting fields."""
        if prop in self.VALIDATED_FIELD_NAMES:
            validate = getattr(self, f"validate_{prop}")
            validate(val)
        super().__setattr__(prop, val)

    def validate_schema(self, value: Optional[str]):
        if (
            value
            and not (value.startswith('"') and value.endswith('"'))
            # if schema is fully qualified name (db.schema)
            and schema_pattern.match(value)
        ):
            raise InvalidSchemaError(value)

    def validate_and_complete(self):
        """
        Ensure we can create a connection from this context.
        Sets default connection name if needed, but does not load configuration.
        Configuration is loaded lazily in build_connection().
        """
        if not self.temporary_connection and not self.connection_name:
            self.connection_name = get_default_connection_name()

    def build_connection(self):
        from snowflake.cli._app.snow_connector import connect_to_snowflake

        # Ignore warnings about bad owner or permissions on Windows
        # Telemetry omit our warning filter from config.py
        if IS_WINDOWS:
            warnings.filterwarnings(
                action="ignore",
                message="Bad owner or permissions.*",
                module="snowflake.connector.config_manager",
            )

        if self.temporary_connection:
            # For temporary connections, pass all parameters
            # connect_to_snowflake will use these directly without loading config
            conn_params = self.present_values_as_dict()
        else:
            # For named connections, pass connection_name and all override parameters
            # connect_to_snowflake will load the connection config internally and apply overrides
            all_params = self.present_values_as_dict()
            control_params = {
                "connection_name",
                "enable_diag",
                "diag_log_path",
                "diag_allowlist_path",
                "temporary_connection",
                "mfa_passcode",
            }

            # Separate control parameters from connection overrides
            conn_params = {}
            overrides = {}

            for k, v in all_params.items():
                if k in control_params:
                    conn_params[k] = v
                else:
                    # These are connection parameters that should override config values
                    overrides[k] = v

            # Merge overrides into conn_params
            conn_params.update(overrides)

        return connect_to_snowflake(**conn_params)


class OpenConnectionCache:
    """
    A connection cache that transparently manages SnowflakeConnection objects
    and is keyed by ConnectionContext objects, e.g. cache[ctx].execute_string(...).
    Connections are automatically closed after CONNECTION_CLEANUP_SEC, but
    are guaranteed to be open (if config is valid) when returned by the cache.
    """

    connections: dict[str, SnowflakeConnection]
    cleanup_futures: dict[str, asyncio.TimerHandle]
    failures: dict[str, Exception]

    CONNECTION_CLEANUP_SEC: float = 10.0 * 60
    """Connections are closed this many seconds after the last time they are accessed."""

    def __init__(self):
        self.connections = {}
        self.cleanup_futures = {}
        self.failures = {}
        self._lock = threading.RLock()

    def __getitem__(self, ctx):
        if not isinstance(ctx, ConnectionContext):
            raise ValueError(
                f"Expected key to be ConnectionContext but got {repr(ctx)}"
            )
        # Use the full (credential-including) cache key so connections that
        # differ only by credentials do not collide. The key itself is never
        # logged — see _insert for the safe variant used in log messages.
        key = ctx._full_cache_key()  # noqa: SLF001
        with self._lock:
            if key in self.failures:
                # A prior attempt for this context already failed; re-raise rather
                # than dialing again. Without this, every access of the CLI's
                # global connection (pre-command telemetry, command body, error
                # handler, post-command telemetry) would trigger an independent
                # connect() call, producing duplicate LOGIN_HISTORY events on
                # auth-policy rejection and similar deterministic failures.
                raise self.failures[key]
            if not self._has_open_connection(key):
                self._insert(key, ctx)
            self._touch(key)
            return self.connections[key]

    def get_if_open(self, ctx: ConnectionContext) -> SnowflakeConnection | None:
        """
        Returns the cached connection for ctx if one is already open, else None.

        Unlike __getitem__ this never dials, so it is safe to call from code that
        must not authenticate as a side effect -- notably telemetry, which would
        otherwise launch a browser (externalbrowser/OAuth) on commands that need
        no connection at all. A previously cached failure is reported as None
        rather than re-raised: a caller that only wants to observe an existing
        connection has nothing to handle.

        Deliberately does not _touch() the entry, so merely observing a
        connection cannot extend its lifetime.
        """
        if not isinstance(ctx, ConnectionContext):
            raise ValueError(
                f"Expected key to be ConnectionContext but got {repr(ctx)}"
            )
        ctx.validate_and_complete()
        key = ctx._full_cache_key()  # noqa: SLF001
        with self._lock:
            if not self._has_open_connection(key):
                return None
            return self.connections[key]

    def clear(self):
        """Closes all connections and resets the cache to its initial state."""
        with self._lock:
            connection_keys = list(self.connections.keys())
            for key in connection_keys:
                self._cleanup(key)

            # if any orphaned futures still exist, clean them up too
            for future in self.cleanup_futures.values():
                future.cancel()
            self.cleanup_futures.clear()
            self.failures.clear()

    def clear_failures(self):
        """Forgets cached failed-connection attempts so they can be retried."""
        with self._lock:
            self.failures.clear()

    def _has_open_connection(self, key: str):
        return key in self.connections

    def _insert(self, key: str, ctx: ConnectionContext):
        from snowflake.cli.api.cli_global_context import get_cli_context

        on_main_thread = threading.current_thread() is threading.main_thread()
        try:
            # N.B. build_connection ultimately calls connect_to_snowflake, which
            # interpolates in connection dicts (from config) and environment variables.
            # This means that we could return a stale (incorrect) connection for the
            # given ConnectionContext if get_env_value or get_connection_dict would
            # have returned different values (i.e. env / config have changed).
            with (
                get_cli_context().metrics.span("core.connection.open")
                if on_main_thread
                else nullcontext()
            ):
                self.connections[key] = ctx.build_connection()
        except Exception as exc:
            # Log the credential-redacted repr (not raw credentials) plus the
            # opaque hash fingerprint, so the debug log (persisted to
            # ~/.snowflake/logs/ by default) never contains password/token
            # material but still lets operators correlate the failure with
            # the matching _cleanup breadcrumb.
            logger.debug(
                "ConnectionCache: failed to connect using %s (key=%s); caching failure.",
                repr(ctx),
                key[:_KEY_FINGERPRINT_LEN],
            )
            self.failures[key] = exc
            raise

    def _cancel_cleanup_future_if_exists(self, key: str):
        if key in self.cleanup_futures:
            self.cleanup_futures.pop(key).cancel()

    def _touch(self, key: str):
        """
        Extend the lifetime of the cached connection at the given key.
        """
        with self._lock:
            loop = None
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                # This thread has no event loop the cleanup can be scheduled on.
                pass

            if not loop:
                logger.debug(
                    "ConnectionCache: no event loop; connections will close at exit."
                )
                return

            self._cancel_cleanup_future_if_exists(key)
            self.cleanup_futures[key] = loop.call_later(
                self.CONNECTION_CLEANUP_SEC, lambda: self._cleanup(key)
            )

    def _cleanup(self, key: str):
        """Closes the cached connection at the given key."""
        with self._lock:
            # doesn't cancel in-flight async queries
            self._cancel_cleanup_future_if_exists(key)
            connection = self.connections.pop(key, None)
            if connection is None:
                # The key itself is a SHA256 hash of the context (see
                # ConnectionContext._full_cache_key) so a short prefix is safe to
                # log and useful for correlating with the _insert breadcrumb.
                logger.debug(
                    "Cleaning up connection %s, but not found in cache!",
                    key[:_KEY_FINGERPRINT_LEN],
                )
                return
            connection.close()
