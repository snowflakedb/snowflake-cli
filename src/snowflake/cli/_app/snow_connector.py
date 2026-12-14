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

import base64
import contextlib
import io
import json
import logging
import os
import re
import sys
import threading
import time
from typing import Dict, Literal, Optional, TextIO

import snowflake.connector
from click.exceptions import ClickException
from snowflake.cli import __about__
from snowflake.cli._app.auth.oidc_providers import OidcProviderTypeWithAuto
from snowflake.cli._app.constants import (
    AUTHENTICATOR_WORKLOAD_IDENTITY,
    INTERNAL_APPLICATION_NAME,
    PARAM_APPLICATION_NAME,
)
from snowflake.cli._app.telemetry import bind_connection_auth_type, command_info
from snowflake.cli._plugins.auth.oidc.manager import OidcManager
from snowflake.cli.api.cli_global_context import get_cli_context
from snowflake.cli.api.config import (
    get_connection_dict,
    get_env_value,
)
from snowflake.cli.api.constants import DEFAULT_SIZE_LIMIT_MB
from snowflake.cli.api.exceptions import (
    CliError,
    SnowflakeConnectionError,
)
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.cli.api.secret import SecretType
from snowflake.cli.api.secure_path import SecurePath
from snowflake.cli.api.utils.types import try_cast_to_bool
from snowflake.connector import SnowflakeConnection
from snowflake.connector.auth.workload_identity import ApiFederatedAuthenticationType
from snowflake.connector.errors import DatabaseError, ForbiddenError

log = logging.getLogger(__name__)


ENCRYPTED_PKCS8_PK_HEADER = b"-----BEGIN ENCRYPTED PRIVATE KEY-----"
UNENCRYPTED_PKCS8_PK_HEADER = b"-----BEGIN PRIVATE KEY-----"
AUTHENTICATOR_EXTERNAL_BROWSER: Literal["externalbrowser"] = "externalbrowser"
AUTHENTICATOR_PARAM: Literal["authenticator"] = "authenticator"

# connection keys that can be set using SNOWFLAKE_* env vars
SUPPORTED_ENV_OVERRIDES = [
    "account",
    "user",
    "password",
    "host",
    "port",
    "protocol",
    "authenticator",
    "workload_identity_provider",
    "private_key_file",
    "private_key_path",
    "private_key_raw",
    "database",
    "schema",
    "role",
    "warehouse",
    "session_token",
    "master_token",
    "token",
    "token_file_path",
    "oauth_client_id",
    "oauth_client_secret",
    "oauth_authorization_url",
    "oauth_token_request_url",
    "oauth_redirect_uri",
    "oauth_scope",
    "oauth_disable_pkce",
    "oauth_enable_refresh_tokens",
    "oauth_enable_single_use_refresh_tokens",
    "client_store_temporary_credential",
    "secondary_roles",
    "server_session_keep_alive",
]

# mapping of found key -> key to set
CONNECTION_KEY_ALIASES = {
    "private_key_path": "private_key_file",
    # `private_key_file_pwd` is the name used by the snowflake-connector-python
    # TOML config; we normalize it to the CLI-native `private_key_passphrase`.
    "private_key_file_pwd": "private_key_passphrase",
}

# Env overrides that must be coerced to bool. Env vars arrive as strings; the
# connector only warns on type mismatch and otherwise uses truthiness, so
# `SNOWFLAKE_*=false` would incorrectly behave as True without coercion.
_BOOLEAN_ENV_OVERRIDE_KEYS = frozenset(
    {
        "oauth_disable_pkce",
        "oauth_enable_refresh_tokens",
        "oauth_enable_single_use_refresh_tokens",
        "client_store_temporary_credential",
        "server_session_keep_alive",
    }
)


class _BufferedMirrorStream(io.StringIO):
    """Buffer connector chatter while optionally mirroring to another stream."""

    def __init__(self, mirror: Optional[TextIO] = None) -> None:
        super().__init__()
        self._mirror = mirror

    def write(self, text: str) -> int:
        text = text or ""
        written = super().write(text)
        if self._mirror is not None:
            self._mirror.write(text)
            self._mirror.flush()
        return written

    def flush(self) -> None:
        super().flush()
        if self._mirror is not None:
            self._mirror.flush()

    def isatty(self) -> bool:
        if self._mirror is not None and hasattr(self._mirror, "isatty"):
            return bool(self._mirror.isatty())
        return False


def _resolve_alias(key_or_alias: str):
    """
    Given the key of an override / env var, what key should it be set as in the connection parameters?
    """
    return CONNECTION_KEY_ALIASES.get(key_or_alias, key_or_alias)


def _coerce_boolean_parameter(connection_key: str, value):
    if connection_key not in _BOOLEAN_ENV_OVERRIDE_KEYS or isinstance(value, bool):
        return value
    try:
        return try_cast_to_bool(value)
    except ValueError:
        log.warning(
            "Expected boolean-compatible value for %s; "
            "using raw value without conversion.",
            connection_key,
        )
        return value


def _build_silent_streams(
    connection_parameters: Dict,
) -> tuple[_BufferedMirrorStream, _BufferedMirrorStream]:
    """
    Build stdout/stderr silent streams.

    We must provide a writable stdout for authenticators (notably externalbrowser)
    that prompt via input(); redirecting to None breaks sys.stdout.
    For externalbrowser we mirror stdout to stderr so prompts remain visible
    without polluting structured stdout (e.g., JSON output).
    """
    authenticator = str(connection_parameters.get(AUTHENTICATOR_PARAM, "")).lower()
    mirror_stdout: Optional[TextIO] = (
        sys.stderr if authenticator == AUTHENTICATOR_EXTERNAL_BROWSER else None
    )
    return _BufferedMirrorStream(mirror_stdout), _BufferedMirrorStream()


def resolve_connection_parameters(
    temporary_connection: bool = False,
    mfa_passcode: Optional[str] = None,
    enable_diag: Optional[bool] = False,
    diag_log_path: Optional[str] = None,
    diag_allowlist_path: Optional[str] = None,
    connection_name: Optional[str] = None,
    **overrides,
) -> Dict:
    if temporary_connection and connection_name:
        raise ClickException("Can't use connection name and temporary connection.")
    elif not temporary_connection and not connection_name:
        raise ClickException(
            "One of connection name or temporary connection is required."
        )

    using_session_token = (
        "session_token" in overrides and overrides["session_token"] is not None
    )
    using_master_token = (
        "master_token" in overrides and overrides["master_token"] is not None
    )
    _raise_errors_related_to_session_token(
        temporary_connection, using_session_token, using_master_token
    )

    connection_parameters = {}
    if connection_name:
        connection_parameters = {
            _resolve_alias(k): v
            for k, v in get_connection_dict(connection_name).items()
        }

    elif temporary_connection:
        connection_parameters = {}  # we will apply overrides in next step

    # Apply overrides to connection details
    # (1) Command line override case
    for key, value in overrides.items():
        if value is not None:
            connection_parameters[_resolve_alias(key)] = value

    # (2) Generic environment variable case
    # ... apply only if value not passed via flag or connection variable
    for key in SUPPORTED_ENV_OVERRIDES:
        generic_env_value = get_env_value(key=key)
        connection_key = _resolve_alias(key)
        if connection_key not in connection_parameters and generic_env_value:
            connection_parameters[connection_key] = generic_env_value

    # Coerce string booleans to real bools for parameters the connector expects
    # as bool. Connection-specific env vars and TOML strings reach this point
    # as strings, and the connector only warns on type mismatches — so
    # `SNOWFLAKE_*=false` would pass through as truthy without coercion.
    for connection_key in list(connection_parameters):
        connection_parameters[connection_key] = _coerce_boolean_parameter(
            connection_key, connection_parameters[connection_key]
        )

    # Clean up connection params
    connection_parameters = {
        k: v for k, v in connection_parameters.items() if v is not None
    }

    return connection_parameters


def connect_to_snowflake(
    temporary_connection: bool = False,
    mfa_passcode: Optional[str] = None,
    enable_diag: Optional[bool] = False,
    diag_log_path: Optional[str] = None,
    diag_allowlist_path: Optional[str] = None,
    connection_name: Optional[str] = None,
    **overrides,
) -> SnowflakeConnection:
    on_main_thread = threading.current_thread() is threading.main_thread()
    with (
        get_cli_context().metrics.span("core.connection.resolve_params")
        if on_main_thread
        else contextlib.nullcontext()
    ):
        connection_parameters = resolve_connection_parameters(
            temporary_connection=temporary_connection,
            connection_name=connection_name,
            **overrides,
        )
        update_connection_details_with_private_key(connection_parameters)

    if mfa_passcode:
        connection_parameters["passcode"] = mfa_passcode

    if (
        connection_parameters.get("authenticator", "").upper()
        == "USERNAME_PASSWORD_MFA"
    ):
        connection_parameters["client_request_mfa_token"] = True

    # Handle WORKLOAD_IDENTITY authenticator (OIDC authentication)
    if (
        connection_parameters.get("authenticator", "").upper()
        == AUTHENTICATOR_WORKLOAD_IDENTITY
        and connection_parameters.get("workload_identity_provider", "").upper()
        == ApiFederatedAuthenticationType.OIDC.value
    ):
        with (
            get_cli_context().metrics.span("core.connection.oidc_token")
            if on_main_thread
            else contextlib.nullcontext()
        ):
            _maybe_update_oidc_token(connection_parameters)

    if enable_diag:
        connection_parameters["enable_connection_diag"] = enable_diag
        if diag_log_path:
            connection_parameters["connection_diag_log_path"] = diag_log_path
        if diag_allowlist_path:
            connection_parameters[
                "connection_diag_allowlist_path"
            ] = diag_allowlist_path

    # Determine token-based auth from the final merged parameters (flags/config/env).
    # Keep the existing guard behavior above unchanged for now, but ensure keep-alive
    # protections are applied whenever session/master tokens are actually used.
    using_session_token = "session_token" in connection_parameters
    using_master_token = "master_token" in connection_parameters

    # Make sure the connection is not closed if it was shared to the SnowCLI, instead of being created in the SnowCLI
    _avoid_closing_the_connection_if_it_was_shared(
        using_session_token, using_master_token, connection_parameters
    )

    _update_connection_application_name(connection_parameters)

    _update_internal_application_info(connection_parameters)

    silent_stdout, silent_stderr = _build_silent_streams(connection_parameters)

    try:
        # The output is redirected to silent stream for reuse
        # in cases like externalbrowser auth not to pollute output
        # in formats like JSON
        with (
            contextlib.redirect_stdout(silent_stdout),
            contextlib.redirect_stderr(silent_stderr),
            get_cli_context().metrics.span("core.connection.authenticate")
            if on_main_thread
            else contextlib.nullcontext(),
        ):
            connection = snowflake.connector.connect(
                application=command_info(),
                **connection_parameters,
            )
        bind_connection_auth_type(connection, connection_parameters)
        return connection
    except (ForbiddenError, DatabaseError) as err:
        hint = _oauth_failure_hint(err, connection_parameters)
        if hint:
            raise SnowflakeConnectionError(f"{err}\n{hint}") from err
        raise SnowflakeConnectionError(err) from err


def _oauth_failure_hint(error: DatabaseError, parameters: Dict) -> Optional[str]:
    authenticator = str(parameters.get("authenticator", "")).upper()
    if authenticator not in {"OAUTH", "OAUTH_AUTHORIZATION_CODE"}:
        return None
    oauth_error = error.errno in {390303, 390318} or (
        error.errno == 250001
        and re.search(
            r"\boauth access token (?:expired|invalid)\b|\binvalid oauth access token\b",
            error.msg,
            re.IGNORECASE,
        )
    )
    if not oauth_error:
        return None
    if authenticator == "OAUTH":
        return (
            "Snowflake CLI cannot renew a raw OAuth token supplied by its caller. "
            "Refresh it in the application or credential provider that supplied it, "
            "then retry. The refresh-token flag does not apply to authenticator=oauth."
        )
    hints = []
    if parameters.get("oauth_enable_refresh_tokens") is not True:
        hints.append(
            "Silent OAuth refresh is disabled. To enable it, set "
            "oauth_enable_refresh_tokens = true in this connection, or pass "
            "--oauth-enable-refresh-tokens for this invocation."
        )
    if parameters.get("client_store_temporary_credential") is False:
        hints.append(
            "Credential caching is disabled. To reuse refresh tokens between "
            "commands, set client_store_temporary_credential = true."
        )
    hints.append(
        "Sign in again if no usable refresh token is available. "
        "Enabling refresh does not restore revoked credentials."
    )
    return " ".join(hints)


def _avoid_closing_the_connection_if_it_was_shared(
    using_session_token: bool, using_master_token: bool, connection_parameters: Dict
):
    if using_session_token and using_master_token:
        if (
            "server_session_keep_alive" in connection_parameters
            and connection_parameters["server_session_keep_alive"] is False
        ):
            log.warning(
                "Overriding server_session_keep_alive=False to True because "
                "session/master token authentication requires keep-alive to prevent "
                "the shared connection from being closed."
            )
        connection_parameters["server_session_keep_alive"] = True
        connection_parameters["client_session_keep_alive"] = True
        # Workaround: the connector crashes with TypeError when
        # client_session_keep_alive_heartbeat_frequency is None because
        # token-based auth skips the login response that normally populates it.
        connection_parameters["client_session_keep_alive_heartbeat_frequency"] = 3600


def _raise_errors_related_to_session_token(
    temporary_connection: bool, using_session_token: bool, using_master_token: bool
):
    if not temporary_connection and (using_session_token or using_master_token):
        raise ClickException(
            "When using a session or master token, you must use a temporary connection"
        )
    if using_session_token and not using_master_token:
        raise ClickException(
            "When using a session token, you must provide the corresponding master token"
        )
    if using_master_token and not using_session_token:
        raise ClickException(
            "When using a master token, you must provide the corresponding session token"
        )


def update_connection_details_with_private_key(connection_parameters: Dict):
    if "private_key_file" in connection_parameters:
        _load_private_key(connection_parameters, "private_key_file")
    elif "private_key_path" in connection_parameters:
        _load_private_key(connection_parameters, "private_key_path")
    elif "private_key_raw" in connection_parameters:
        _load_private_key_from_parameters(connection_parameters, "private_key_raw")
    return connection_parameters


def _load_private_key(connection_parameters: Dict, private_key_var_name: str) -> None:
    if connection_parameters.get("authenticator", "").upper() == "SNOWFLAKE_JWT":
        private_key_pem = _load_pem_from_file(
            connection_parameters[private_key_var_name]
        )
        private_key = _load_pem_to_der(
            private_key_pem,
            passphrase=connection_parameters.get("private_key_passphrase"),
        )
        connection_parameters["private_key"] = private_key.value
        del connection_parameters[private_key_var_name]
        connection_parameters.pop("private_key_passphrase", None)
    else:
        raise CliError(
            "Private Key authentication requires authenticator set to SNOWFLAKE_JWT"
        )


def _load_private_key_from_parameters(
    connection_parameters: Dict, private_key_var_name: str
) -> None:
    if connection_parameters.get("authenticator", "").upper() == "SNOWFLAKE_JWT":
        private_key_pem = _load_pem_from_parameters(
            connection_parameters[private_key_var_name]
        )
        private_key = _load_pem_to_der(
            private_key_pem,
            passphrase=connection_parameters.get("private_key_passphrase"),
        )
        connection_parameters["private_key"] = private_key.value
        del connection_parameters[private_key_var_name]
        connection_parameters.pop("private_key_passphrase", None)
    else:
        raise CliError(
            "Private Key authentication requires authenticator set to SNOWFLAKE_JWT"
        )


def _update_connection_application_name(connection_parameters: Dict):
    """Update version and name of app handling connection."""
    connection_application_params = {
        "application_name": PARAM_APPLICATION_NAME,
    }
    connection_parameters.update(connection_application_params)


def _update_internal_application_info(connection_parameters: Dict):
    """Update internal application data if ENABLE_SEPARATE_AUTHENTICATION_POLICY_ID is enabled."""
    if FeatureFlag.ENABLE_SEPARATE_AUTHENTICATION_POLICY_ID.is_enabled():
        connection_parameters["internal_application_name"] = INTERNAL_APPLICATION_NAME
        connection_parameters["internal_application_version"] = __about__.VERSION


def _load_pem_from_file(private_key_file: str) -> SecretType:
    with SecurePath(private_key_file).open(
        "rb", read_file_limit_mb=DEFAULT_SIZE_LIMIT_MB
    ) as f:
        private_key_pem = SecretType(f.read())
    return private_key_pem


def _load_pem_from_parameters(private_key_raw: str) -> SecretType:
    return SecretType(private_key_raw.encode("utf-8"))


def _validate_passphrase(passphrase: SecretType) -> None:
    if passphrase.value is None:
        raise CliError(
            "Encrypted private key, you must provide the passphrase via the "
            "`private_key_file_pwd` key in your connection config or the "
            "`PRIVATE_KEY_PASSPHRASE` environment variable."
        )
    if passphrase.value == "":
        raise CliError(
            "PRIVATE_KEY_PASSPHRASE environment variable is set but empty. "
            "Provide a non-empty passphrase or use an unencrypted private key."
        )


def _load_pem_to_der(
    private_key_pem: SecretType, passphrase: Optional[str] = None
) -> SecretType:
    """
    Given a private key file path (in PEM format), decode key data into DER
    format. The ``PRIVATE_KEY_PASSPHRASE`` env var takes precedence over the
    ``passphrase`` argument (sourced from ``private_key_file_pwd`` /
    ``private_key_passphrase`` in the connection config) so existing setups
    keep working.
    """
    env_passphrase = os.getenv("PRIVATE_KEY_PASSPHRASE")
    resolved_passphrase = env_passphrase if env_passphrase is not None else passphrase
    passphrase_secret = SecretType(resolved_passphrase)

    if private_key_pem.value.startswith(ENCRYPTED_PKCS8_PK_HEADER):
        _validate_passphrase(passphrase_secret)
    elif private_key_pem.value.startswith(UNENCRYPTED_PKCS8_PK_HEADER):
        passphrase_secret = SecretType(None)
    else:
        raise CliError(
            "Private key provided is not in PKCS#8 format. Please use correct format."
        )

    return prepare_private_key(private_key_pem, passphrase_secret)


def prepare_private_key(
    private_key_pem: SecretType, private_key_passphrase: SecretType = SecretType(None)
):
    from cryptography.hazmat.backends import default_backend
    from cryptography.hazmat.primitives.serialization import (
        Encoding,
        NoEncryption,
        PrivateFormat,
        load_pem_private_key,
    )

    private_key = SecretType(
        load_pem_private_key(
            private_key_pem.value,
            (
                str.encode(private_key_passphrase.value)
                if private_key_passphrase.value is not None
                else private_key_passphrase.value
            ),
            default_backend(),
        )
    )
    return SecretType(
        private_key.value.private_bytes(
            encoding=Encoding.DER,
            format=PrivateFormat.PKCS8,
            encryption_algorithm=NoEncryption(),
        )
    )


_OIDC_TOKEN_EXPIRY_MARGIN_SECONDS = 60


def _is_expired_jwt(token: str) -> bool:
    """True only when token is a JWT whose exp claim is in the past, or will be
    within _OIDC_TOKEN_EXPIRY_MARGIN_SECONDS (time to log in, plus clock skew).

    The signature is not checked; Snowflake does that. Anything that cannot be
    read as a JWT with a numeric exp counts as not expired, so it is used as given.
    """
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        exp = json.loads(base64.urlsafe_b64decode(payload))["exp"]
        return float(exp) <= time.time() + _OIDC_TOKEN_EXPIRY_MARGIN_SECONDS
    except Exception:
        return False


def _maybe_update_oidc_token(connection_parameters: dict) -> dict:
    """Obtain an OIDC token automatically when the user has not already supplied one.

    An inline token that is an expired JWT, or one that expires within
    _OIDC_TOKEN_EXPIRY_MARGIN_SECONDS, is replaced. A token left in the
    environment by an earlier CI step (for example SNOWFLAKE_TOKEN) can only
    fail login. A token that is not a JWT, or a JWT with no numeric exp, is
    used as given.

    token_file_path is not opened and is not checked for expiry. The connector
    reads that file and prefers it over token, so replacing the inline token
    would not change the login. An expired JWT stored in the file is used as
    given.
    """
    if connection_parameters.get("token_file_path"):
        return connection_parameters
    if token := connection_parameters.get("token"):
        if not _is_expired_jwt(token):
            return connection_parameters
        log.info(
            "Supplied %s token has expired or expires within %s seconds; trying to obtain a new one",
            AUTHENTICATOR_WORKLOAD_IDENTITY,
            _OIDC_TOKEN_EXPIRY_MARGIN_SECONDS,
        )
    try:
        manager = OidcManager()
        if token := manager.read_token(OidcProviderTypeWithAuto.AUTO):
            log.info("%s token acquired automatically", AUTHENTICATOR_WORKLOAD_IDENTITY)
            connection_parameters.update(
                {
                    "token": token,
                }
            )
    except Exception as e:
        log.info(
            "No token found when while %s auto auto-detection: %s",
            AUTHENTICATOR_WORKLOAD_IDENTITY,
            str(e),
        )
    return connection_parameters
