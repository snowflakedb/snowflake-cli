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

from decimal import getcontext
from pathlib import Path
from typing import Any, Callable, Optional

import click
import typer
from click import ClickException
from snowflake.cli.api.cli_global_context import (
    _CliGlobalContextManager,
    get_cli_context_manager,
)
from snowflake.cli.api.commands.common import OnErrorType
from snowflake.cli.api.commands.overrideable_parameter import OverrideableOption
from snowflake.cli.api.commands.utils import parse_key_value_variables
from snowflake.cli.api.config import (
    get_all_connections,
    get_config_value,
    get_env_value,
)
from snowflake.cli.api.connections import ConnectionContext
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.exceptions import (
    CliArgumentError,
    FQNNameError,
    UserStageNotSupportedError,
)
from snowflake.cli.api.identifiers import FQN
from snowflake.cli.api.output.formats import OutputFormat
from snowflake.cli.api.secret import SecretType
from snowflake.cli.api.secure_path import SecurePath
from snowflake.cli.api.stage_path import USER_STAGE_PREFIX, StagePath
from snowflake.cli.api.utils.path_utils import is_stage_path
from snowflake.cli.api.utils.tty import is_tty_interactive
from snowflake.cli.api.utils.types import try_cast_to_int
from snowflake.connector.auth.workload_identity import ApiFederatedAuthenticationType

DEFAULT_CONTEXT_SETTINGS = {"help_option_names": ["--help", "-h"]}

CONNECTION_CONFIGURATION_PANEL = "Connection configuration"
GLOBAL_CONFIGURATION_PANEL = "Global configuration"


def _connection_callback(prop: str):
    """Generates a setter for a field on the current context manager's connection context."""
    if prop not in ConnectionContext.__dataclass_fields__:
        raise KeyError(
            f"Cannot generate setter for non-existent connection attr {prop}"
        )

    def callback(value):
        try:
            if click.get_current_context().resilient_parsing:
                return
        except RuntimeError:
            pass

        setattr(get_cli_context_manager().connection_context, prop, value)
        return value

    return callback


def _context_callback(prop: str):
    """Generates a setter for a field on the current context manager."""
    if prop not in _CliGlobalContextManager.__dataclass_fields__:
        raise KeyError(f"Cannot generate setter for non-existent context attr {prop}")

    def callback(value):
        try:
            if click.get_current_context().resilient_parsing:
                return
        except RuntimeError:
            pass

        setattr(get_cli_context_manager(), prop, value)
        return value

    return callback


def _coerce_output_format(value: object) -> OutputFormat:
    if isinstance(value, OutputFormat):
        return value
    if hasattr(value, "unwrap"):
        value = value.unwrap()
    if isinstance(value, str):
        try:
            return OutputFormat.from_string(value)
        except ValueError as exc:
            raise CliArgumentError(str(exc)) from exc
    raise CliArgumentError(
        f"Invalid value for cli.output_format: {value!r}. "
        f"Must be one of: {OutputFormat.allowed_values()}."
    )


def _output_format_callback(ctx: click.Context, param: click.Parameter, value):
    """Honour --format; else cli.output_format / SNOWFLAKE_CLI_OUTPUT_FORMAT."""
    try:
        if ctx.resilient_parsing:
            return
    except RuntimeError:
        pass

    if ctx.get_parameter_source(param.name) != click.core.ParameterSource.COMMANDLINE:  # type: ignore[attr-defined]
        configured = get_config_value("cli", key="output_format", default=None)
        if configured is not None:
            value = configured

    value = _coerce_output_format(value)
    get_cli_context_manager().output_format = value
    return value


ConnectionOption = typer.Option(
    None,
    "--connection",
    "-c",
    "--environment",
    help=f"Name of the connection, as defined in your `config.toml` file. Default: `default`.",
    callback=_connection_callback("connection_name"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
    shell_complete=lambda _, __, ___: list(get_all_connections()),
)

TemporaryConnectionOption = typer.Option(
    False,
    "--temporary-connection",
    "-x",
    help="Uses a connection defined with command-line parameters, instead of one defined in config",
    callback=_connection_callback("temporary_connection"),
    is_flag=True,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

HostOption = typer.Option(
    None,
    "--host",
    help="Host address for the connection. Overrides the value specified for the connection.",
    callback=_connection_callback("host"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

PortOption = typer.Option(
    None,
    "--port",
    help="Port for the connection. Overrides the value specified for the connection.",
    callback=_connection_callback("port"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

ProtocolOption = typer.Option(
    None,
    "--protocol",
    help="Protocol to use for the connection, for example `https`. Overrides the value specified for the connection.",
    callback=_connection_callback("protocol"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

AccountOption = typer.Option(
    None,
    "--account",
    "--accountname",
    help="Name assigned to your Snowflake account. Overrides the value specified for the connection.",
    callback=_connection_callback("account"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

UserOption = typer.Option(
    None,
    "--user",
    "--username",
    help="Username to connect to Snowflake. Overrides the value specified for the connection.",
    callback=_connection_callback("user"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)


PLAIN_PASSWORD_MSG = "WARNING! Using --password via the CLI is insecure. Use environment variables instead."


def _password_callback(value: str):
    if value:
        cli_console.message(PLAIN_PASSWORD_MSG)

    return _connection_callback("password")(value)


def _workload_identity_provider_callback(value: str):
    if value is not None:
        try:
            # Validate that the value is one of the enum values
            ApiFederatedAuthenticationType(value)
        except ValueError:
            valid_values = [e.value for e in ApiFederatedAuthenticationType]
            raise ClickException(
                f"Invalid workload identity provider '{value}'. "
                f"Valid values are: {', '.join(valid_values)}"
            )

    return _connection_callback("workload_identity_provider")(value)


PasswordOption = typer.Option(
    None,
    "--password",
    help="Snowflake password. Overrides the value specified for the connection.",
    hide_input=True,
    callback=_password_callback,
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

AuthenticatorOption = typer.Option(
    None,
    "--authenticator",
    help="Snowflake authenticator. Overrides the value specified for the connection.",
    hide_input=True,
    callback=_connection_callback("authenticator"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

WorkloadIdentityProviderOption = typer.Option(
    None,
    "--workload-identity-provider",
    help="Workload identity provider (AWS, AZURE, GCP, OIDC). Overrides the value specified for the connection",
    hide_input=True,
    callback=_workload_identity_provider_callback,
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

PrivateKeyPathOption = typer.Option(
    None,
    "--private-key-file",
    "--private-key-path",
    help="Snowflake private key file path. Overrides the value specified for the connection.",
    hide_input=True,
    callback=_connection_callback("private_key_file"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
    exists=True,
    file_okay=True,
    dir_okay=False,
)

SessionTokenOption = typer.Option(
    None,
    "--session-token",
    help="Snowflake session token. Can be used only in conjunction with --master-token. Overrides the value specified for the connection.",
    hide_input=True,
    callback=_connection_callback("session_token"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
    exists=True,
    file_okay=True,
    dir_okay=False,
    hidden=True,
)

MasterTokenOption = typer.Option(
    None,
    "--master-token",
    help="Snowflake master token. Can be used only in conjunction with --session-token. Overrides the value specified for the connection.",
    hide_input=True,
    callback=_connection_callback("master_token"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
    exists=True,
    file_okay=True,
    dir_okay=False,
    hidden=True,
)


TokenOption = typer.Option(
    None,
    "--token",
    help="OAuth token to use when connecting to Snowflake.",
    callback=_connection_callback("token"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

TokenFilePathOption = typer.Option(
    None,
    "--token-file-path",
    help="Path to file with an OAuth token to use when connecting to Snowflake.",
    callback=_connection_callback("token_file_path"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
    exists=True,
    file_okay=True,
    dir_okay=False,
)

DatabaseOption = typer.Option(
    None,
    "--database",
    "--dbname",
    help="Database to use. Overrides the value specified for the connection.",
    callback=_connection_callback("database"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

SchemaOption = typer.Option(
    None,
    "--schema",
    "--schemaname",
    help="Database schema to use. Overrides the value specified for the connection.",
    callback=_connection_callback("schema"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

RoleOption = typer.Option(
    None,
    "--role",
    "--rolename",
    help="Role to use. Overrides the value specified for the connection.",
    callback=_connection_callback("role"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

WarehouseOption = typer.Option(
    None,
    "--warehouse",
    help="Warehouse to use. Overrides the value specified for the connection.",
    callback=_connection_callback("warehouse"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

MfaPasscodeOption = typer.Option(
    None,
    "--mfa-passcode",
    help="Token to use for multi-factor authentication (MFA)",
    callback=_connection_callback("mfa_passcode"),
    prompt="MFA passcode",
    prompt_required=False,
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)


EnableDiagOption = typer.Option(
    False,
    "--enable-diag",
    help="Whether to generate a connection diagnostic report.",
    callback=_connection_callback("enable_diag"),
    show_default=False,
    is_flag=True,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

OauthClientIdOption = typer.Option(
    None,
    "--oauth-client-id",
    help="Value of client id provided by the Identity Provider for Snowflake integration.",
    callback=_connection_callback("oauth_client_id"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

OauthClientSecretOption = typer.Option(
    None,
    help="Value of the client secret provided by the Identity Provider for Snowflake integration.",
    callback=_connection_callback("oauth_client_secret"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

OauthAuthorizationUrlOption = typer.Option(
    None,
    "--oauth-authorization-url",
    help="Identity Provider endpoint supplying the authorization code to the driver.",
    callback=_connection_callback("oauth_authorization_url"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

OauthTokenRequestUrlOption = typer.Option(
    None,
    "--oauth-token-request-url",
    help="Identity Provider endpoint supplying the access tokens to the driver.",
    callback=_connection_callback("oauth_token_request_url"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

OauthRedirectUriOption = typer.Option(
    None,
    "--oauth-redirect-uri",
    help="URI to use for authorization code redirection.",
    callback=_connection_callback("oauth_redirect_uri"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

OauthScopeOption = typer.Option(
    None,
    "--oauth-scope",
    help="Scope requested in the Identity Provider authorization request.",
    callback=_connection_callback("oauth_scope"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

OauthDisablePkceOption = typer.Option(
    None,
    "--oauth-disable-pkce",
    help="Disables Proof Key for Code Exchange (PKCE). Default: `False`.",
    callback=_connection_callback("oauth_disable_pkce"),
    show_default=False,
    is_flag=True,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

OauthEnableRefreshTokensOption = typer.Option(
    None,
    "--oauth-enable-refresh-tokens",
    help="Enables a silent re-authentication when the actual access token becomes outdated. Default: `False`.",
    callback=_connection_callback("oauth_enable_refresh_tokens"),
    show_default=False,
    is_flag=True,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

OauthEnableSingleUseRefreshTokensOption = typer.Option(
    None,
    "--oauth-enable-single-use-refresh-tokens",
    help="Whether to opt-in to single-use refresh token semantics. Default: `False`.",
    callback=_connection_callback("oauth_enable_single_use_refresh_tokens"),
    show_default=False,
    is_flag=True,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

ClientStoreTemporaryCredentialOption = typer.Option(
    None,
    "--client-store-temporary-credential",
    help="Store the temporary credential.",
    callback=_connection_callback("client_store_temporary_credential"),
    is_flag=True,
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

ServerSessionKeepAliveOption = typer.Option(
    None,
    "--server-session-keep-alive",
    help="Keep the session active indefinitely, even if there is no activity from the user.",
    callback=_connection_callback("server_session_keep_alive"),
    is_flag=True,
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

SecondaryRolesOption = typer.Option(
    None,
    "--secondary-roles",
    help=(
        "Secondary roles mode applied when the session starts. "
        "Supported values are `ALL` and `NONE`; pass `NONE` to run the "
        "session only with the primary role."
    ),
    callback=_connection_callback("secondary_roles"),
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
)

# Set default via callback to avoid including tempdir path in generated docs (snow --docs).
# Use constant instead of None, as None is removed from telemetry data.
_DIAG_LOG_DEFAULT_VALUE = "<system_temporary_directory>"


def _diag_log_path_callback(path: str):
    if path == _DIAG_LOG_DEFAULT_VALUE:
        import tempfile

        path = tempfile.gettempdir()

    absolute_path = Path(path).absolute()
    if not absolute_path.exists():
        # if the path does not exist the report is not generated
        from snowflake.cli.api.secure_path import SecurePath

        SecurePath(absolute_path).mkdir(parents=True)

    return _connection_callback("diag_log_path")(absolute_path)


DiagLogPathOption: Path = typer.Option(
    _DIAG_LOG_DEFAULT_VALUE,
    "--diag-log-path",
    help="Path for the generated report. Defaults to system temporary directory.",
    callback=_diag_log_path_callback,
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
    exists=True,
    writable=True,
)


def _diag_log_allowlist_path_callback(path: str):
    absolute_path = Path(path).absolute() if path else None
    return _connection_callback("diag_allowlist_path")(absolute_path)


DiagAllowlistPathOption: Path = typer.Option(
    None,
    "--diag-allowlist-path",
    help="Path to a JSON file that contains allowlist parameters.",
    callback=_diag_log_allowlist_path_callback,
    show_default=False,
    rich_help_panel=CONNECTION_CONFIGURATION_PANEL,
    exists=True,
    file_okay=True,
)

OutputFormatOption = typer.Option(
    OutputFormat.TABLE.value,
    "--format",
    help=(
        "Specifies the output format. "
        "[env var: SNOWFLAKE_CLI_OUTPUT_FORMAT | config: cli.output_format]"
    ),
    case_sensitive=False,
    callback=_output_format_callback,
    rich_help_panel=GLOBAL_CONFIGURATION_PANEL,
    # Eager so a later option's type error still sees --format. Click raises
    # NoSuchOption and BadOptionUsage before any callback, and a plain
    # UsageError for an unknown command before the subcommand is parsed.
    # print_structured_error peeks argv then env/config only for those,
    # not for every exception.
    is_eager=True,
)


SilentOption = typer.Option(
    False,
    "--silent",
    help="Turns off intermediate output to console.",
    callback=_context_callback("silent"),
    is_flag=True,
    rich_help_panel=GLOBAL_CONFIGURATION_PANEL,
    is_eager=True,
)

VerboseOption = typer.Option(
    False,
    "--verbose",
    "-v",
    help="Displays log entries for log levels `info` and higher.",
    callback=_context_callback("verbose"),
    is_flag=True,
    rich_help_panel=GLOBAL_CONFIGURATION_PANEL,
)

DebugOption = typer.Option(
    False,
    "--debug",
    help="Displays log entries for log levels `debug` and higher; debug logs contain additional information.",
    callback=_context_callback("enable_tracebacks"),
    is_flag=True,
    rich_help_panel=GLOBAL_CONFIGURATION_PANEL,
)

EnhancedExitCodesOption = typer.Option(
    False,
    "--enhanced-exit-codes",
    help="Differentiate exit error codes based on failure type.",
    callback=_context_callback("enhanced_exit_codes"),
    is_flag=True,
    rich_help_panel=GLOBAL_CONFIGURATION_PANEL,
    is_eager=True,
    envvar="SNOWFLAKE_ENHANCED_EXIT_CODES",
)


def _decimal_precision_callback(value: int | str | None):
    """Callback to set decimal precision globally when provided."""
    if value is None:
        try:
            value = get_config_value("cli", key="decimal_precision", default=None)
        except Exception:
            pass

        # env variable name and it's expected location within config file got inconsistent, so we
        # need to handle this extra pattern
        env_variable = get_env_value(key="decimal_precision")
        if env_variable:
            value = env_variable

    if value is not None:
        try:
            int_value = try_cast_to_int(value)
        except ValueError:
            raise ClickException(
                f"Invalid value for decimal_precision: '{value}'. Must be a positive integer."
            )

        if int_value <= 0:
            raise ClickException(
                f"Invalid value for decimal_precision: '{value}'. Must be a positive integer."
            )

        getcontext().prec = int_value
        return int_value

    return value


DecimalPrecisionOption = typer.Option(
    None,
    "--decimal-precision",
    help="Number of decimal places to display for decimal values. Uses Python's default precision if not specified. [env var: SNOWFLAKE_DECIMAL_PRECISION]",
    callback=_decimal_precision_callback,
    rich_help_panel=GLOBAL_CONFIGURATION_PANEL,
)


def _show_all_help_callback(
    ctx: click.Context,
    param: click.Parameter,
    value: bool,
) -> None:
    from snowflake.cli.api.commands.docs_help import handle_help_all_option

    handle_help_all_option(ctx, param, value)


ShowAllHelpOption = typer.Option(
    False,
    "--help-all",
    hidden=True,
    is_eager=True,
    expose_value=False,
    callback=_show_all_help_callback,
    help="Show global and connection options in command help output.",
)

# If IfExistsOption, IfNotExistsOption, or ReplaceOption are used with names other than those in CREATE_MODE_OPTION_NAMES,
# you must also override mutually_exclusive if you want to retain the validation that at most one of these flags is
# passed.
CREATE_MODE_OPTION_NAMES = ["if_exists", "if_not_exists", "replace"]

IfExistsOption = OverrideableOption(
    False,
    "--if-exists",
    help="Only apply this operation if the specified object exists.",
    mutually_exclusive=CREATE_MODE_OPTION_NAMES,
)

IfNotExistsOption = OverrideableOption(
    False,
    "--if-not-exists",
    help="Only apply this operation if the specified object does not already exist.",
    mutually_exclusive=CREATE_MODE_OPTION_NAMES,
)

ReplaceOption = OverrideableOption(
    False,
    "--replace",
    help="Replace this object if it already exists.",
    mutually_exclusive=CREATE_MODE_OPTION_NAMES,
)

ForceReplaceOption = OverrideableOption(
    False,
    "--force-replace",
    help="Replace this object, even if the state didn't change",
)

OnErrorOption = typer.Option(
    OnErrorType.BREAK.value,
    "--on-error",
    help="What to do when an error occurs. Defaults to break.",
)

NoInteractiveOption = typer.Option(False, "--no-interactive", help="Disable prompting.")

PruneOption = OverrideableOption(
    False,
    "--prune/--no-prune",
    help="Delete files that exist in the app's stage directory but not in the local filesystem. When multiple apps share the same stage, only the deployed app's files are affected.",
    show_default=True,
)


def entity_argument(entity_type: str, required=False) -> typer.Argument:
    _help = f"ID of {entity_type} entity."
    if not required:
        return typer.Argument(None, help=_help)
    return typer.Argument(..., help=_help, show_default=False)


def variables_option(description: str):
    return typer.Option(
        None,
        "--variable",
        "-D",
        help=description,
        show_default=False,
    )


ExecuteVariablesOption = variables_option(
    'Variables for the execution context; for example: `-D "<key>=<value>"`. '
    "For SQL files, variables are used to expand the template, and any unknown variable will cause an error (consider embedding quoting in the file)."
    "For Python files, variables are used to update the os.environ dictionary. Provided keys are capitalized to adhere to best practices. "
    "In case of SQL files string values must be quoted in `''` (consider embedding quoting in the file).",
)


def like_option(help_example: str):
    return typer.Option(
        "%%",
        "--like",
        "-l",
        help=f"SQL LIKE pattern for filtering objects by name. For example, {help_example}.",
    )


def _pattern_option_callback(value):
    # Input guard only; the value is escaped at the SQL sink regardless.
    if value and value.count("'") != value.count("\\'"):
        raise ClickException('All "\'" characters in PATTERN must be escaped: "\\\'"')
    return value


PatternOption = typer.Option(
    None,
    "--pattern",
    help=(
        "Regex pattern for filtering files by name."
        r' For example --pattern ".*\.txt" will filter only files with .txt extension.'
    ),
    show_default=False,
    callback=_pattern_option_callback,
)


def experimental_option(
    experimental_behaviour_description: Optional[str] = None,
) -> typer.Option:
    help_text = (
        f"Turns on experimental behaviour of the command: {experimental_behaviour_description}"
        if experimental_behaviour_description
        else "Turns on experimental behaviour of the command."
    )
    return typer.Option(
        False,
        "--experimental",
        help=help_text,
        hidden=True,
        callback=_context_callback("experimental"),
        is_flag=True,
        rich_help_panel=GLOBAL_CONFIGURATION_PANEL,
    )


class IdentifierType(click.ParamType):
    name = "TEXT"

    def convert(self, value, param, ctx):
        return FQN.from_string(value)


class IdentifierStageType(click.ParamType):
    """Named stage argument.

    The user stage (`@~` or `~`) is rejected unless `allow_user_stage` is set.
    Anything else starting with `~` (for example `@~/dir`) is an invalid name.
    """

    name = "TEXT"

    def __init__(self, allow_user_stage: bool = False):
        self.allow_user_stage = allow_user_stage

    def convert(self, value, param, ctx):
        stage = StagePath.strip_at_prefix(value)
        if not stage.startswith(USER_STAGE_PREFIX):
            return FQN.from_stage(value)
        if stage != USER_STAGE_PREFIX:
            raise FQNNameError(stage)
        if not self.allow_user_stage:
            raise UserStageNotSupportedError()
        return FQN.from_stage(USER_STAGE_PREFIX)


class IdentifierStagePathType(click.ParamType):
    name = "TEXT"

    def convert(self, value, param, ctx):
        return StagePath.from_stage_str(value)


class SecretTypeParser(click.ParamType):
    name = "TEXT"

    def convert(self, value, param, ctx):
        if not isinstance(value, SecretType):
            return SecretType(value)
        return value


class _LocalPathType(click.ParamType):
    """Click parameter type that converts a path string to SecurePath."""

    name = "PATH"
    _noun = "path"

    def convert(
        self, value: str, param: click.Parameter | None, ctx: click.Context | None
    ) -> SecurePath:
        if is_stage_path(value):
            raise CliArgumentError(
                f"Stage paths are not supported. Please provide a local {self._noun} path."
            )
        return SecurePath(value).resolve()


class LocalDirectoryType(_LocalPathType):
    _noun = "directory"


class LocalFileType(_LocalPathType):
    _noun = "file"


def identifier_argument(
    sf_object: str,
    example: str,
    click_type: click.ParamType = IdentifierType(),
    callback: Callable | None = None,
    is_optional: bool = False,
) -> typer.Argument:
    return typer.Argument(
        None if is_optional else ...,
        help=f"Identifier of the {sf_object}; for example: {example}",
        show_default=False,
        click_type=click_type,
        callback=callback,
    )


def identifier_stage_argument(
    sf_object: str,
    example: str,
    callback: Callable | None = None,
    allow_user_stage: bool = False,
) -> typer.Argument:
    return identifier_argument(
        sf_object,
        example,
        click_type=IdentifierStageType(allow_user_stage=allow_user_stage),
        callback=callback,
    )


def identifier_stage_path_argument(
    sf_object: str, example: str, callback: Callable | None = None
) -> typer.Argument:
    return identifier_argument(
        sf_object, example, click_type=IdentifierStagePathType(), callback=callback
    )


def execution_identifier_argument(sf_object: str, example: str) -> typer.Argument:
    return typer.Argument(
        ...,
        help=f"Execution identifier of the {sf_object}. For example: {example}",
        show_default=False,
    )


def project_definition_option(is_optional: bool):
    def project_path_callback(project_path: str) -> str:
        ctx_mgr = get_cli_context_manager()
        ctx_mgr.project_path_arg = project_path
        ctx_mgr.project_is_optional = is_optional
        return project_path

    return typer.Option(
        None,
        "-p",
        "--project",
        help=f"Path where the Snowflake project is stored. "
        f"Defaults to the current working directory.",
        callback=project_path_callback,
        show_default=False,
    )


def project_env_overrides_option():
    def project_env_overrides_callback(
        env_overrides_args_list: list[str],
    ) -> dict[str, str]:
        env_overrides_args_map = {
            v.key: v.value for v in parse_key_value_variables(env_overrides_args_list)
        }
        get_cli_context_manager().project_env_overrides_args = env_overrides_args_map
        return env_overrides_args_map

    return typer.Option(
        [],
        "--env",
        help="String in the format key=value. Overrides variables from the env section used for templates.",
        callback=project_env_overrides_callback,
        show_default=False,
    )


def deprecated_flag_callback(msg: str):
    def _warning_callback(ctx: click.Context, param: click.Parameter, value: Any):
        if ctx.get_parameter_source(param.name) != click.core.ParameterSource.DEFAULT:  # type: ignore[attr-defined]
            cli_console.warning(message=msg)
        return value

    return _warning_callback


def deprecated_flag_callback_enum(msg: str):
    def _warning_callback(ctx: click.Context, param: click.Parameter, value: Any):
        if ctx.get_parameter_source(param.name) != click.core.ParameterSource.DEFAULT:  # type: ignore[attr-defined]
            cli_console.warning(message=msg)
        # Typer bug: enums passed through callback are turning into None,
        # unless their explicit value is returned ¯\_(ツ)_/¯
        return value.value

    return _warning_callback


def _interactive_callback(val):
    if val is None:
        return is_tty_interactive()
    return val


InteractiveOption = typer.Option(
    None,
    help="When enabled, this option displays prompts even if the standard input and output are not terminal devices. Defaults to True in an interactive shell environment, and False otherwise.",
    callback=_interactive_callback,
    show_default=False,
)

ForceOption = typer.Option(
    False,
    "--force",
    help="When enabled, this option causes the command to implicitly approve any prompts that arise. You should enable this option if interactive mode is not specified and if you want perform potentially destructive actions. Defaults to unset.",
    is_flag=True,
)
