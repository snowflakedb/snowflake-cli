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

import itertools
import logging
from enum import Enum
from pathlib import Path
from textwrap import dedent
from typing import Generator, Iterable, List, Optional, cast

import click
import typer
from click import ClickException
from snowflake.cli._plugins.apps.app_yml import load_app_yml
from snowflake.cli._plugins.apps.commands import (
    snowflake_app_bundle,
    snowflake_app_deploy,
    snowflake_app_events,
    snowflake_app_init,
    snowflake_app_open,
    snowflake_app_setup,
    snowflake_app_teardown,
    snowflake_app_templates,
    snowflake_app_validate,
)
from snowflake.cli._plugins.apps.feature_flags import SnowflakeAppFeatureFlag
from snowflake.cli._plugins.apps.templates import (
    TEMPLATES_RELEASE_TAG,
    TEMPLATES_REPOSITORY,
)
from snowflake.cli._plugins.nativeapp.artifacts import VersionInfo
from snowflake.cli._plugins.nativeapp.common_flags import ValidateOption
from snowflake.cli._plugins.nativeapp.entities.application import ApplicationEntityModel
from snowflake.cli._plugins.nativeapp.entities.application_package import (
    ApplicationPackageEntityModel,
)
from snowflake.cli._plugins.nativeapp.release_channel.commands import (
    app as release_channels_app,
)
from snowflake.cli._plugins.nativeapp.release_directive.commands import (
    app as release_directives_app,
)
from snowflake.cli._plugins.nativeapp.sf_facade import get_snowflake_facade
from snowflake.cli._plugins.nativeapp.v2_conversions.compat import (
    NATIVE_APP_ENTITY_TYPES,
    SNOWFLAKE_APP_ENTITY_TYPES,
    AppFlow,
    find_entity,
    force_project_definition_v2,
    native_app_only,
    set_app_flow,
    with_app_flow_routing,
)
from snowflake.cli._plugins.nativeapp.version.commands import app as versions_app
from snowflake.cli._plugins.workspace.manager import WorkspaceManager
from snowflake.cli.api.cli_global_context import (
    get_cli_context,
    get_cli_context_manager,
)
from snowflake.cli.api.commands.command_docs import (
    CommandDocs,
    Example,
    bullet,
    bullet_list,
    code,
    link,
    note,
    plain_text,
    ref,
)
from snowflake.cli.api.commands.decorators import (
    with_project_definition,
)
from snowflake.cli.api.commands.flags import (
    ForceOption,
    InteractiveOption,
)
from snowflake.cli.api.commands.snow_typer import SnowTyperFactory, SortedTyperGroup
from snowflake.cli.api.config import get_file_io_encoding
from snowflake.cli.api.entities.utils import EntityActions
from snowflake.cli.api.exceptions import (
    IncompatibleParametersError,
    UnmetParametersError,
)
from snowflake.cli.api.output.types import (
    CommandResult,
    MessageResult,
    ObjectResult,
    StreamResult,
)
from snowflake.cli.api.project.definition import _get_merged_definitions
from snowflake.cli.api.project.definition_manager import DefinitionManager
from snowflake.cli.api.project.util import same_identifiers
from typing_extensions import Annotated

log = logging.getLogger(__name__)

# Help panels used to group ``snow app`` subcommands. They double as the
# filter key for SmartAppGroup: when a project's app family is unambiguous,
# the panel that belongs to the other family is hidden from help.
NATIVE_APP_PANEL = "Native App commands"
SNOWFLAKE_APP_PANEL = "Snowflake App Runtime commands"
COMMON_PANEL = "Common commands"


def _detect_app_family(cwd: str) -> Optional[AppFlow]:
    """Best-effort, side-effect-free detection of a project's app family.

    Reads the raw (un-templated, un-validated) ``snowflake.yml`` merged with
    ``snowflake.local.yml`` and returns ``AppFlow.NATIVE_APP``,
    ``AppFlow.SNOWFLAKE_APP``, or ``None``. Only reports a concrete family when
    the project unambiguously belongs to it; anything else (no project, parse
    error, or a mix of both families) yields ``None`` so help falls back to
    showing every command.
    """
    try:
        # An app.yml (version 2) marks a Snowflake App Runtime project and
        # takes precedence over snowflake.yml, so detect it first (it may be the
        # only manifest present).
        if load_app_yml(Path(cwd)) is not None:
            return AppFlow.SNOWFLAKE_APP

        root = DefinitionManager.find_project_root(Path(cwd))
        if root is None:
            return None
        paths = DefinitionManager(str(root)).project_config_paths
        raw = (
            _get_merged_definitions(paths, encoding=get_file_io_encoding() or "utf-8")
            or {}
        )

        # v1 definitions are always Native App -- they use the top-level
        # ``native_app`` key rather than typed entities.
        if raw.get("native_app") is not None:
            return AppFlow.NATIVE_APP

        entities = raw.get("entities") or {}
        types = {
            str(entity.get("type", "")).strip().lower()
            for entity in entities.values()
            if isinstance(entity, dict)
        }
        has_native = bool(types & NATIVE_APP_ENTITY_TYPES)
        has_snowflake = bool(types & SNOWFLAKE_APP_ENTITY_TYPES)
        if has_native and not has_snowflake:
            return AppFlow.NATIVE_APP
        if has_snowflake and not has_native:
            return AppFlow.SNOWFLAKE_APP
        return None
    except Exception:  # noqa: BLE001 - help must never crash on a bad manifest
        log.debug("Could not detect app family for smart help", exc_info=True)
        return None


class SmartAppGroup(SortedTyperGroup):
    """``snow app`` group that hides the irrelevant family's commands from help.

    Filtering only affects the help listing (``list_commands``). Hidden
    commands remain fully runnable via ``get_command`` -- they simply don't
    clutter the help output for a project that clearly belongs to one family.
    """

    # The panel to hide for each unambiguous family (the *other* family's panel).
    _PANEL_TO_HIDE = {
        AppFlow.NATIVE_APP: SNOWFLAKE_APP_PANEL,
        AppFlow.SNOWFLAKE_APP: NATIVE_APP_PANEL,
    }

    def list_commands(self, ctx: click.Context) -> List[str]:
        # Detection runs on every help render (not cached): it is cheap and the
        # result depends on the current working directory, which can change
        # between invocations within a single process (e.g. tests, REPLs).
        names = super().list_commands(ctx)
        hidden_panel = self._PANEL_TO_HIDE.get(_detect_app_family(str(Path.cwd())))
        if hidden_panel is None:
            return names
        return [
            name
            for name in names
            if getattr(self.get_command(ctx, name), "rich_help_panel", None)
            != hidden_panel
        ]


app = SnowTyperFactory(
    name="app",
    help="Manages Snowflake Native Apps and Snowflake App Runtime.",
    group_class=SmartAppGroup,
)
app.add_typer(versions_app, rich_help_panel=NATIVE_APP_PANEL)
app.add_typer(release_directives_app, rich_help_panel=NATIVE_APP_PANEL)
app.add_typer(release_channels_app, rich_help_panel=NATIVE_APP_PANEL)


@app.callback()
def _app_group_callback() -> None:
    """Typer group callback for ``snow app *``.

    Previously this set ``app_flow = snowflake_app`` as a blanket default.
    That caused incorrect telemetry: the ``executing_command`` event (emitted
    before the command body runs) reported ``app_flow = snowflake_app`` even
    for native-app projects. The routing decorators (``with_app_flow_routing``,
    ``native_app_only``) set the correct value inside the command callable,
    which is after ``executing_command`` fires but before
    ``result_executing_command``.

    We no longer set a default here. The ``app_flow`` field will be absent on
    ``executing_command`` events (matching the documented contract in
    telemetry.py) and present with the correct value on result/error events.

    We do, however, default the project-definition encoding to UTF-8 for the
    whole ``snow app`` command group. ``snowflake.yml`` is a CLI-owned manifest
    that is written as UTF-8, so reading it as UTF-8 keeps app commands working
    with non-ASCII content (e.g. a non-Latin app title) regardless of the host's
    default code page (cp1252/cp932 on Windows). An explicit
    ``cli.encoding.file_io`` setting still takes precedence when the user has
    configured one; UTF-8 is only the default. Other command groups are
    unaffected and keep honoring ``cli.encoding.file_io`` / the platform default.
    """
    get_cli_context_manager().project_definition_encoding = (
        get_file_io_encoding() or "utf-8"
    )


# Sentinel used on events --last to tell "user didn't pass --last" apart
# from "user explicitly asked for 0". The merged command shares --last across
# both flows, which have different defaults when the user doesn't set it
# (Native App: -1, Snowflake App Runtime: the server-side inline record cap).
_EVENTS_LAST_UNSET = -1

# Native-App polling interval default when ``--follow`` is used. The
# ``--follow-interval`` Typer option defaults to ``None`` so that we can
# tell an explicit ``--follow-interval 10`` apart from "user didn't pass
# the flag" when rejecting wrong-flow options in the Snowflake App Runtime flow.
_DEFAULT_FOLLOW_INTERVAL_SECONDS = 10


def _snowflake_app_target_option(action: str) -> typer.Option:
    """Build the shared ``--target`` option for a Snowflake App Runtime command.

    The target selects which ``app.yml`` environment (from the ``targets``
    block, version 2+) the command operates on; it has no meaning for the
    ``snowflake.yml`` / Native App flows and is rejected there.
    """
    return typer.Option(
        None,
        "--target",
        help=(
            "(Snowflake App Runtime only) Name of the target (environment) to "
            f"{action}, as declared in the 'targets' block of app.yml (version 2 "
            "or higher). Defaults to 'targets.default'."
        ),
    )


def _reject_native_app_options(command: str, **options: object) -> None:
    """Raise a clear error if the user passed Native-App-only options while
    running the command against a ``snowflake-app`` entity.

    ``options`` maps CLI flag name -> explicitly-provided value (or ``None``
    if the option was left at its default).
    """
    set_options = [name for name, value in options.items() if value is not None]
    if set_options:
        joined = ", ".join(sorted(set_options))
        raise ClickException(
            f"'snow app {command}' was invoked against a Snowflake App Runtime "
            f"entity (type: snowflake-app), but the following Native App "
            f"options were provided: {joined}. Remove them and try again."
        )


def _reject_snowflake_app_options(command: str, **options: object) -> None:
    """Raise a clear error if the user passed Snowflake-App-only options
    while running the command against a Native App entity."""
    set_options = [name for name, value in options.items() if value is not None]
    if set_options:
        joined = ", ".join(sorted(set_options))
        raise ClickException(
            f"'snow app {command}' was invoked against a Native App entity "
            f"(application / application package), but the following "
            f"Snowflake App Runtime options were provided: {joined}. "
            f"Remove them and try again."
        )


@app.command(
    "setup",
    requires_connection=True,
    rich_help_panel=SNOWFLAKE_APP_PANEL,
    docs=CommandDocs(
        related=(
            link("/developer-guide/snowflake-cli/index"),
            link(
                "/developer-guide/snowflake-cli/command-reference/overview",
                "Snowflake CLI command reference",
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/native-apps-commands/overview"
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/native-apps-commands/deploy-app"
            ),
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow app setup"),
                " command bootstraps a new Snowflake App Runtime project by generating an ",
                code("app.yml"),
                " file. Edit ",
                code("app.yml"),
                " after the command completes, then run ",
                code("snow app deploy"),
                " to ship your changes.",
            ),
            plain_text(
                "If an application service with the same name already exists in "
                "the resolved database and schema, ",
                code("snow app setup"),
                " warns that deploying the project will replace that app. Pass a "
                "different ",
                code("--app-name"),
                " to create a separate app instead.",
            ),
            plain_text(
                "Starting with ",
                ref("sf-cli"),
                " version 3.17.0, ",
                code("snow app"),
                " commands support both Snowflake Native Apps (",
                code("application"),
                " and ",
                code("application package"),
                " entities) and Snowflake App Runtime (",
                code("snowflake-app"),
                " entities). Shared subcommands such as ",
                code("bundle"),
                ", ",
                code("deploy"),
                ", ",
                code("validate"),
                ", ",
                code("open"),
                ", ",
                code("events"),
                ", and ",
                code("teardown"),
                " select the correct flow automatically based on the project files.",
            ),
            plain_text(
                "Current Snowflake App Runtime projects use an ",
                code("app.yml"),
                " with ",
                code("version: 2"),
                ". The ",
                code("snowflake-app"),
                " entity layout in ",
                code("snowflake.yml"),
                " is deprecated and will stop being supported in an upcoming "
                "version of ",
                ref("sf-cli"),
                ".",
            ),
        ),
        examples=(
            Example(
                description=plain_text(
                    "Initialize ",
                    code("app.yml"),
                    " for a Snowflake App Runtime project in the current directory:",
                ),
                command="snow app setup",
            ),
            Example(
                description=plain_text(
                    "After running the command, edit ",
                    code("app.yml"),
                    " to configure your app, then deploy it:",
                ),
                command="snow app deploy",
            ),
            Example(
                description=plain_text(
                    "Show the resolved configuration without writing ",
                    code("app.yml"),
                    ":",
                ),
                command="snow app setup --dry-run",
            ),
        ),
    ),
)
def app_setup(
    app_name: Optional[str] = typer.Option(
        None,
        "--app-name",
        help="Name of the Snowflake App Runtime to initialize. Defaults to the current directory name.",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Only print the resolved configuration values without writing app.yml.",
    ),
    compute_pool: Optional[str] = typer.Option(
        None,
        "--compute-pool",
        help="Compute pool for building and running the app.",
        hidden=True,
    ),
    build_eai: Optional[str] = typer.Option(
        None,
        "--build-eai",
        help="External access integration used during the app build.",
    ),
    capabilities: bool = typer.Option(
        False,
        "--capabilities",
        help="Only report whether the account supports each Snowflake App "
        "Runtime capability, without writing app.yml.",
        hidden=True,
    ),
    **options,
) -> CommandResult:
    """
    (Snowflake App Runtime only) Initializes an app.yml for a Snowflake App Runtime project.

    Creates an `app.yml` in the current directory: a flat `version: 2`
    manifest whose `name`, `database`, `schema`, and `query_warehouse`
    are preconfigured from account parameters and the current connection.
    This command does not apply to Native App projects.
    """
    set_app_flow(AppFlow.SNOWFLAKE_APP)
    return snowflake_app_setup(
        app_name, dry_run, compute_pool, build_eai, capabilities=capabilities
    )


_APP_TEMPLATES_RELATED = (
    link("/developer-guide/snowflake-cli/index"),
    link(
        "/developer-guide/snowflake-cli/command-reference/overview",
        "Snowflake CLI command reference",
    ),
)

_TemplatesRefOption = typer.Option(
    None,
    "--ref",
    help=f"Branch, tag, or commit of {TEMPLATES_REPOSITORY} to read the templates "
    f"from. Defaults to the {TEMPLATES_RELEASE_TAG} release tag.",
    show_default=False,
)


@app.command(
    "templates",
    requires_connection=False,
    hidden=not SnowflakeAppFeatureFlag.ENABLE_APP_TEMPLATES.is_enabled(),
    rich_help_panel=SNOWFLAKE_APP_PANEL,
    docs=CommandDocs(
        related=_APP_TEMPLATES_RELATED,
        usage_notes=(
            plain_text(
                "The templates come from the ",
                code(TEMPLATES_RELEASE_TAG),
                " release tag of the public ",
                code(TEMPLATES_REPOSITORY),
                " repository on GitHub, so the command needs HTTPS access to ",
                code("github.com"),
                " and ",
                code("raw.githubusercontent.com"),
                ". It doesn't connect to Snowflake. Pass ",
                code("--ref"),
                " to read another branch, tag, or commit, such as the unreleased "
                "templates on ",
                code("main"),
                ".",
            ),
            plain_text(
                "With ",
                code("--format json"),
                ", each template also lists when to use it, when not to, and "
                "the account capabilities it needs.",
            ),
        ),
        examples=(
            Example(
                description=plain_text("List the templates:"),
                command="snow app templates",
            ),
            Example(
                description=plain_text("List the templates with all their details:"),
                command="snow app templates --format json",
            ),
            Example(
                description=plain_text(
                    "List the unreleased templates on ", code("main"), ":"
                ),
                command="snow app templates --ref main",
            ),
        ),
    ),
)
def app_templates(
    ref: Optional[str] = _TemplatesRefOption,
    **options,
) -> CommandResult:
    """
    (Snowflake App Runtime only) Lists the templates for new Snowflake App Runtime projects.
    """
    set_app_flow(AppFlow.SNOWFLAKE_APP)
    return snowflake_app_templates(ref)


@app.command(
    "init",
    requires_connection=True,
    hidden=not SnowflakeAppFeatureFlag.ENABLE_APP_TEMPLATES.is_enabled(),
    rich_help_panel=SNOWFLAKE_APP_PANEL,
    docs=CommandDocs(
        related=_APP_TEMPLATES_RELATED,
        usage_notes=(
            plain_text(
                "The ",
                code("snow app init"),
                " command creates a project from a template in the public ",
                code(TEMPLATES_REPOSITORY),
                " repository on GitHub, at its ",
                code(TEMPLATES_RELEASE_TAG),
                " release tag, or at the branch, tag, or commit you pass with ",
                code("--ref"),
                ". Every file is checked against the template catalog before "
                "the project is written. Run ",
                code("snow app templates"),
                " to list the templates.",
            ),
            plain_text(
                "The project's ",
                code("app.yml"),
                " says where the app deploys: its ",
                code("database"),
                ", ",
                code("schema"),
                ", and ",
                code("query_warehouse"),
                " are resolved the way ",
                code("snow app setup"),
                " resolves them. Its first line records the template, ref, and "
                "commit the project came from. Run ",
                code("snow app deploy"),
                " in the project directory to deploy the app.",
            ),
        ),
        examples=(
            Example(
                description=plain_text(
                    "Create a project in ",
                    code("my-app"),
                    " from the default template:",
                ),
                command="snow app init my-app",
            ),
            Example(
                description=plain_text("Create a project from a specific template:"),
                command="snow app init sales-dashboard --template nextjs",
            ),
            Example(
                description=plain_text(
                    "Create a project from the unreleased templates on ",
                    code("main"),
                    ":",
                ),
                command="snow app init my-app --ref main",
            ),
        ),
    ),
)
def app_init(
    path: str = typer.Argument(
        ...,
        help="Directory to create the project in. It must not exist, or must be empty.",
        show_default=False,
    ),
    template: Optional[str] = typer.Option(
        None,
        "--template",
        help="Template to create the project from, as listed by `snow app templates`. "
        "Defaults to the default template.",
    ),
    app_name: Optional[str] = typer.Option(
        None,
        "--app-name",
        help="Name of the app. Defaults to the project directory's name.",
    ),
    ref: Optional[str] = _TemplatesRefOption,
    **options,
) -> CommandResult:
    """
    (Snowflake App Runtime only) Creates a Snowflake App Runtime project from a template.
    """
    set_app_flow(AppFlow.SNOWFLAKE_APP)
    return snowflake_app_init(path, template, app_name, ref)


@app.command("bundle", rich_help_panel=COMMON_PANEL)
@with_project_definition()
@with_app_flow_routing()
def app_bundle(
    **options,
) -> CommandResult:
    """
    Prepares a local folder with configured app artifacts.

    For Native App projects (application / application package entities):
      Bundles the application package artifacts defined in snowflake.yml.

    For Snowflake App Runtime projects (snowflake-app entities):
      Resolves artifacts defined in snowflake.yml and copies them to
      ``output/bundle`` so you can inspect what would be uploaded on deploy.
    """
    app_flow: AppFlow = options["app_flow"]
    if app_flow == AppFlow.SNOWFLAKE_APP:
        return snowflake_app_bundle(options.get("entity_id") or None)

    cli_context = get_cli_context()
    ws = WorkspaceManager(
        project_definition=cli_context.project_definition,
        project_root=cli_context.project_root,
    )
    package_id = options["package_entity_id"]
    package = cli_context.project_definition.entities[package_id]
    ws.perform_action(
        package_id,
        EntityActions.BUNDLE,
    )
    return MessageResult(f"Bundle generated at {ws.project_root / package.deploy_root}")


@app.command(
    "diff", requires_connection=True, hidden=True, rich_help_panel=NATIVE_APP_PANEL
)
@with_project_definition()
@native_app_only("diff")
@force_project_definition_v2()
def app_diff(
    **options,
) -> CommandResult | None:
    """
    (Native App only) Performs a diff between the app's source stage and the local deploy root.
    """
    cli_context = get_cli_context()
    ws = WorkspaceManager(
        project_definition=cli_context.project_definition,
        project_root=cli_context.project_root,
    )
    package_id = options["package_entity_id"]
    diff = ws.perform_action(
        package_id,
        EntityActions.DIFF,
        print_to_console=not cli_context.output_format.is_json,
    )
    if cli_context.output_format.is_json:
        return ObjectResult(diff.to_dict())

    return None


@app.command(
    "run",
    requires_connection=True,
    rich_help_panel=NATIVE_APP_PANEL,
    docs=CommandDocs(
        related=(
            link("/developer-guide/snowflake-cli/index"),
            link(
                "/developer-guide/snowflake-cli/command-reference/overview",
                "Snowflake CLI command reference",
            ),
            link("/developer-guide/snowflake-cli/native-apps/overview"),
            link(
                "/developer-guide/snowflake-cli/command-reference/native-apps-commands/overview"
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/native-apps-commands/open-app"
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/native-apps-commands/teardown-app"
            ),
        ),
        usage_notes=(
            note(
                "This command does not accept a role or warehouse overrides to your ",
                code("config.toml"),
                " file. Please add them to the native app definition in the ",
                code("snowflake.yml"),
                " or ",
                code("snowflake.local.yml"),
                " instead.",
            ),
            plain_text(
                "This command relies on the resolved project definition to determine the stage to which to upload files, which files to upload, and the name of the objects to create. For guidance on defaults, please refer to ",
                link("/developer-guide/snowflake-cli/native-apps/about-projects"),
                " and ",
                link(
                    "/developer-guide/snowflake-cli/command-reference/bootstrap-commands/init",
                    "snow init",
                ),
                " usage notes. You can also change them to be according to your own preference, though it is your responsibility to check if there is any clash with existing objects in your account.",
            ),
            bullet_list(
                bullet(
                    "Objects created by ",
                    ref("sf-cli"),
                    " are tagged with a special comment ",
                    code("GENERATED_BY_SNOWCLI"),
                    ".",
                ),
                bullet(
                    "The role(s) used to create the application package and instance must have the proper account-level privileges to work with Snowflake Native Applications. See ",
                    link("/developer-guide/native-apps/creating-app-package"),
                    " and ",
                    link("/developer-guide/native-apps/installing-testing-application"),
                    " for more information.",
                ),
            ),
            plain_text(
                "By default, the ",
                code("snow app run"),
                " command creates an application package in your Snowflake account, uploads code files to its stage, validates the setup script SQL, and then creates (or upgrades) a development-mode instance of that application. You should keep the following in mind when running the default command:",
            ),
            bullet_list(
                bullet(
                    "All files specified under ",
                    code("nativeapp.project.artifacts"),
                    " in the project definition file(s) are uploaded to the Snowflake stage. This artifact must include a ",
                    code("manifest.yml"),
                    " file and its related setup script(s).",
                ),
                bullet(
                    "All files specified under ",
                    code("nativeapp.project.artifacts"),
                    " must have already been compiled and packaged separately, if needed, before calling ",
                    code("snow app run"),
                    ". ",
                    ref("sf-cli"),
                    " does not offer any feature to perform these intermediate tasks for you, so you have full control over your build process by executing it in your own scripts.",
                ),
                bullet(
                    ref("sf-cli"),
                    " uses default application package name, stage name, and application name when creating those objects.",
                ),
                bullet(
                    "Subsequent runs of ",
                    code("snow app run"),
                    " after the initial one compare the state of your uploaded files to the files in your local directory, and selectively upload only the modified files to save you time. If any files have changed, the application is upgraded based on the new contents of the stage.",
                ),
                bullet(
                    "If the application package already exists and its distribution property is ",
                    code("INTERNAL"),
                    ", the command checks if the package was created by the ",
                    ref("sf-cli"),
                    ". If it was not, the command throws an error. If the distribution of the application package is ",
                    code("EXTERNAL"),
                    ", no such check is performed.",
                ),
                bullet(
                    "The command warns you if the application package you are working with has a different value for distribution than is set in your resolved project definition, but continues execution.",
                ),
                bullet(
                    "The application instance is created or upgraded in ",
                    link("#label-native-apps-dev-mode", "development mode"),
                    ". Specifically, it uses the ",
                    link(
                        "#label-native-apps-application-creating-stage",
                        "staged files",
                    ),
                    ".",
                ),
            ),
            plain_text(
                "If you specify a ",
                code("--version"),
                ", ",
                code("--patch"),
                " or ",
                code("--from-release-directive"),
                " option, this command upgrades your existing application instance, or creates one if the application does not exist. It does not create an application package in this scenario.",
            ),
            bullet_list(
                bullet(
                    "If ",
                    ref("sf-cli"),
                    " is not able to update your application for any reason, such as trying to upgrade an application initially installed in loose files mode to use release directives instead, it attempts to drop the existing application and create a new one using the desired installation strategy. The command prompts you to confirm the drop before performing the action.",
                ),
                bullet(
                    "If you do not want to interact with the command and instead force all actions, use the ",
                    code("--force"),
                    " option to bypass all prompts, which proxies as a yes to all the inputs asking whether to proceed with destructive actions.",
                ),
                bullet(
                    ref("sf-cli"),
                    " tries to determine if you are running the commands in an interactive shell. If ",
                    code("--force"),
                    " is not provided and you are executing commands in the interactive shell, it automatically chooses the interactive option for you.",
                ),
                bullet(
                    "If you want to force ",
                    ref("sf-cli"),
                    " to interact with you even if not in an interactive shell, use the ",
                    code("--interactive"),
                    " option.",
                ),
            ),
        ),
        examples=(
            Example(
                description=plain_text(
                    "These examples assume you have made the necessary changes to your code files and added them to your ",
                    code("snowflake.yml"),
                    " or ",
                    code("snowflake.local.yml"),
                    " files.",
                ),
                command="",
            ),
            Example(
                description=plain_text(
                    "If you want to create an application package and an application using staged files, you can execute:"
                ),
                command=(
                    "cd my_app_project\n"
                    "my_app_project_build_script.sh\n"
                    'snow app run --connection="dev"'
                ),
            ),
            Example(
                description=plain_text(
                    "If you already have an application package with a version and a patch, want to create an application from this version and patch, and invoke the interactive mode, you can execute:"
                ),
                command='snow app run --version V1 --patch 12 --interactive --connection="dev"',
            ),
            Example(
                description=plain_text(
                    "Here, version ",
                    code("V1"),
                    " and patch ",
                    code("12"),
                    " are used as an example only.",
                ),
                command="",
            ),
            Example(
                description=plain_text(
                    "If you have an existing release directive set on an application package, want to create an application from it and bypass the interactive mode, you can execute:"
                ),
                command='snow app run --from-release-directive --force --connection="dev"',
            ),
            Example(
                description=plain_text(
                    "To create an application from the release directive of a non-default release channel, execute:"
                ),
                command='snow app run --from-release-directive --channel ALPHA --connection="dev"',
            ),
            Example(
                description=plain_text(
                    "This example shows how to pass in multiple environment variables using the ",
                    code("--env"),
                    " option:",
                ),
                command='snow app run --env source_folder="src/app" --env stage_name=mystage',
            ),
        ),
    ),
)
@with_project_definition()
@native_app_only("run")
@force_project_definition_v2(app_required=True)
def app_run(
    version: Optional[str] = typer.Option(
        None,
        help=f"""The version defined in an existing application package from which you want to create an application object.
        The application object and application package names are determined from the project definition file.""",
    ),
    patch: Optional[int] = typer.Option(
        None,
        "--patch",
        help=f"""The patch number under the given `--version` defined in an existing application package that should be used to create an application object.
        The application object and application package names are determined from the project definition file.""",
    ),
    from_release_directive: Optional[bool] = typer.Option(
        False,
        "--from-release-directive",
        help=f"""Creates or upgrades an application object to the version and patch specified by the release directive applicable to your Snowflake account.
        The command fails if no release directive exists for your Snowflake account for a given application package, which is determined from the project definition file. Default: unset.""",
        is_flag=True,
    ),
    channel: str = typer.Option(
        None,
        show_default=False,
        help=f"""The name of the release channel to use when creating or upgrading an application instance from a release directive.
        Requires the `--from-release-directive` flag to be set. If unset, the default channel will be used.""",
    ),
    interactive: bool = InteractiveOption,
    force: Optional[bool] = ForceOption,
    validate: bool = ValidateOption,
    **options,
) -> CommandResult:
    """
    (Native App only) Creates an application package in your Snowflake account, uploads code files to its stage,
    then creates or upgrades an application object from the application package.
    """
    cli_context = get_cli_context()
    ws = WorkspaceManager(
        project_definition=cli_context.project_definition,
        project_root=cli_context.project_root,
    )
    app_id = options["app_entity_id"]
    app_model = cli_context.project_definition.entities[app_id]
    ws.perform_action(
        app_id,
        EntityActions.DEPLOY,
        validate=validate,
        version=version,
        patch=patch,
        from_release_directive=from_release_directive,
        prune=True,
        recursive=True,
        paths=[],
        interactive=interactive,
        force=force,
        release_channel=channel,
    )
    app = ws.get_entity(app_id)
    return MessageResult(
        f"Your application object ({app_model.fqn.name}) is now available:\n{app.get_snowsight_url()}"
    )


@app.command("open", requires_connection=True, rich_help_panel=COMMON_PANEL)
@with_project_definition()
@with_app_flow_routing(app_required=True)
def app_open(
    print_only: bool = typer.Option(
        False,
        "--print-only",
        help="(Snowflake App Runtime only) Print the app URL without opening it in the browser.",
    ),
    settings: bool = typer.Option(
        False,
        "--settings",
        help="(Snowflake App Runtime only) Open the app settings page in Snowsight instead of the app itself.",
    ),
    watch: bool = typer.Option(
        False,
        "--watch",
        help="(Snowflake App Runtime only) Do not fail if the app service does not exist yet; poll until its endpoint is ready.",
    ),
    target: Optional[str] = _snowflake_app_target_option("open"),
    **options,
) -> CommandResult:
    """
    Opens the deployed app in the browser.

    For Native App projects (application / application package entities):
      Opens the Snowflake Native App's Snowsight URL if the app is installed.

    For Snowflake App Runtime projects (snowflake-app entities):
      Resolves the service endpoint URL and launches the browser. Use
      ``--print-only`` to print the URL, or ``--settings`` to open the
      Snowsight app-settings page instead. Use ``--watch`` to wait for the
      app service to be created and become ready instead of failing.
    """
    app_flow: AppFlow = options["app_flow"]
    if app_flow == AppFlow.SNOWFLAKE_APP:
        return snowflake_app_open(
            options.get("entity_id") or None,
            print_only,
            settings,
            watch,
            target=target,
        )

    _reject_snowflake_app_options(
        "open",
        **{
            "--print-only": True if print_only else None,
            "--settings": True if settings else None,
            "--watch": True if watch else None,
            "--target": target,
        },
    )

    cli_context = get_cli_context()
    ws = WorkspaceManager(
        project_definition=cli_context.project_definition,
        project_root=cli_context.project_root,
    )
    app_id = options["app_entity_id"]
    native_app = ws.get_entity(app_id)
    if get_snowflake_facade().get_existing_app_info(native_app.name, native_app.role):
        typer.launch(native_app.get_snowsight_url())
        return MessageResult(f"Snowflake Native App opened in browser.")
    else:
        return MessageResult(
            'Snowflake Native App not yet deployed! Please run "snow app run" first.'
        )


@app.command("teardown", requires_connection=True, rich_help_panel=COMMON_PANEL)
@with_project_definition()
@with_app_flow_routing(single_app_and_package=False)
def app_teardown(
    force: Optional[bool] = ForceOption,
    cascade: Optional[bool] = typer.Option(
        None,
        help="(Native App only) Whether to drop all application objects owned by the application within the account. Default: false.",
        show_default=False,
    ),
    interactive: bool = InteractiveOption,
    target: Optional[str] = _snowflake_app_target_option("tear down"),
    **options,
) -> CommandResult:
    """
    Drops the deployed app and its associated objects.

    For Native App projects (application / application package entities):
      Attempts to drop both the application object and application package
      as defined in the project definition file.

    For Snowflake App Runtime projects (snowflake-app entities):
      Drops the application service (or SPCS service), the code stage,
      and the build job service.

    Unless ``--force`` is provided, prompts for confirmation before dropping.
    """
    app_flow: AppFlow = options["app_flow"]
    if app_flow == AppFlow.SNOWFLAKE_APP:
        _reject_native_app_options(
            "teardown",
            **{
                "--cascade": cascade,
            },
        )
        return snowflake_app_teardown(
            options.get("entity_id") or None, bool(force), target=target
        )

    _reject_snowflake_app_options("teardown", **{"--target": target})

    cli_context = get_cli_context()
    project = cli_context.project_definition
    package_entity_id = options.get("package_entity_id", "")

    app_package_entity = find_entity(
        project,
        ApplicationPackageEntityModel,
        package_entity_id,
        disambiguation_option="--package-entity-id",
        required=True,
    )
    assert app_package_entity is not None  # satisfy mypy

    ws = WorkspaceManager(
        project_definition=cli_context.project_definition,
        project_root=cli_context.project_root,
    )

    # TODO: get all apps created from this application package from snowflake, compare, confirm and drop.
    # TODO: add messaging/confirmation here for extra apps found as part of above
    all_packages_with_id = [
        package_entity.entity_id
        for package_entity in project.get_entities_by_type(
            ApplicationPackageEntityModel.get_type()
        ).values()
        if same_identifiers(package_entity.fqn.name, app_package_entity.fqn.name)
    ]

    for native_app_entity in project.get_entities_by_type(
        ApplicationEntityModel.get_type()
    ).values():
        if native_app_entity.from_.target in all_packages_with_id:
            ws.perform_action(
                native_app_entity.entity_id,
                EntityActions.DROP,
                force_drop=force,
                interactive=interactive,
                cascade=cascade,
            )
    ws.perform_action(
        app_package_entity.entity_id,
        EntityActions.DROP,
        force_drop=force,
        interactive=interactive,
        cascade=cascade,
    )

    return MessageResult(f"Teardown is now complete.")


@app.command("deploy", requires_connection=True, rich_help_panel=COMMON_PANEL)
@with_project_definition()
@with_app_flow_routing()
def app_deploy(
    prune: Optional[bool] = typer.Option(
        default=None,
        help=f"""(Native App only) Whether to delete specified files from the stage if they don't exist locally. If set, the command deletes files that exist in the stage, but not in the local filesystem. This option cannot be used when paths are specified.""",
    ),
    recursive: Optional[bool] = typer.Option(
        None,
        "--recursive/--no-recursive",
        "-r",
        help=f"""(Native App only) Whether to traverse and deploy files from subdirectories. If set, the command deploys all files and subdirectories; otherwise, only files in the current directory are deployed.""",
    ),
    paths: Optional[List[Path]] = typer.Argument(
        default=None,
        show_default=False,
        help=dedent(
            f"""
            (Native App only) Paths, relative to the project root, of files or directories you want to upload to a stage. If a file is
            specified, it must match one of the artifacts src pattern entries in snowflake.yml. If a directory is
            specified, it will be searched for subfolders or files to deploy based on artifacts src pattern entries. If
            unspecified, the command syncs all local changes to the stage."""
        ).strip(),
    ),
    interactive: bool = InteractiveOption,
    force: Optional[bool] = ForceOption,
    validate: bool = ValidateOption,
    upload_only: bool = typer.Option(
        False,
        "--upload-only",
        help="(Snowflake App Runtime only) Bundle and upload source artifacts to the configured code location "
        "(stage or workspace), then stop. Skips the build and deploy phases.",
    ),
    build_only: bool = typer.Option(
        False,
        "--build-only",
        help="(Snowflake App Runtime only) Run only the build phase (assumes artifacts have already been uploaded). "
        "Skips the upload and deploy phases.",
    ),
    promote_only: bool = typer.Option(
        False,
        "--promote-only",
        help="(Snowflake App Runtime only) Run only the deploy phase (assumes a previous build phase has already completed). "
        "Skips the upload and build phases. Use --version to promote a specific package version.",
    ),
    version: Optional[str] = typer.Option(
        None,
        "--version",
        help="(Snowflake App Runtime only) Package version to promote. "
        "Valid only with --promote-only. Use a name from "
        "SHOW VERSIONS IN ARTIFACT REPOSITORY, such as VERSION$1, or LATEST.",
    ),
    deploy_only: bool = typer.Option(
        False,
        "--deploy-only",
        hidden=True,
        help="Deprecated alias for --promote-only.",
    ),
    skip_certs_check: bool = typer.Option(
        False,
        "--skip-certs-check",
        hidden=True,
        help="(Snowflake App Runtime only) Skip the per-account URL certificate "
        "check when deploying a serverless app. By default, a missing certificate "
        "starts provisioning automatically and the deploy stops until it completes "
        "(up to ~3 hours).",
    ),
    target: Optional[str] = _snowflake_app_target_option("deploy"),
    **options,
) -> CommandResult:
    """
    Deploys the app.

    For Native App projects (application / application package entities):
      Creates an application package in your Snowflake account and syncs
      the local changes to the stage without creating or updating the
      application. Running this command with no arguments is a shorthand
      for ``snow app deploy --prune --recursive``.

    For Snowflake App Runtime projects (snowflake-app entities):
      Uploads bundled source artifacts, runs the server-side artifact repository
      build, then deploys the application service. The pipeline has three phases
      (upload, build, deploy). By default all three run in sequence; use
      ``--upload-only`` / ``--build-only`` / ``--promote-only`` to run a single
      phase. ``--promote-only --version`` promotes one existing package version.
    """
    app_flow: AppFlow = options["app_flow"]
    if app_flow == AppFlow.SNOWFLAKE_APP:
        _reject_native_app_options(
            "deploy",
            **{
                "--prune": prune,
                "--recursive": recursive,
                "paths": paths if paths else None,
            },
        )
        return snowflake_app_deploy(
            options.get("entity_id") or None,
            upload_only,
            build_only,
            promote_only or deploy_only,
            interactive=interactive,
            skip_certs_check=skip_certs_check,
            target=target,
            version=version,
        )

    _reject_snowflake_app_options(
        "deploy",
        **{
            "--upload-only": True if upload_only else None,
            "--build-only": True if build_only else None,
            "--promote-only": True if (promote_only or deploy_only) else None,
            "--skip-certs-check": True if skip_certs_check else None,
            "--target": target,
            "--version": version,
        },
    )

    has_paths = paths is not None and len(paths) > 0
    if prune is None and recursive is None and not has_paths:
        prune = True
        recursive = True
    else:
        if prune is None:
            prune = False
        if recursive is None:
            recursive = False
    if has_paths and prune:
        raise IncompatibleParametersError(["paths", "--prune"])

    cli_context = get_cli_context()
    ws = WorkspaceManager(
        project_definition=cli_context.project_definition,
        project_root=cli_context.project_root,
    )
    package_id = options["package_entity_id"]
    ws.perform_action(
        package_id,
        EntityActions.DEPLOY,
        prune=prune,
        recursive=recursive,
        paths=paths,
        validate=validate,
        interactive=interactive,
        force=force,
    )

    return MessageResult(
        f"Deployed successfully. Application package and stage are up-to-date."
    )


@app.command("validate", requires_connection=True, rich_help_panel=COMMON_PANEL)
@with_project_definition()
@with_app_flow_routing()
def app_validate(
    target: Optional[str] = _snowflake_app_target_option("validate"),
    **options,
):
    """
    Validates the app.

    For Native App projects (application / application package entities):
      Validates a deployed Snowflake Native App's setup script.

    For Snowflake App Runtime projects (snowflake-app entities):
      Bundles the local project and verifies that configured database/schema
      targets (when provided in ``snowflake.yml``) are accessible.
    """
    app_flow: AppFlow = options["app_flow"]
    if app_flow == AppFlow.SNOWFLAKE_APP:
        return snowflake_app_validate(options.get("entity_id") or None, target=target)

    _reject_snowflake_app_options("validate", **{"--target": target})

    cli_context = get_cli_context()
    ws = WorkspaceManager(
        project_definition=cli_context.project_definition,
        project_root=cli_context.project_root,
    )
    package_id = options["package_entity_id"]
    package = ws.get_entity(package_id)
    if cli_context.output_format.is_json:
        return ObjectResult(
            package.get_validation_result(
                action_ctx=ws.action_ctx,
                use_scratch_stage=True,
                interactive=False,
                force=True,
            )
        )

    ws.perform_action(
        package_id,
        EntityActions.VALIDATE,
        interactive=False,
        force=True,
    )
    return MessageResult("Snowflake Native App validation succeeded.")


class RecordType(Enum):
    LOG = "log"
    SPAN = "span"
    SPAN_EVENT = "span_event"


class EventType(Enum):
    """Accepted ``--type`` values across both app flows.

    The option is shared between Native App (``log``/``span``/``span_event``)
    and Snowflake App Runtime (``log``/``metric``/``lifecycle``). Declaring the
    union here lets Click reject genuinely unknown values (e.g. ``foo``) at
    parse time, while each flow rejects the values that don't apply to it.
    """

    LOG = "log"
    SPAN = "span"
    SPAN_EVENT = "span_event"
    METRIC = "metric"
    LIFECYCLE = "lifecycle"


# The default number of lines to print before streaming when running
# snow app events --follow
DEFAULT_EVENT_FOLLOW_LAST = 20


@app.command("events", requires_connection=True, rich_help_panel=COMMON_PANEL)
@with_project_definition()
@with_app_flow_routing(app_required=True)
def app_events(
    since: str = typer.Option(
        default="",
        help=(
            "Fetch events newer than this time. "
            "Native App: a time ago in Snowflake interval syntax. "
            "Snowflake App Runtime: relative shorthand (30m, 6h, 2d) or an "
            "absolute UTC timestamp (e.g. '2026-07-16 18:00:00'). Supplying "
            "a window switches logs to the historical event table."
        ),
    ),
    until: str = typer.Option(
        default="",
        help=(
            "Fetch events older than this time. "
            "Native App: a time ago in Snowflake interval syntax. "
            "Snowflake App Runtime: relative shorthand (30m, 6h, 2d) or an "
            "absolute UTC timestamp (e.g. '2026-07-16 23:59:59')."
        ),
    ),
    record_types: Annotated[
        List[EventType], typer.Option(case_sensitive=False)
    ] = typer.Option(
        [],
        "--type",
        help=(
            "Restrict results to specific record type(s). "
            "Native App: one or more of log, span, span_event (repeatable). "
            "Snowflake App Runtime: which telemetry stream to return — "
            "log (default), metric, or lifecycle."
        ),
    ),
    scopes: Annotated[list[str], typer.Option()] = typer.Option(
        [],
        "--scope",
        help="(Native App only) Restrict results to a specific scope name. Can be specified multiple times.",
    ),
    consumer_org: str = typer.Option(
        default="", help="(Native App only) The name of the consumer organization."
    ),
    consumer_account: str = typer.Option(
        default="",
        help="(Native App only) The name of the consumer account in the organization.",
    ),
    consumer_app_hash: str = typer.Option(
        default="",
        help="(Native App only) The SHA-1 hash of the consumer application name",
    ),
    first: int = typer.Option(
        default=-1,
        show_default=False,
        help="(Native App only) Fetch only the first N events. Cannot be used with --last.",
    ),
    last: int = typer.Option(
        default=_EVENTS_LAST_UNSET,
        show_default=False,
        help=(
            "Maximum number of events to fetch. "
            "Native App: cannot be used with --first. "
            "Snowflake App Runtime: maximum records to return, newest first. "
            "Sizes the live log tail (capped at 100KB); for metric, lifecycle, "
            "and windowed log streams a value above the server's inline "
            "record cap transparently pages the event table past it."
        ),
    ),
    follow: bool = typer.Option(
        False,
        "--follow",
        "-f",
        help=(
            f"(Native App only) Continue polling for events. Implies --last {DEFAULT_EVENT_FOLLOW_LAST} "
            f"unless overridden or the --since flag is used."
        ),
    ),
    follow_interval: Optional[int] = typer.Option(
        None,
        show_default=False,
        help=(
            "(Native App only) Polling interval in seconds when using the "
            f"--follow flag. Default: {_DEFAULT_FOLLOW_INTERVAL_SECONDS}."
        ),
    ),
    metric: Optional[str] = typer.Option(
        None,
        "--metric",
        show_default=False,
        help=(
            "(Snowflake App Runtime only) With --type metric, return only this "
            "metric subset: cpu, memory, or network. Omit to return all metrics."
        ),
    ),
    raw: bool = typer.Option(
        False,
        "--raw",
        help=(
            "(Snowflake App Runtime only) With --type metric, emit raw metric "
            "values (bytes, cores) instead of human-readable conversions."
        ),
    ),
    instance: Optional[int] = typer.Option(
        None,
        "--instance",
        show_default=False,
        help=(
            "(Snowflake App Runtime only) Zero-based index of the service instance "
            "to retrieve logs from. Only valid with --type log and no --since/--until. "
            "Defaults to instance 0."
        ),
    ),
    target: Optional[str] = _snowflake_app_target_option("query events for"),
    **options,
):
    """
    Fetches recent event / log output from the app.

    For Native App projects (application / application package entities):
      Fetches events for the app from the event table configured in Snowflake.

      By default this fetches events generated by an app installed in the
      current connection's account. To fetch events generated by an app
      installed in a consumer account, use ``--consumer-org`` and
      ``--consumer-account``. This requires event sharing to be set up:
      https://docs.snowflake.com/en/developer-guide/native-apps/setting-up-logging-and-events

    For Snowflake App Runtime projects (snowflake-app entities):
      Returns one of three observability streams for the application service,
      selected with --type:

        - log (default): live container log tail, sized with --last (defaults to
          the server default when not provided, capped at 100KB). Supplying
          --since / --until switches to
          historical logs read from the service's event table (works over
          history and after suspend, with a short ingestion lag).
        - metric: CPU / memory / network telemetry from the event table. Narrow
          with --metric cpu|memory|network and use --raw for unconverted values.
        - lifecycle: service / container status changes from the event table.

      --since / --until accept relative shorthand (30m, 6h, 2d) or an absolute
      UTC timestamp. metric and lifecycle are always historical and default to
      the last hour when no window is given.
    """
    app_flow: AppFlow = options["app_flow"]
    if app_flow == AppFlow.SNOWFLAKE_APP:
        _reject_native_app_options(
            "events",
            **{
                "--scope": scopes if scopes else None,
                "--consumer-org": consumer_org or None,
                "--consumer-account": consumer_account or None,
                "--consumer-app-hash": consumer_app_hash or None,
                "--first": first if first >= 0 else None,
                "--follow": True if follow else None,
                "--follow-interval": follow_interval,
            },
        )
        if len(record_types) > 1:
            raise IncompatibleParametersError(["--type", "--type"])
        effective_last = last if last != _EVENTS_LAST_UNSET else None
        return snowflake_app_events(
            options.get("entity_id") or None,
            effective_last,
            event_type=record_types[0].value if record_types else None,
            since=since or None,
            until=until or None,
            metric=metric or None,
            raw=raw,
            target=target,
            instance=instance,
        )

    _reject_snowflake_app_options(
        "events",
        **{
            "--metric": metric or None,
            "--raw": True if raw else None,
            "--target": target,
            "--instance": instance,
        },
    )

    # The Native App flow already treats -1 as "not set", which is exactly
    # the value of _EVENTS_LAST_UNSET, so forward the CLI value unchanged.
    native_last = last

    if first >= 0 and native_last >= 0:
        raise IncompatibleParametersError(["--first", "--last"])

    if (consumer_org and not consumer_account) or (
        consumer_account and not consumer_org
    ):
        raise UnmetParametersError(["--consumer-org", "--consumer-account"])

    if follow:
        if until:
            raise IncompatibleParametersError(["--follow", "--until"])
        if first >= 0:
            raise IncompatibleParametersError(["--follow", "--first"])

    cli_context = get_cli_context()
    ws = WorkspaceManager(
        project_definition=cli_context.project_definition,
        project_root=cli_context.project_root,
    )
    app_id = options["app_entity_id"]

    record_type_names = []
    for record_type in record_types:
        try:
            record_type_names.append(RecordType(record_type.value).name)
        except ValueError:
            valid = ", ".join(rt.value for rt in RecordType)
            raise ClickException(
                f"'--type {record_type.value}' is not supported for Native App "
                f"projects. Valid values are: {valid}."
            )

    if follow and native_last == -1 and not since:
        # If we don't have a value for --last or --since, assume a value
        # for --last so we at least print something before starting the stream
        native_last = DEFAULT_EVENT_FOLLOW_LAST
    effective_follow_interval = (
        follow_interval
        if follow_interval is not None
        else _DEFAULT_FOLLOW_INTERVAL_SECONDS
    )
    stream: Iterable[CommandResult] = (
        EventResult(event)
        for event in ws.perform_action(
            app_id,
            EntityActions.EVENTS,
            since=since,
            until=until,
            record_types=record_type_names,
            scopes=scopes,
            consumer_org=consumer_org,
            consumer_account=consumer_account,
            consumer_app_hash=consumer_app_hash,
            first=first,
            last=native_last,
            follow=follow,
            interval_seconds=effective_follow_interval,
        )
    )
    if follow:
        # Append a newline at the end to make the CLI output clean when we hit Ctrl-C
        stream = itertools.chain(stream, [MessageResult("")])

    # Cast the stream to a Generator since that's what StreamResult wants
    return StreamResult(cast(Generator[CommandResult, None, None], stream))


class EventResult(ObjectResult, MessageResult):
    """ObjectResult that renders as a custom string when not printed as JSON."""

    @property
    def message(self):
        e = self._element
        return f"{e['TIMESTAMP']} {e['VALUE']}"

    @property
    def result(self):
        return self._element


@app.command(
    "publish",
    requires_connection=True,
    rich_help_panel=NATIVE_APP_PANEL,
    docs=CommandDocs(
        related=(
            link("/developer-guide/snowflake-cli/index"),
            link("/developer-guide/snowflake-cli/native-apps/overview"),
            link(
                "/developer-guide/snowflake-cli/command-reference/native-apps-commands/overview"
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/overview",
                "Snowflake CLI command reference",
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/native-apps-commands/version/app-version-create"
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/native-apps-commands/release-channel/overview"
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/native-apps-commands/release-directive/overview"
            ),
            link("/developer-guide/snowflake-cli/native-apps/publish-app"),
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow app publish"),
                " command lets you add ",
                ref("native-app"),
                " versions to a release channel and then sets the selected release directive to use the provided version and patch.",
            ),
            plain_text(
                "For more information on release channels and release directives, see ",
                link("/developer-guide/snowflake-cli/native-apps/publish-app"),
                ".",
            ),
            note(
                "The release channels feature might not be available in all regions. Please contact Snowflake Support for more information.\n\nIf the release channel feature is not available, you can ignore the ",
                code("--channel"),
                " parameter of this command.",
            ),
            plain_text(
                "This command adds the specified version to the release channel. If the release channel has reached its maximum number of versions, the oldest version not referenced by any release directive is removed from the release channel.\nAfter the version is added to the release channel, the release directive within the release channel is updated to use the provided version and patch."
            ),
            plain_text(
                "If release channels are not enabled for the application package, only the release directive is updated to use the provided version and patch.\nWhen a release channel is not provided, or when using the default release channel, you can use the same commands whether release channels are enabled or not."
            ),
            plain_text(
                "This command assumes that the version and patch already exist in the application package. If the version and patch do not exist, the command fails."
            ),
            plain_text(
                "To create a new version or patch when using this command, use the ",
                code("--create-version"),
                " option. By using this option, you can use options like ",
                code("--from-stage"),
                " or ",
                code("--label"),
                ". For more information, also see the ",
                link(
                    "/developer-guide/snowflake-cli/command-reference/native-apps-commands/version/app-version-create",
                    "snow app version create",
                ),
                " command.",
            ),
            plain_text(
                "The rules for creating a new version are the same rules as for the ",
                link(
                    "/developer-guide/snowflake-cli/command-reference/native-apps-commands/version/app-version-create",
                    "snow app version create",
                ),
                " command. In other words, ",
                ref("sf-cli"),
                " uses the same fallback logic to the manifest file if the version field is missing.",
            ),
        ),
        examples=(
            Example(
                description=plain_text(
                    "Publish version v1 and patch 2 to the default release directive of the default release channel or to the default release directive in the package. In this example, release channels are not enabled:"
                ),
                command="snow app publish --version v1 --patch 2",
            ),
            Example(
                description=plain_text(
                    "Publish version v1 and patch 2 to the ",
                    code("customers_group_1"),
                    " release directive of the ALPHA release channel:",
                ),
                command="snow app publish --version v1 --patch 2 --channel ALPHA --directive customers_group_1",
            ),
            Example(
                description=plain_text(
                    "Publish version v1 and patch 2 to the default release directive of the QA release channel:"
                ),
                command="snow app publish --version v1 --patch 2 --channel QA",
            ),
            Example(
                description=plain_text(
                    "Create a new version and publish it to the custom ",
                    code("early_adopters"),
                    " release directive of the default release channel:",
                ),
                command="snow app publish --version v2 --create-version --directive early_adopters",
            ),
            Example(
                description=plain_text(
                    "Add a patch to an existing version and publish it to the default release directive of the default release channel. You must use ",
                    code("--create-version"),
                    " and either provide the patch number or omit it to use the next available patch number:",
                ),
                command="snow app publish --version v2 --create-version",
            ),
            Example(
                description=plain_text(
                    "Create a new patch from the content of the stage without syncing files to the stage first, and publish it to the default release directive of the default release channel:"
                ),
                command="snow app publish --version v2 --patch 11 --create-version --from-stage",
            ),
        ),
    ),
)
@with_project_definition()
@native_app_only("publish")
@force_project_definition_v2()
def app_publish(
    version: Optional[str] = typer.Option(
        default=None,
        show_default=False,
        help="The version to publish to the provided release channel and release directive. Version is required to exist unless `--create-version` flag is used.",
    ),
    patch: Optional[int] = typer.Option(
        default=None,
        show_default=False,
        help="The patch number under the given version. This will be used when setting the release directive. Patch is required to exist unless `--create-version` flag is used.",
    ),
    channel: Optional[str] = typer.Option(
        "DEFAULT",
        help="The name of the release channel to publish to. If not provided, the default release channel is used.",
    ),
    directive: Optional[str] = typer.Option(
        "DEFAULT",
        help="The name of the release directive to update with the specified version and patch. If not provided, the default release directive is used.",
    ),
    interactive: bool = InteractiveOption,
    force: Optional[bool] = ForceOption,
    create_version: bool = typer.Option(
        False,
        "--create-version",
        help="Create a new version or patch based on the provided `--version` and `--patch` values. Fallback to the manifest values if not provided.",
        is_flag=True,
    ),
    from_stage: bool = typer.Option(
        False,
        "--from-stage",
        help="When enabled, the Snowflake CLI creates a version from the current application package stage without syncing to the stage first. Can only be used with `--create-version` flag.",
        is_flag=True,
    ),
    label: Optional[str] = typer.Option(
        None,
        "--label",
        help="A label for the version that is displayed to consumers. Can only be used with `--create-version` flag.",
    ),
    **options,
) -> CommandResult:
    """
    (Native App only) Adds the version to the release channel and updates the release directive with the new version and patch.
    """
    cli_context = get_cli_context()
    ws = WorkspaceManager(
        project_definition=cli_context.project_definition,
        project_root=cli_context.project_root,
    )
    package_id = options["package_entity_id"]
    version_info: VersionInfo = ws.perform_action(
        package_id,
        EntityActions.PUBLISH,
        version=version,
        patch=patch,
        release_channel=channel,
        release_directive=directive,
        interactive=interactive,
        force=force,
        create_version=create_version,
        from_stage=from_stage,
        label=label,
    )
    return MessageResult(
        f"Version {version_info.version_name} and patch {version_info.patch_number} published to release directive {directive} of release channel {channel}."
    )
