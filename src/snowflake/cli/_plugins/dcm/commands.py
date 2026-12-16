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
import logging
from typing import List, Optional, Tuple

import typer
from snowflake.cli._plugins.connection.util import get_account_identifier
from snowflake.cli._plugins.dcm.env import resolve_declared_env_vars
from snowflake.cli._plugins.dcm.exceptions import (
    InvalidManifestError,
    ManifestConfigurationError,
    ManifestNotFoundError,
)
from snowflake.cli._plugins.dcm.glyphs import warning_mark
from snowflake.cli._plugins.dcm.manager import DCMProjectManager
from snowflake.cli._plugins.dcm.models import (
    DCMAsset,
    DCMManifest,
    DCMTarget,
    TargetContext,
)
from snowflake.cli._plugins.dcm.multistep_progress import (
    MultiStepProgress,
    StepDefinition,
    progress_session,
)
from snowflake.cli._plugins.dcm.progress import (
    ANALYZE,
    COMPILE,
    DEPLOY,
    EXPECTATIONS,
    PLAN,
    POST_HOOK,
    PREVIEW,
    PURGE,
    REFRESH,
    RENDER,
    TEST,
    UPLOAD,
    ServerPoll,
)
from snowflake.cli._plugins.dcm.reporters import (
    AnalyzeReporter,
    PlanReporter,
    RefreshReporter,
    Reporter,
    TestReporter,
    UnitTestReporter,
)
from snowflake.cli._plugins.dcm.utils import (
    RAW_ANALYZE_COMMAND_NAME,
    command_artifacts,
    mock_dcm_response,
    output_stage,
)
from snowflake.cli._plugins.object.command_aliases import add_object_command_aliases
from snowflake.cli._plugins.object.commands import scope_option
from snowflake.cli._plugins.object.manager import ObjectManager
from snowflake.cli.api.cli_global_context import get_cli_context
from snowflake.cli.api.commands.command_docs import (
    PUBLIC_PREVIEW,
    CommandDocs,
    Example,
    RelatedLink,
    bullet,
    bullet_list,
    code,
    link,
    note,
    plain_text,
    ref,
)
from snowflake.cli.api.commands.flags import (
    ForceOption,
    IdentifierType,
    IfExistsOption,
    IfNotExistsOption,
    InteractiveOption,
    LocalDirectoryType,
    LocalFileType,
    OverrideableOption,
    identifier_argument,
    like_option,
)
from snowflake.cli.api.commands.snow_typer import SnowTyperFactory
from snowflake.cli.api.console.console import cli_console
from snowflake.cli.api.constants import (
    ObjectType,
)
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.cli.api.identifiers import FQN, AccountIdentifier
from snowflake.cli.api.output.formats import OutputFormat
from snowflake.cli.api.output.types import (
    CollectionResult,
    CommandResult,
    EmptyResult,
    MessageResult,
    QueryResult,
    RespectingColumnTypesRowMapper,
)
from snowflake.cli.api.project.util import same_identifiers
from snowflake.cli.api.sanitizers import sanitize_for_terminal
from snowflake.cli.api.secure_path import SecurePath
from snowflake.cli.api.sql_execution import SqlExecutor
from snowflake.connector.cursor import SnowflakeCursor

log = logging.getLogger(__name__)

app = SnowTyperFactory(
    name="dcm",
    help="Manages DCM Projects in Snowflake.",
)

dcm_identifier = identifier_argument(sf_object="DCM Project", example="MY_PROJECT")


def _from_option_callback(value: Optional[SecurePath]) -> SecurePath:
    """Handles None default by returning cwd."""
    return value if value is not None else SecurePath.cwd()


from_option = typer.Option(
    None,
    "--from",
    help="Local directory path containing DCM project files. Omit to use current directory.",
    show_default=False,
    click_type=LocalDirectoryType(),
    callback=_from_option_callback,
)

alias_option = typer.Option(
    None,
    "--alias",
    help="Alias for the deployment.",
    show_default=False,
)

terse_option = typer.Option(
    False,
    "--terse",
    help="Returns only a subset of output columns.",
    show_default=False,
)

limit_option = typer.Option(
    None,
    "--limit",
    help="Limits the maximum number of rows returned.",
    show_default=False,
)

target_option = typer.Option(
    None,
    "--target",
    help="Target profile from `manifest.yml` to use. Uses `default_target` if not specified.",
    show_default=False,
)

save_output_option = typer.Option(
    False,
    "--save-output",
    help="Save command response and artifacts to local 'out/' directory.",
)

variables_flag = OverrideableOption(
    None,
    "--variable",
    "-D",
    help='Variables for the execution context; for example: `-D "<key>=<value>"`.',
    show_default=False,
)

_ENV_VARS_SUPPLY_VALUES_HREF = (
    "/user-guide/dcm-projects/dcm-projects-supported-entities"
    "#label-dcm-projects-env-vars-supply-values"
)


env_file_option = OverrideableOption(
    None,
    "--env-file",
    "-e",
    help="Path to a `KEY=VALUE` file that supplies values for the environment "
    "variables and secrets declared in the project manifest. For a name that's "
    "also set in the shell environment, the shell value takes precedence. For "
    f"more information, see [Supply values]({_ENV_VARS_SUPPLY_VALUES_HREF}).",
    show_default=False,
    click_type=LocalFileType(),
    hidden=not FeatureFlag.ENABLE_DCM_PROJECT_ENV_VARS.is_enabled(),
)


scripts_option = typer.Option(
    None,
    "--script",
    help="Name of a specific test script to run, as it appears under "
    "sources/tests (without the .sql extension). Matched case-sensitively, "
    "exactly as written. Repeat the flag to run multiple, in the order "
    "given. Use --all-scripts instead to run every discovered test script; "
    "the two flags cannot be combined.",
    show_default=False,
    hidden=not FeatureFlag.ENABLE_DCM_UNIT_TEST_FEATURES.is_enabled(),
)

all_scripts_option = typer.Option(
    False,
    "--all-scripts",
    help="Deploys the DCM project to a fresh, isolated environment and runs "
    "all discovered test scripts against it. The live project and its "
    "deployed objects are never touched. Cannot be combined with --script.",
    hidden=not FeatureFlag.ENABLE_DCM_UNIT_TEST_FEATURES.is_enabled(),
)

expectations_option = typer.Option(
    False,
    "--expectations",
    help="Checks expectations defined in the DCM project against its "
    "already-deployed objects. This is the default when neither --script "
    "nor --all-scripts is given, and may be combined with either to also "
    "run this check.",
)


optional_dcm_identifier = typer.Argument(
    None,
    help="""
        Identifier of DCM Project. Example: MY_DB.MY_SCHEMA.MY_PROJECT.
        Supports fully qualified (recommended) or simple names.
        If unqualified, it defaults to the connection's database and schema.
        Optional if `--target` or `default_target` is defined in the manifest.
    """,
    show_default=False,
    click_type=IdentifierType(),
)


def _deployment_name_callback(value: Optional[str]) -> Optional[str]:
    if value is not None and not value.strip():
        raise typer.BadParameter(
            "Deployment name or alias cannot be blank.", param_hint="--deployment"
        )
    return value


deployment_option = OverrideableOption(
    None,
    "--deployment",
    help="Name or alias of the deployment. For names containing '$', use single quotes to prevent shell expansion (e.g., 'DEPLOYMENT$1'). If both the deployment name and the alias match two different deployments, the deployment name match has higher precedence.",
    show_default=False,
    callback=_deployment_name_callback,
)

_DCM_RELATED = (
    RelatedLink(href="/developer-guide/snowflake-cli/index"),
    RelatedLink(href="/developer-guide/snowflake-cli/data-pipelines/dcm-projects"),
    RelatedLink(
        href="/developer-guide/snowflake-cli/command-reference/dcm-commands/overview"
    ),
    RelatedLink(href="/user-guide/dcm-projects/dcm-projects-overview"),
)


def _dcm_related(*hrefs: str):
    return (*_DCM_RELATED, *(RelatedLink(href=href) for href in hrefs))


_ACCOUNT_GUIDANCE = "The current session account is required to match the manifest target's account_identifier."
_ROLE_GUIDANCE = (
    "The current session role is required to match the manifest target's project_owner."
)


def _warn_cannot_validate(thing_name: str, reason: str, guidance: str) -> None:
    cli_console.warning(
        f"{warning_mark()}  Cannot validate target's {thing_name}: {reason}. {guidance}"
    )


def _check_account_identifier(target: DCMTarget) -> None:
    if not target.account_identifier:
        _warn_cannot_validate(
            "account identifier",
            "account_identifier is not specified in the manifest target",
            _ACCOUNT_GUIDANCE,
        )
        return

    try:
        current_account = get_account_identifier(get_cli_context().connection)
    except Exception as e:
        _warn_cannot_validate(
            "account identifier",
            f"current account could not be determined: {e}",
            _ACCOUNT_GUIDANCE,
        )
        return

    if current_account != AccountIdentifier.from_string(target.account_identifier):
        cli_console.warning(
            f"{warning_mark()}  Account mismatch: manifest target specifies account_identifier "
            f"'{sanitize_for_terminal(target.account_identifier)}', "
            f"but the current session account is '{sanitize_for_terminal(str(current_account))}'."
        )


def _check_project_owner(target: DCMTarget) -> None:
    if not target.project_owner:
        _warn_cannot_validate(
            "project owner",
            "project_owner is not specified in the manifest target",
            _ROLE_GUIDANCE,
        )
        return

    try:
        current_role = SqlExecutor().current_role()
    except Exception as e:
        _warn_cannot_validate(
            "project owner",
            f"current role could not be determined: {e}",
            _ROLE_GUIDANCE,
        )
        return

    if not current_role:
        _warn_cannot_validate(
            "project owner",
            "current role could not be determined",
            _ROLE_GUIDANCE,
        )
        return

    if not same_identifiers(current_role, target.project_owner):
        cli_console.warning(
            f"{warning_mark()}  Role mismatch: manifest target specifies project_owner "
            f"'{sanitize_for_terminal(target.project_owner)}', "
            f"but the current session role is '{sanitize_for_terminal(current_role)}'."
        )


def _resolve_target_context(
    identifier: Optional[FQN],
    target: Optional[str],
    source_path: SecurePath,
    validate_owner: bool = False,
) -> TargetContext:
    """
    Resolve project identifier and configuration from manifest target.

    - If identifier is provided, it takes precedence over target's project_name
    - Configuration is always resolved from target

    Raises:
        CliError: When manifest is invalid or misconfigured
    """
    log.info(
        "Resolving DCM target context (has_identifier=%s, target=%s, source_path=%s).",
        bool(identifier),
        target,
        source_path,
    )
    try:
        manifest = DCMManifest.load(source_path)
        effective_target = manifest.get_effective_target(target)
    except (InvalidManifestError, ManifestConfigurationError) as e:
        log.info("Failed to resolve DCM manifest context: %s.", e)
        raise CliError(str(e))

    project_id = (
        identifier if identifier else FQN.from_string(effective_target.project_name)
    )
    log.info(
        "Resolved DCM target context (project_identifier=%s, has_configuration=%s).",
        project_id,
        bool(effective_target.templating_config),
    )
    _check_account_identifier(effective_target)
    if validate_owner:
        _check_project_owner(effective_target)
    return TargetContext(
        project_identifier=project_id,
        configuration=effective_target.templating_config,
        declared_variable_names=manifest.templating.declared_variable_names,
        assets=list(manifest.assets.values()),
        # The server reports POST_HOOK only when its own gates are on; without
        # this flag the CLI would wait on a step that never arrives.
        run_post_hooks=FeatureFlag.ENABLE_DCM_POST_HOOKS.is_enabled()
        and manifest.run_post_hooks,
    )


def _resolve_context_with_required_manifest(
    from_location: SecurePath,
    identifier: FQN | None,
    target: str | None,
    validate_owner: bool = False,
) -> TargetContext:
    try:
        context = _resolve_target_context(
            identifier, target, from_location, validate_owner=validate_owner
        )
    except ManifestNotFoundError as e:
        raise CliError(str(e))
    return context


def _resolve_context_with_optional_manifest(
    from_location: SecurePath,
    identifier: FQN | None,
    target: str | None,
    validate_owner: bool = False,
) -> TargetContext:
    try:
        context = _resolve_target_context(
            identifier, target, from_location, validate_owner=validate_owner
        )
    except ManifestNotFoundError:
        if not identifier:
            raise CliError(
                "No manifest.yml found. Please provide a project identifier or create a manifest.yml file."
            )
        if target:
            raise CliError(
                f"Cannot use --target '{target}' without a valid manifest.yml."
            )
        context = TargetContext(project_identifier=identifier)
    return context


add_object_command_aliases(
    app=app,
    object_type=ObjectType.DCM_PROJECT,
    name_argument=dcm_identifier,
    like_option=like_option(
        help_example='`list --like "my%"` lists all DCM Projects that begin with "my"'
    ),
    scope_option=scope_option(help_example="`list --in database my_db`"),
    ommit_commands=["create", "drop", "describe"],
    terse_option=terse_option,
    limit_option=limit_option,
    list_docs=CommandDocs(
        related=_dcm_related(),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm list"),
                " command lists all available ",
                ref("dcm-object"),
                " objects.",
            ),
        ),
        examples=(
            Example(
                command="snow dcm list",
                description=plain_text(
                    "List all available ",
                    ref("dcm-object"),
                    " objects:",
                ),
            ),
            Example(
                command='snow dcm list --like "MY_PROJECT%"',
                description=plain_text(
                    "List ",
                    ref("dcm-object"),
                    " objects whose names match a pattern:",
                ),
            ),
            Example(
                command="snow dcm list --in database MY_DB",
                description=plain_text(
                    "List ",
                    ref("dcm-object"),
                    " objects in a specific database:",
                ),
            ),
        ),
    ),
)


def _upload_step(
    progress: MultiStepProgress,
    manager: DCMProjectManager,
    project_id: FQN,
    from_location: SecurePath,
    assets: List[DCMAsset],
) -> str:
    return progress.run_step(
        UPLOAD.key,
        lambda step: manager.sync_local_files(
            project_identifier=project_id,
            source_directory=str(from_location.path),
            progress=step,
            assets=assets,
        ),
    )


def _server_steps(steps: List[StepDefinition], skip_plan: bool) -> List[StepDefinition]:
    if skip_plan:
        return [step for step in steps if step != PLAN]
    return steps


def _run_server_poll(
    manager: DCMProjectManager,
    progress: MultiStepProgress,
    server_steps: List[StepDefinition],
    sfqid: str,
) -> SnowflakeCursor:
    return ServerPoll(manager.connection, progress, server_steps, sfqid).run()


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_dcm_related(
            "/user-guide/dcm-projects/dcm-projects-use" "#label-dcm-projects-deploy",
            _ENV_VARS_SUPPLY_VALUES_HREF,
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm deploy"),
                " command deploys local project changes to Snowflake by creating, "
                "altering, or dropping objects to match definition files.",
            ),
            plain_text(
                "When you deploy a ",
                ref("dcm-object"),
                ", the following actions are performed:",
            ),
            bullet_list(
                bullet(
                    "Objects that are defined but don't exist yet are created.",
                ),
                bullet(
                    "Objects that already exist but differ from the current "
                    "definition are altered.",
                ),
                bullet(
                    "Objects that already exist and there are no differences "
                    "between their state and definition stay unchanged.",
                ),
                bullet(
                    "Objects that already exist but are no longer defined are "
                    "dropped.",
                ),
                bullet(
                    "Objects that existed before, and their definitions were "
                    "recently added into ",
                    ref("dcm-object"),
                    ", are added to objects managed by this ",
                    ref("dcm-object"),
                    ".",
                ),
            ),
            note(
                "This command automatically uploads local source SQL files to a "
                "temporary stage in Snowflake so their content impacts the final "
                "result of the operation."
            ),
            plain_text(
                "Use the ",
                code("--save-output"),
                " option to save the deployment results to a local ",
                code("out/deploy.json"),
                " file.",
            ),
            plain_text(
                "For more information about the deployment process, see ",
                link("#label-dcm-projects-deploy", "Deploying DCM projects"),
                ".",
            ),
        ),
        examples=(
            Example(
                command="snow dcm deploy",
                description=plain_text(
                    "Deploy a ",
                    ref("dcm-object"),
                    " object with the default options, where the project name is "
                    "specified in the target identified by the ",
                    code("default_target"),
                    " property in the manifest:",
                ),
            ),
            Example(
                command="snow dcm deploy --target DEV",
                description=plain_text(
                    "Deploy a ",
                    ref("dcm-object"),
                    " object where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest:",
                ),
            ),
            Example(
                command="snow dcm deploy MY_DB.MY_SCHEMA.MY_PROJECT",
                description=plain_text(
                    "Deploy a ",
                    ref("dcm-object"),
                    " object with an explicit fully qualified name:",
                ),
            ),
            Example(
                command=(
                    "snow dcm deploy --target DEV --variable \"db_name='jdoe'\" "
                    "--alias 'v3'"
                ),
                description=plain_text(
                    "Deploy a ",
                    ref("dcm-object"),
                    " project where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest, specify the value for the ",
                    code("db_name"),
                    " variable, and set the deployment alias to ",
                    code("v3"),
                    ":",
                ),
            ),
            Example(
                command="snow dcm deploy --from /path/to/project --save-output",
                description=plain_text(
                    "Deploy a ",
                    ref("dcm-object"),
                    " object from a specific directory and save output:",
                ),
            ),
        ),
    ),
)
def deploy(
    identifier: Optional[FQN] = optional_dcm_identifier,
    from_location: SecurePath = from_option,
    variables: Optional[List[str]] = variables_flag(
        mutually_exclusive=["deployment"], default=[]
    ),
    alias: Optional[str] = alias_option,
    target: Optional[str] = target_option,
    save_output: bool = save_output_option,
    env_file: Optional[SecurePath] = env_file_option(mutually_exclusive=["deployment"]),
    deployment: Optional[str] = deployment_option(
        mutually_exclusive=["variables", "env_file"]
    ),
    skip_plan: bool = typer.Option(
        False,
        "--skip-plan",
        help="Skips planning step.",
        hidden=True,
    ),
    **options,
):
    """
    Deploys local project changes to Snowflake by creating, altering, or dropping objects to match your definition files.
    """
    metrics = get_cli_context().metrics
    with command_artifacts(save_output):
        with metrics.span("cmd.dcm.deploy.resolve"):
            context = _resolve_context_with_required_manifest(
                from_location, identifier, target
            )
            project_id = context.project_identifier
            env_vars = resolve_declared_env_vars(
                context.declared_variable_names, env_file
            )

        deploy_phases = [RENDER, COMPILE, PLAN, DEPLOY]
        if context.run_post_hooks:
            deploy_phases.append(POST_HOOK)
        server_steps = _server_steps(deploy_phases, skip_plan)
        client_steps = [] if deployment else [UPLOAD]
        progress = MultiStepProgress(client_steps + server_steps)
        with progress_session(progress):
            if skip_plan:
                cli_console.warning("Skipping planning step")

            manager = DCMProjectManager()
            if deployment is None:
                with metrics.span("cmd.dcm.deploy.upload"):
                    effective_stage = _upload_step(
                        progress,
                        manager,
                        project_id,
                        from_location,
                        assets=context.assets,
                    )
            else:
                effective_stage = None

            with metrics.span("cmd.dcm.deploy.process"):
                sfqid = manager.deploy_async(
                    project_identifier=project_id,
                    configuration=context.configuration,
                    from_stage=effective_stage,
                    variables=variables,
                    alias=alias,
                    skip_plan=skip_plan,
                    env_vars=env_vars,
                    deployment_name=deployment,
                )
            with metrics.span("cmd.dcm.deploy.wait"):
                result = _run_server_poll(manager, progress, server_steps, sfqid)

        with metrics.span("cmd.dcm.deploy.fetch"):
            reporter = PlanReporter(
                save_output=save_output,
                command_name="deploy",
            )
            return reporter.process(result)


_PURGE_CONFIRM_COMMAND = "PURGE"
_PURGE_CANCEL_COMMAND = "CANCEL"


def _confirm_purge(project_id: FQN) -> None:
    cli_console.warning(
        f"{warning_mark()}  DANGER: This operation will DROP ALL objects managed by DCM Project {project_id}  {warning_mark()}"
    )
    expected_identifier = str(project_id)
    while True:
        user_input = typer.prompt(
            f"Type 'purge {expected_identifier}' to confirm or 'cancel' to abort",
            show_default=False,
        )
        parts = user_input.strip().split(maxsplit=1)
        if not parts:
            continue

        command = parts[0].upper()

        if command == _PURGE_CANCEL_COMMAND:
            raise typer.Abort()

        if command == _PURGE_CONFIRM_COMMAND and len(parts) == 2:
            if parts[1].upper() == expected_identifier.upper():
                return
            cli_console.message(
                f"  Project identifier mismatch. Expected: {expected_identifier}, provided: {parts[1]}"
            )


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_dcm_related(),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm purge"),
                " command drops every Snowflake object managed by the specified ",
                ref("dcm-object"),
                " object, but does not drop the ",
                ref("dcm-object"),
                " object itself. The operation is recorded in the project's deployment "
                "history and prints the computed changeset on completion.",
            ),
            plain_text(
                "Use the ",
                code("--save-output"),
                " option to save the purge results to a local ",
                code("out/purge.json"),
                " file.",
            ),
            note(
                "The command prompts for confirmation before dropping managed objects. "
                "Use ",
                code("--force"),
                " to skip the prompt (for example, in CI/CD pipelines).",
            ),
        ),
        examples=(
            Example(
                command="snow dcm purge",
                description=plain_text(
                    "Purge a ",
                    ref("dcm-object"),
                    " object with the default options, where the project name is "
                    "specified in the target identified by the ",
                    code("default_target"),
                    " property in the manifest:",
                ),
            ),
            Example(
                command="snow dcm purge --target DEV",
                description=plain_text(
                    "Purge a ",
                    ref("dcm-object"),
                    " object where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest:",
                ),
            ),
            Example(
                command="snow dcm purge MY_DB.MY_SCHEMA.MY_PROJECT",
                description=plain_text(
                    "Purge a ",
                    ref("dcm-object"),
                    " object with an explicit fully qualified name:",
                ),
            ),
            Example(
                command="snow dcm purge --force",
                description=plain_text(
                    "Purge a ",
                    ref("dcm-object"),
                    " object without the confirmation prompt:",
                ),
            ),
            Example(
                command="snow dcm purge --save-output",
                description=plain_text(
                    "Purge a ",
                    ref("dcm-object"),
                    " object and save the output locally:",
                ),
            ),
        ),
    ),
)
def purge(
    identifier: Optional[FQN] = optional_dcm_identifier,
    alias: Optional[str] = alias_option,
    from_location: SecurePath = from_option,
    target: Optional[str] = target_option,
    save_output: bool = save_output_option,
    interactive: bool = InteractiveOption,
    force: Optional[bool] = ForceOption,
    skip_plan: bool = typer.Option(
        False,
        "--skip-plan",
        help="Skips planning step.",
        hidden=True,
    ),
    **options,
):
    """
    Drops all the objects managed by the DCM Project, but does not drop the project itself.
    """
    with command_artifacts(save_output):

        context = _resolve_context_with_optional_manifest(
            from_location, identifier, target
        )
        project_id = context.project_identifier

        if not force and not interactive:
            raise CliError(
                "Cannot purge the DCM project non-interactively without --force."
            )
        if not force:
            _confirm_purge(project_id)

        server_steps = _server_steps([PLAN, PURGE], skip_plan)
        progress = MultiStepProgress(server_steps)
        with progress_session(progress):
            if skip_plan:
                cli_console.warning("Skipping planning step")

            manager = DCMProjectManager()
            sfqid = manager.purge_async(
                project_identifier=project_id,
                alias=alias,
                skip_plan=skip_plan,
            )
            result = _run_server_poll(manager, progress, server_steps, sfqid)

        reporter = PlanReporter(
            save_output=save_output,
            command_name="purge",
        )
        return reporter.process(result)


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_dcm_related(
            "/user-guide/dcm-projects/dcm-projects-use#label-dcm-projects-plan",
            _ENV_VARS_SUPPLY_VALUES_HREF,
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm plan"),
                " command validates a ",
                ref("dcm-object"),
                " object and simulates what would happen if the ",
                code("deploy"),
                " command were executed, printing the computed changeset as a result. "
                "No Snowflake objects are created, altered, or dropped when you run "
                "this command.",
            ),
            note(
                "This command automatically uploads local source SQL files to a "
                "temporary stage in Snowflake so their content impacts the final "
                "result of the operation."
            ),
            plain_text(
                "Use the ",
                code("--save-output"),
                " option to save the plan results to a local ",
                code("out/plan.json"),
                " file.",
            ),
            plain_text(
                "Use ",
                code("--delta"),
                " during active development to get faster feedback on incremental "
                "changes. Because it skips unchanged definitions, it doesn't detect "
                "changes that happened outside of ",
                ref("dcm"),
                " on your account since the last deployment. Always run a full ",
                code("snow dcm plan"),
                " before deploying.",
            ),
        ),
        examples=(
            Example(
                command="snow dcm plan",
                description=plain_text(
                    "Plan a ",
                    ref("dcm-object"),
                    " object with the default options, where the project name is "
                    "specified in the target identified by the ",
                    code("default_target"),
                    " property in the manifest:",
                ),
            ),
            Example(
                command="snow dcm plan --target DEV",
                description=plain_text(
                    "Plan a ",
                    ref("dcm-object"),
                    " where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest:",
                ),
            ),
            Example(
                command="snow dcm plan MY_DB.MY_SCHEMA.MY_PROJECT",
                description=plain_text(
                    "Plan a ",
                    ref("dcm-object"),
                    " object with an explicit fully qualified name:",
                ),
            ),
            Example(
                command="snow dcm plan --target DEV --variable db_name=jdoe",
                description=plain_text(
                    "Plan a ",
                    ref("dcm-object"),
                    " using local files, where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest and set the value for the ",
                    code("db_name"),
                    " variable:",
                ),
            ),
            Example(
                command="snow dcm plan --save-output",
                description=plain_text(
                    "Plan a ",
                    ref("dcm-object"),
                    " object and save the plan output locally:",
                ),
            ),
            Example(
                command="snow dcm plan --delta",
                description=plain_text(
                    "Plan only the definitions that changed since the last deployment:",
                ),
            ),
        ),
    ),
)
@mock_dcm_response("plan")
def plan(
    identifier: Optional[FQN] = optional_dcm_identifier,
    from_location: SecurePath = from_option,
    variables: Optional[List[str]] = variables_flag(
        mutually_exclusive=["deployment"], default=[]
    ),
    target: Optional[str] = target_option,
    save_output: bool = save_output_option,
    env_file: Optional[SecurePath] = env_file_option(mutually_exclusive=["deployment"]),
    delta: bool = typer.Option(
        False,
        "--delta",
        help="Process only statements changed since the last `deploy`, plus statements potentially impacted by those changes.",
    ),
    deployment: Optional[str] = deployment_option(
        mutually_exclusive=["variables", "env_file"]
    ),
    **options,
):
    """
    Shows what objects would be created, altered, or dropped by the `deploy` command, without applying any changes.
    """
    metrics = get_cli_context().metrics
    with command_artifacts(save_output):
        with metrics.span("cmd.dcm.plan.resolve"):
            context = _resolve_context_with_required_manifest(
                from_location, identifier, target
            )
            project_id = context.project_identifier
            env_vars = resolve_declared_env_vars(
                context.declared_variable_names, env_file
            )

        server_steps = [RENDER, COMPILE, PLAN]
        client_steps = [] if deployment else [UPLOAD]
        progress = MultiStepProgress(client_steps + server_steps)
        with progress_session(progress):
            manager = DCMProjectManager()
            if deployment is None:
                with metrics.span("cmd.dcm.plan.upload"):
                    effective_stage = _upload_step(
                        progress,
                        manager,
                        project_id,
                        from_location,
                        assets=context.assets,
                    )
            else:
                effective_stage = None

            with output_stage(
                project_id, command_name="plan", save_output=save_output
            ) as output_path:
                with metrics.span("cmd.dcm.plan.process"):
                    sfqid = manager.plan_async(
                        project_identifier=project_id,
                        configuration=context.configuration,
                        from_stage=effective_stage,
                        variables=variables,
                        delta=delta,
                        output_path=output_path,
                        env_vars=env_vars,
                        deployment_name=deployment,
                    )
                with metrics.span("cmd.dcm.plan.wait"):
                    result = _run_server_poll(manager, progress, server_steps, sfqid)

        with metrics.span("cmd.dcm.plan.fetch"):
            reporter = PlanReporter(
                save_output=save_output,
                command_name="plan",
            )
            return reporter.process(result)


@app.command(requires_connection=True, hidden=True)
def raw_analyze(
    identifier: Optional[FQN] = optional_dcm_identifier,
    from_location: SecurePath = from_option,
    variables: Optional[List[str]] = variables_flag(),
    target: Optional[str] = target_option,
    save_output: bool = save_output_option,
    env_file: Optional[SecurePath] = env_file_option(),
    **options,
):
    """Analyzes a DCM Project."""
    with command_artifacts(save_output):

        context = _resolve_context_with_required_manifest(
            from_location, identifier, target
        )
        project_id = context.project_identifier
        env_vars = resolve_declared_env_vars(context.declared_variable_names, env_file)

        progress = MultiStepProgress([UPLOAD, ANALYZE])
        with progress_session(progress):
            manager = DCMProjectManager()
            effective_stage = _upload_step(
                progress, manager, project_id, from_location, assets=context.assets
            )
            with output_stage(
                project_id,
                command_name=RAW_ANALYZE_COMMAND_NAME,
                save_output=save_output,
            ) as output_path:
                result = progress.run_step(
                    ANALYZE.key,
                    lambda step: manager.raw_analyze(
                        project_identifier=project_id,
                        configuration=context.configuration,
                        from_stage=effective_stage,
                        variables=variables,
                        output_path=output_path,
                        env_vars=env_vars,
                    ),
                )

        reporter = AnalyzeReporter(save_output=save_output)
        return reporter.process(result)


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_dcm_related(
            "/user-guide/dcm-projects/dcm-projects-use"
            "#label-dcm-projects-create-object"
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm create"),
                " command creates a ",
                ref("dcm-object"),
                " object in Snowflake if one does not exist. The ",
                ref("dcm-object"),
                " object is created in the current session's database and schema, or in "
                "those specified with ",
                code("snow dcm"),
                " command options.",
            ),
        ),
        examples=(
            Example(
                command="snow dcm create",
                description=plain_text(
                    "Create a ",
                    ref("dcm-object"),
                    " object in Snowflake where the project name is specified in the ",
                    code("default_target"),
                    " property in the manifest:",
                ),
            ),
            Example(
                command="snow dcm create --target DEV",
                description=plain_text(
                    "Create a ",
                    ref("dcm-object"),
                    " object in Snowflake where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest:",
                ),
            ),
            Example(
                command="snow dcm create MY_DB.MY_SCHEMA.MY_PROJECT",
                description=plain_text(
                    "Create a ",
                    ref("dcm-object"),
                    " object with an explicit fully qualified name:",
                ),
            ),
            Example(
                command="snow dcm create --if-not-exists",
                description=plain_text(
                    "Create a ",
                    ref("dcm-object"),
                    " object in Snowflake only if it does not already exist:",
                ),
            ),
        ),
    ),
)
def create(
    identifier: Optional[FQN] = optional_dcm_identifier,
    if_not_exists: bool = IfNotExistsOption(
        help="Do nothing if the project already exists."
    ),
    from_location: SecurePath = from_option,
    target: Optional[str] = target_option,
    **options,
):
    """
    Creates a DCM Project in Snowflake.
    """
    # `create` is the command where it's crucial to validate the project_owner upfront (validate_owner=True).
    #  It's the command that creates the DCM project object and the role used to execute the command will
    #  have OWNERSHIP privilege on the created DCM project object. If a different role, than the one specified
    #  in the manifest, the target was used, then it's almost certain that it was not intended, and it will
    #  impact who can use the project and how.
    context = _resolve_context_with_optional_manifest(
        from_location, identifier, target, validate_owner=True
    )
    project_id = context.project_identifier

    om = ObjectManager()
    if om.object_exists(object_type="dcm", fqn=project_id):
        message = f"DCM Project '{project_id}' already exists."
        log.info(
            "DCM project already exists during create (project_identifier=%s).",
            project_id,
        )
        if if_not_exists:
            return MessageResult(message)
        raise CliError(message)

    dpm = DCMProjectManager()
    with cli_console.phase(f"Creating DCM Project '{project_id}'"):
        dpm.create(project_identifier=project_id)

    return MessageResult(f"DCM Project '{project_id}' successfully created.")


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_dcm_related(),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm drop"),
                " command drops a ",
                ref("dcm-object"),
                " object. This command deletes the ",
                ref("dcm-object"),
                " object and its deployment history. Objects deployed by this project "
                "are not dropped along with it.",
            ),
        ),
        examples=(
            Example(
                command="snow dcm drop",
                description=plain_text(
                    "Drop a ",
                    ref("dcm-object"),
                    " object, where the project name is specified in the target "
                    "identified by the ",
                    code("default_target"),
                    " property in the manifest:",
                ),
            ),
            Example(
                command="snow dcm drop --target DEV",
                description=plain_text(
                    "Drop a ",
                    ref("dcm-object"),
                    " object where the name is specified in the ",
                    code("DEV"),
                    " target in the manifest:",
                ),
            ),
            Example(
                command="snow dcm drop MY_DB.MY_SCHEMA.MY_PROJECT",
                description=plain_text(
                    "Drop a ",
                    ref("dcm-object"),
                    " object with an explicit fully qualified name:",
                ),
            ),
            Example(
                command="snow dcm drop --if-exists",
                description=plain_text(
                    "Drop a ",
                    ref("dcm-object"),
                    " object only if it exists:",
                ),
            ),
        ),
    ),
)
def drop(
    identifier: Optional[FQN] = optional_dcm_identifier,
    if_exists: bool = IfExistsOption(help="Do nothing if the project does not exist."),
    from_location: SecurePath = from_option,
    target: Optional[str] = target_option,
    **options,
):
    """
    Drops a DCM Project. All the objects deployed and managed by this project won't be dropped.
    """
    context = _resolve_context_with_optional_manifest(from_location, identifier, target)
    project_id = context.project_identifier

    result = QueryResult(
        ObjectManager().drop(object_type="dcm", fqn=project_id, if_exists=if_exists)
    )
    log.info(
        "DCM project %s is deleted (if_exists).",
        project_id,
    )
    return result


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_dcm_related(),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm describe"),
                " command describes a single ",
                ref("dcm-object"),
                ".",
            ),
        ),
        examples=(
            Example(
                command="snow dcm describe",
                description=plain_text(
                    "Describe a ",
                    ref("dcm-object"),
                    " object with the default options, where the project name is "
                    "specified in the target identified by the ",
                    code("default_target"),
                    " property in the manifest:",
                ),
            ),
            Example(
                command="snow dcm describe --target DEV",
                description=plain_text(
                    "Describe a ",
                    ref("dcm-object"),
                    " object where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest:",
                ),
            ),
            Example(
                command="snow dcm describe MY_DB.MY_SCHEMA.MY_PROJECT",
                description=plain_text(
                    "Describe a ",
                    ref("dcm-object"),
                    " object with an explicit fully qualified name:",
                ),
            ),
        ),
    ),
)
def describe(
    identifier: Optional[FQN] = optional_dcm_identifier,
    from_location: SecurePath = from_option,
    target: Optional[str] = target_option,
    **options,
):
    """
    Provides a description of a DCM Project.
    """
    context = _resolve_context_with_optional_manifest(from_location, identifier, target)
    project_id = context.project_identifier

    return QueryResult(ObjectManager().describe(object_type="dcm", fqn=project_id))


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_dcm_related(
            "/user-guide/dcm-projects/dcm-projects-monitor"
            "#label-dcm-projects-deployment-history"
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm list-deployments"),
                " command lists all deployments of a given ",
                ref("dcm-object"),
                ". Each deployment has a name (for example, ",
                code("DEPLOYMENT$1"),
                ") and optionally an alias that was specified during deployment.",
            ),
        ),
        examples=(
            Example(
                command="snow dcm list-deployments",
                description=plain_text(
                    "List all deployments for a ",
                    ref("dcm-object"),
                    " object, where the project name is specified in the target "
                    "identified by the ",
                    code("default_target"),
                    " property in the manifest:",
                ),
            ),
            Example(
                command="snow dcm list-deployments --target DEV",
                description=plain_text(
                    "List deployments for a ",
                    ref("dcm-object"),
                    " object, where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest:",
                ),
            ),
            Example(
                command="snow dcm list-deployments MY_DB.MY_SCHEMA.MY_PROJECT",
                description=plain_text(
                    "List deployments of the ",
                    code("MY_PROJECT"),
                    " ",
                    ref("dcm-object"),
                    " object:",
                ),
            ),
        ),
    ),
)
def list_deployments(
    identifier: Optional[FQN] = optional_dcm_identifier,
    from_location: SecurePath = from_option,
    target: Optional[str] = target_option,
    **options,
):
    """
    Lists deployments of a given DCM Project.
    """
    context = _resolve_context_with_optional_manifest(from_location, identifier, target)
    project_id = context.project_identifier

    pm = DCMProjectManager()
    results = pm.list_deployments(project_identifier=project_id)
    return QueryResult(results)


@app.command(
    requires_connection=True,
    docs=CommandDocs(
        related=_dcm_related(),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm drop-deployment"),
                " command drops a specified deployment of a ",
                ref("dcm-object"),
                ".",
            ),
        ),
        examples=(
            Example(
                command="snow dcm drop-deployment --deployment MY_DEPLOYMENT",
                description=plain_text(
                    "Drop a deployment with alias ",
                    code("MY_DEPLOYMENT"),
                    " from ",
                    ref("dcm-object"),
                    ", where the project name is specified in the target identified "
                    "by the ",
                    code("default_target"),
                    " property in the manifest:",
                ),
            ),
            Example(
                command=(
                    "snow dcm drop-deployment --target DEV --deployment MY_DEPLOYMENT"
                ),
                description=plain_text(
                    "Drop a deployment with alias ",
                    code("MY_DEPLOYMENT"),
                    " from ",
                    ref("dcm-object"),
                    ", where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest:",
                ),
            ),
            Example(
                command=(
                    "snow dcm drop-deployment MY_DB.MY_SCHEMA.MY_PROJECT "
                    "--deployment MY_DEPLOYMENT"
                ),
                description=plain_text(
                    "Drop a deployment with alias ",
                    code("MY_DEPLOYMENT"),
                    " from the ",
                    code("MY_PROJECT"),
                    " ",
                    ref("dcm-object"),
                    " object:",
                ),
            ),
            Example(
                command=(
                    "snow dcm drop-deployment --deployment 'DEPLOYMENT$1' --if-exists"
                ),
                description=plain_text(
                    "Drop a deployment named ",
                    code("DEPLOYMENT$1"),
                    " from ",
                    ref("dcm-object"),
                    " if it exists (note: use single quotes to prevent shell "
                    "expansion of ",
                    code("$"),
                    "):",
                ),
            ),
        ),
    ),
)
def drop_deployment(
    identifier: Optional[FQN] = optional_dcm_identifier,
    deployment: str = deployment_option(default=...),
    if_exists: bool = IfExistsOption(
        help="Do nothing if the deployment does not exist."
    ),
    from_location: SecurePath = from_option,
    target: Optional[str] = target_option,
    **options,
):
    """
    Drops a deployment from the DCM Project.
    """
    context = _resolve_context_with_optional_manifest(from_location, identifier, target)
    project_id = context.project_identifier

    # Detect potential shell expansion issues
    if deployment and deployment.upper() == "DEPLOYMENT":
        cli_console.warning(
            f"Deployment name '{deployment}' might be truncated due to shell expansion. "
            f"If you meant to use a deployment like 'DEPLOYMENT$1', try using single quotes: 'DEPLOYMENT$1'."
        )

    dpm = DCMProjectManager()
    dpm.drop_deployment(
        project_identifier=project_id,
        deployment_name=deployment,
        if_exists=if_exists,
    )
    log.info(
        "Dropped %s deployment from project %s.",
        deployment,
        project_id,
    )
    return MessageResult(
        f"Deployment '{deployment}' dropped from DCM Project '{project_id}'."
    )


@app.command(
    requires_connection=True,
    hidden=not FeatureFlag.ENABLE_DCM_PREVIEW_FEATURES.is_enabled(),
    docs=CommandDocs(
        related=_dcm_related(
            "/user-guide/dcm-projects/dcm-projects-pipelines"
            "#label-dcm-projects-pipelines-preview",
            _ENV_VARS_SUPPLY_VALUES_HREF,
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm preview"),
                " command returns rows from any table, view, or dynamic table defined "
                "in your ",
                ref("dcm-object"),
                " object. This command is useful for:",
            ),
            bullet_list(
                bullet("Testing your definitions before deployment"),
                bullet("Verifying data after deployment"),
                bullet("Previewing views that reference templated table names"),
            ),
            note(
                "This command automatically uploads local source SQL files to a "
                "temporary stage in Snowflake so their content impacts the final "
                "result of the operation."
            ),
            plain_text(
                "The ",
                code("--object"),
                " option is required and specifies the fully qualified name of the table, view, or dynamic table to be previewed. You can use the ",
                code("--limit"),
                " option to restrict the number of rows returned.",
            ),
        ),
        examples=(
            Example(
                command="snow dcm preview --object MY_DB.PUBLIC.MY_TABLE",
                description=plain_text(
                    "Preview data from the table named ",
                    code("MY_DB.PUBLIC.MY_TABLE"),
                    " for a ",
                    ref("dcm-object"),
                    " object, where the project name is specified in the ",
                    code("default_target"),
                    " property in the manifest:",
                ),
            ),
            Example(
                command="snow dcm preview --target DEV --object MY_DB.PUBLIC.MY_TABLE",
                description=plain_text(
                    "Preview data where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest:",
                ),
            ),
            Example(
                command=(
                    "snow dcm preview MY_DB.MY_SCHEMA.MY_PROJECT "
                    "--object MY_DB.PUBLIC.MY_TABLE"
                ),
                description=plain_text(
                    "Preview data from a ",
                    ref("dcm-object"),
                    " object with an explicit fully qualified name:",
                ),
            ),
            Example(
                command="snow dcm preview --object MY_DB.PUBLIC.MY_VIEW --limit 10",
                description=plain_text("Preview with a row limit:"),
            ),
            Example(
                command=(
                    "snow dcm preview --object MY_DB.PUBLIC.MY_VIEW "
                    "-D \"source_table='MY_DB.PUBLIC.SOURCE'\""
                ),
                description=plain_text("Preview with variable substitution:"),
            ),
        ),
        banners=(PUBLIC_PREVIEW,),
    ),
)
def preview(
    identifier: Optional[FQN] = optional_dcm_identifier,
    object_identifier: FQN = typer.Option(
        ...,
        "--object",
        help="FQN of table/view/dynamic table to be previewed.",
        show_default=False,
        click_type=IdentifierType(),
    ),
    from_location: SecurePath = from_option,
    variables: Optional[List[str]] = variables_flag(),
    limit: Optional[int] = typer.Option(
        None,
        "--limit",
        help="The maximum number of rows to be returned.",
        show_default=False,
    ),
    target: Optional[str] = target_option,
    env_file: Optional[SecurePath] = env_file_option(),
    **options,
):
    """
    Returns rows from any table, view, dynamic table.
    """
    context = _resolve_context_with_required_manifest(from_location, identifier, target)
    project_id = context.project_identifier
    env_vars = resolve_declared_env_vars(context.declared_variable_names, env_file)

    progress = MultiStepProgress([UPLOAD, PREVIEW])
    with progress_session(progress):
        manager = DCMProjectManager()
        effective_stage = _upload_step(
            progress, manager, project_id, from_location, assets=context.assets
        )
        result = progress.run_step(
            PREVIEW.key,
            lambda step: manager.preview(
                project_identifier=project_id,
                object_identifier=object_identifier,
                configuration=context.configuration,
                from_stage=effective_stage,
                variables=variables,
                limit=limit,
                env_vars=env_vars,
            ),
        )

    return QueryResult(result)


@app.command(
    requires_connection=True,
    hidden=not FeatureFlag.ENABLE_DCM_PREVIEW_FEATURES.is_enabled(),
)
@mock_dcm_response("refresh")
def refresh(
    identifier: Optional[FQN] = optional_dcm_identifier,
    from_location: SecurePath = from_option,
    target: Optional[str] = target_option,
    save_output: bool = save_output_option,
    **options,
):
    """
    Refreshes dynamic tables defined in DCM project. It applies only to deployed objects.
    """
    with command_artifacts(save_output):

        context = _resolve_context_with_optional_manifest(
            from_location, identifier, target
        )
        project_id = context.project_identifier

        progress = MultiStepProgress([REFRESH])
        with progress_session(progress):
            manager = DCMProjectManager()
            result = progress.run_step(
                REFRESH.key,
                lambda step: manager.refresh(project_identifier=project_id),
            )

        reporter = RefreshReporter(save_output=save_output)
        return reporter.process(result)


def _test_output_path(output_path: Optional[str]) -> Optional[str]:
    """Write the scripts result to its own subfolder, so it can't overwrite the
    expectations run's test_result.json in a combined run."""
    return f"{output_path}/test" if output_path else None


def _process_test_outcomes(
    outcomes: List[Tuple[Reporter, SnowflakeCursor]],
    execution_failures: List[str],
) -> CommandResult:
    """Runs every reporter to completion, then merges or surfaces their results.

    Every reporter runs even if an earlier one raises, so a combined
    --expectations + --script run always reports both halves' failures
    instead of aborting after the first. `execution_failures` carries
    failures from steps that raised before a reporter/cursor even existed
    (e.g. a SQL compilation error), for the same reason.
    """
    failures: List[str] = list(execution_failures)
    result: CommandResult = EmptyResult()
    for reporter, cursor in outcomes:
        try:
            result = reporter.process(cursor)
        except CliError as e:
            failures.append(str(e))
    if failures:
        raise CliError("\n".join(failures))
    if len(outcomes) == 1 or get_cli_context().output_format == OutputFormat.TABLE:
        return result
    combined_row = {}
    for reporter, cursor in outcomes:
        combined_row.update(
            RespectingColumnTypesRowMapper(cursor.description).map_row(
                {reporter.command_name: reporter.result_raw_data}
            )
        )
    return CollectionResult([combined_row])


@app.command(
    requires_connection=True,
    hidden=not FeatureFlag.ENABLE_DCM_PREVIEW_FEATURES.is_enabled(),
    docs=CommandDocs(
        related=_dcm_related(
            "/user-guide/dcm-projects/dcm-projects-pipelines"
            "#label-dcm-projects-pipelines-test",
            _ENV_VARS_SUPPLY_VALUES_HREF,
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dcm test"),
                " command runs all expectations (data metric functions) defined in "
                "your ",
                ref("dcm-object"),
                " object. Expectations are data quality rules that validate conditions "
                "on your tables.",
            ),
            plain_text(
                "Run this command after your tasks and dynamic tables have finished "
                "processing new data. TEST evaluates the current state of the data in "
                "your environment, so running it before your pipelines have processed "
                "the latest transformation logic may produce results that don't "
                "reflect your latest changes."
            ),
            plain_text("The command returns:"),
            bullet_list(
                bullet("Exit code ", code("0"), " if all tests pass"),
                bullet("Exit code ", code("1"), " if any test fails"),
            ),
            plain_text(
                "Use the ",
                code("--save-output"),
                " option to save the test results to a local ",
                code("out/test.json"),
                " file.",
            ),
        ),
        examples=(
            Example(
                command="snow dcm test",
                description=plain_text(
                    "Test all expectations in a ",
                    ref("dcm-object"),
                    " object, where the project name is specified in the ",
                    code("default_target"),
                    " property in the manifest:",
                ),
            ),
            Example(
                command="snow dcm test --target DEV",
                description=plain_text(
                    "Test all expectations in a ",
                    ref("dcm-object"),
                    " where the project name is specified in the ",
                    code("DEV"),
                    " target in the manifest:",
                ),
            ),
            Example(
                command="snow dcm test MY_DB.MY_SCHEMA.MY_PROJECT",
                description=plain_text(
                    "Test all expectations in a ",
                    ref("dcm-object"),
                    " object with an explicit fully qualified name:",
                ),
            ),
            Example(
                command="snow dcm test --save-output",
                description=plain_text(
                    "Test and save the results to the ",
                    code("out/"),
                    " directory:",
                ),
            ),
        ),
        banners=(PUBLIC_PREVIEW,),
    ),
)
@mock_dcm_response("test")
def test(
    identifier: Optional[FQN] = optional_dcm_identifier,
    from_location: SecurePath = from_option,
    variables: Optional[List[str]] = variables_flag(),
    expectations: bool = expectations_option,
    scripts: Optional[List[str]] = scripts_option,
    all_scripts: bool = all_scripts_option,
    target: Optional[str] = target_option,
    env_file: Optional[SecurePath] = env_file_option(),
    save_output: bool = save_output_option,
    **options,
):
    """
    Tests a DCM project: checks expectations (default/--expectations),
    runs test scripts in an isolated environment (--script/--all-scripts),
    or both.
    """
    if scripts and all_scripts:
        raise CliError("--script and --all-scripts cannot be used together.")

    use_scripts = bool(scripts) or all_scripts
    use_expectations = expectations or not use_scripts

    with command_artifacts(save_output):
        if use_scripts:
            try:
                context = _resolve_context_with_required_manifest(
                    from_location, identifier, target
                )
            except CliError as e:
                raise CliError(
                    "--script and --all-scripts deploy the project to a fresh "
                    f"data branch before testing it, so they require a manifest.yml. {e}"
                )
        else:
            context = _resolve_context_with_optional_manifest(
                from_location, identifier, target
            )
        project_id = context.project_identifier

        # Keep the pre-existing "TEST" label for a bare, old-style-only run so
        # today's default behavior stays byte-for-byte backward compatible.
        # Once script-based testing is in play (its own step already claims
        # "TEST") or is merely reachable (feature flag on), relabel to
        # "EXPECTATIONS" so the two styles are never ambiguous on screen.
        # Collapses to always "EXPECTATIONS" once the flag is GA — see SNOW-4036713.
        expectations_step = StepDefinition(
            EXPECTATIONS.key,
            "EXPECTATIONS"
            if use_scripts or FeatureFlag.ENABLE_DCM_UNIT_TEST_FEATURES.is_enabled()
            else "TEST",
        )
        steps = ([UPLOAD, TEST] if use_scripts else []) + (
            [expectations_step] if use_expectations else []
        )
        progress = MultiStepProgress(steps)
        outcomes: List[Tuple[Reporter, SnowflakeCursor]] = []
        execution_failures: List[str] = []
        # Only combined runs defer a step's exception to let the other style
        # still run; a solo run has nothing else to defer to, so it keeps
        # today's behavior of letting the raw exception propagate as-is.
        combined = use_scripts and use_expectations

        with progress_session(progress):
            manager = DCMProjectManager()

            if use_scripts:
                env_vars = resolve_declared_env_vars(
                    context.declared_variable_names, env_file
                )
                try:
                    effective_stage = _upload_step(
                        progress,
                        manager,
                        project_id,
                        from_location,
                        assets=context.assets,
                    )
                    with output_stage(
                        project_id, command_name="test", save_output=save_output
                    ) as output_path:
                        unit_test_result = progress.run_step(
                            TEST.key,
                            lambda step: manager.unit_test(
                                project_identifier=project_id,
                                from_stage=effective_stage,
                                configuration=context.configuration,
                                variables=variables,
                                scripts=scripts,
                                env_vars=env_vars,
                                output_path=_test_output_path(output_path),
                            ),
                        )
                except Exception as e:
                    if not combined:
                        raise
                    execution_failures.append(str(e))
                    progress.refresh()
                else:
                    outcomes.append(
                        (UnitTestReporter(save_output=save_output), unit_test_result)
                    )

            if use_expectations:
                if FeatureFlag.ENABLE_DCM_UNIT_TEST_FEATURES.is_enabled():
                    cli_console.warning(
                        f"{warning_mark()}  This checks expectations against already-deployed "
                        "objects. The newer --script/--all-scripts option runs "
                        "test scripts against a fresh, isolated data branch "
                        "instead, and will eventually replace this check."
                    )
                try:
                    expectations_result = progress.run_step(
                        EXPECTATIONS.key,
                        lambda step: manager.test(project_identifier=project_id),
                    )
                except Exception as e:
                    if not combined:
                        raise
                    execution_failures.append(str(e))
                    progress.refresh()
                else:
                    outcomes.append(
                        (TestReporter(save_output=save_output), expectations_result)
                    )

        return _process_test_outcomes(outcomes, execution_failures)
