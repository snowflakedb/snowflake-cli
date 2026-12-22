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
import re
from collections import defaultdict
from typing import Dict, List, Optional, Set, Tuple

import typer
from click import ClickException, UsageError
from snowflake.cli._plugins.object.commands import (
    describe as object_describe,
)
from snowflake.cli._plugins.object.commands import (
    drop as object_drop,
)
from snowflake.cli._plugins.object.commands import (
    in_account_option_,
    scope_option,
)
from snowflake.cli._plugins.object.commands import (
    list_ as object_list,
)
from snowflake.cli._plugins.object.manager import ObjectManager
from snowflake.cli._plugins.snowpark import package_utils
from snowflake.cli._plugins.snowpark.common import (
    EntityToImportPathsMapping,
    SnowparkEntities,
    SnowparkObject,
    SnowparkObjectManager,
    StageToArtifactMapping,
    map_path_mapping_to_artifact,
    uses_project_requirements,
    zip_and_copy_artifacts_to_deploy,
)
from snowflake.cli._plugins.snowpark.package.anaconda_packages import (
    AnacondaPackages,
    AnacondaPackagesManager,
)
from snowflake.cli._plugins.snowpark.package.commands import app as package_app
from snowflake.cli._plugins.snowpark.snowpark_entity_model import (
    FunctionEntityModel,
    ProcedureEntityModel,
)
from snowflake.cli._plugins.snowpark.snowpark_project_paths import (
    SnowparkProjectPaths,
)
from snowflake.cli._plugins.snowpark.snowpark_shared import (
    AllowSharedLibrariesOption,
    IgnoreAnacondaOption,
    IndexUrlOption,
    SkipDependenciesOption,
    SkipVersionCheckOption,
)
from snowflake.cli._plugins.snowpark.zipper import zip_dir
from snowflake.cli._plugins.stage.manager import StageManager
from snowflake.cli.api.cli_global_context import (
    get_cli_context,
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
    ForceReplaceOption,
    IfExistsOption,
    PruneOption,
    ReplaceOption,
    execution_identifier_argument,
    identifier_argument,
    like_option,
)
from snowflake.cli.api.commands.snow_typer import SnowTyperFactory
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.constants import (
    DEFAULT_SIZE_LIMIT_MB,
)
from snowflake.cli.api.exceptions import (
    CliError,
    IncompatibleParametersError,
    SecretsWithoutExternalAccessIntegrationError,
)
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.cli.api.identifiers import FQN
from snowflake.cli.api.output.types import (
    CollectionResult,
    CommandResult,
    MessageResult,
    SingleQueryResult,
)
from snowflake.cli.api.project.definition_conversion import (
    convert_project_definition_to_v2,
)
from snowflake.cli.api.project.schemas.project_definition import (
    ProjectDefinition,
    ProjectDefinitionV2,
)
from snowflake.cli.api.sanitizers import sanitize_for_terminal
from snowflake.cli.api.secure_path import SecurePath
from snowflake.connector import DictCursor, ProgrammingError
from snowflake.connector.cursor import SnowflakeCursor

log = logging.getLogger(__name__)

app = SnowTyperFactory(
    name="snowpark",
    help="Manages procedures and functions.",
)
app.add_typer(package_app)

ObjectTypeArgument = typer.Argument(
    help="Type of Snowpark object",
    case_sensitive=False,
    show_default=False,
)
IdentifierArgument = identifier_argument(
    "function/procedure",
    example="hello(int, string)",
)
LikeOption = like_option(
    help_example='`list function --like "my%"` lists all functions that begin with “my”',
)

_SNOWPARK_BUILD_LINK = link(
    "/developer-guide/snowflake-cli/command-reference/snowpark-commands/build",
    "snow snowpark build",
)

_SNOWPARK_RELATED = (
    link("/developer-guide/snowflake-cli/index"),
    link(
        "/developer-guide/snowflake-cli/command-reference/overview",
        "Snowflake CLI command reference",
    ),
    link("/developer-guide/snowflake-cli/command-reference/snowpark-commands/overview"),
    link(
        "/developer-guide/snowflake-cli/command-reference/snowpark-commands/package-commands/overview"
    ),
)

_DEPLOY_DOCS = CommandDocs(
    related=_SNOWPARK_RELATED,
    usage_notes=(
        plain_text(
            "The ",
            code("snow snowpark deploy"),
            " command does the following:",
        ),
        bullet_list(
            bullet(
                "Checks to see whether the objects listed for deployment already exist. If the objects exist, you must use the ",
                code("--replace"),
                " option.",
            ),
            bullet(
                "Creates a stage in the database specified for your connection. If no stage is defined, the command creates a stage named ",
                code("deployments"),
                ".",
            ),
            bullet(
                "If the ",
                code("--prune"),
                " option was specified, removes existing content from the stage used by defined procedures and function objects.",
            ),
            bullet("Uploads the new artifacts."),
            bullet(
                "Creates the objects specified then ",
                code("snowflake.yml"),
                " file by executing the SQL CREATE PROCEDURE or CREATE FUNCTION queries.",
            ),
        ),
        note(
            "If you want to update objects and files, even if they did not change, you can use the ",
            code("--force-replace"),
            " option.",
        ),
        plain_text(
            "The command deploys the source code and dependencies from the most recent build. If you modified the code or added any requirements since the last build, you must run the ",
            _SNOWPARK_BUILD_LINK,
            " command again before deploying the new version.",
        ),
        note(
            "When deploying a Snowpark stored procedure, ",
            ref("sf-cli"),
            " lets you upload artifacts to a folder within a stage. This makes it possible to deploy several procedures to a single stage.",
            "\n\n",
            "If you are deploying to a different Snowflake account, you must run the ",
            _SNOWPARK_BUILD_LINK,
            " command again before deploying.",
        ),
    ),
    examples=(
        Example(
            description=plain_text(
                "The following example shows how to deploy functions and procedures in the current directory."
            ),
            command="snow snowpark deploy",
            output=(
                "+-----------------------------------------------------------------------------------+\n"
                "| object                                             | type      | status           |\n"
                "|----------------------------------------------------+-----------+------------------|\n"
                "| MY_DATABASE.PUBLIC.HELLO_PROCEDURE(name string)    | procedure | packages updated |\n"
                "| MY_DATABASE.PUBLIC.TEST_PROCEDURE()                | procedure | created          |\n"
                "| MY_DATABASE.PUBLIC.HELLO_FUNCTION(name string)     | function  | packages updated |\n"
                "+-----------------------------------------------------------------------------------+"
            ),
        ),
        Example(
            description=plain_text(
                "The following example shows what happens when objects already exist and you deploy without specifying the ",
                code("--replace"),
                " option.",
            ),
            command="snow snowpark deploy",
            output=(
                "╭─ Error ──────────────────────────────────────────────────────────╮\n"
                "│ Following objects already exists. Consider using --replace.      |\n"
                "│ function: MY_DATABASE.PUBLIC.HELLO_FUNCTION(string)              |\n"
                "│ procedure: MY_DATABASE.PUBLIC.HELLO_PROCEDURE(string)            |\n"
                "│ procedure: MY_DATABASE.PUBLIC.TEST_PROCEDURE()                   |\n"
                "╰──────────────────────────────────────────────────────────────────╯"
            ),
        ),
    ),
)


@app.command(
    "deploy",
    requires_connection=True,
    require_warehouse=True,
    docs=_DEPLOY_DOCS,
)
@with_project_definition()
def deploy(
    replace: bool = ReplaceOption(
        help="Replaces procedure or function if there were changes in the definition. It only uploads new and "
        "overwrites existing files, but does not remove any files already on the stage."
    ),
    force_replace: bool = ForceReplaceOption(),
    prune: bool = PruneOption(
        help="Remove contents of the stage before uploading artifacts."
    ),
    **options,
) -> CommandResult:
    """
    Deploys procedures and functions defined in project. Deploying the project alters all objects defined in it.
    By default, if any of the objects exist already the commands will fail unless `--replace` flag is provided.
    Required artifacts are deployed before creating functions or procedures. Dependencies are deployed once to
    every stage specified in definitions.
    """
    cli_context = get_cli_context()
    metrics = cli_context.metrics

    with metrics.span("cmd.snowpark.deploy.validate"):
        pd = _get_v2_project_definition(cli_context)

        snowpark_entities = get_snowpark_entities(pd)
        project_paths = SnowparkProjectPaths(
            project_root=cli_context.project_root,
        )

        with cli_console.phase("Performing initial validation"):
            if not snowpark_entities:
                raise CliError(
                    "No procedures or functions were specified in the project definition."
                )
            validate_all_artifacts_exists(
                project_paths=project_paths, snowpark_entities=snowpark_entities
            )

    # Validate current state
    with (
        cli_console.phase("Checking remote state"),
        metrics.span("cmd.snowpark.deploy.resolve"),
    ):
        om = ObjectManager()
        with metrics.span("cmd.snowpark.deploy.resolve.integrations"):
            _check_if_all_defined_integrations_exists(om, snowpark_entities)
        with metrics.span("cmd.snowpark.deploy.resolve.existing_objects"):
            existing_objects = (
                {}
                if force_replace
                else check_for_existing_objects(om, replace, snowpark_entities)
            )

    with (
        cli_console.phase("Preparing required stages and artifacts"),
        metrics.span("cmd.snowpark.deploy.upload"),
    ):
        entities_to_imports_map, stages_to_artifact_map = build_artifacts_mappings(
            project_paths=project_paths,
            snowpark_entities=snowpark_entities,
        )

        create_stages_and_upload_artifacts(stages_to_artifact_map, prune=prune)

    # Create snowpark entities
    with (
        cli_console.phase("Creating Snowpark entities"),
        metrics.span("cmd.snowpark.deploy.provision"),
    ):
        snowpark_manager = SnowparkObjectManager()
        with metrics.span("cmd.snowpark.deploy.provision.requirements"):
            snowflake_dependencies = _read_snowflake_requirements_file(
                project_paths.snowflake_requirements
            )
            artifact_repository_requirements = _read_artifact_repository_requirements(
                project_paths=project_paths, snowpark_entities=snowpark_entities
            )
        deploy_status = []
        with metrics.span("cmd.snowpark.deploy.provision.entities"):
            for entity in snowpark_entities.values():
                operation_result = snowpark_manager.deploy_entity(
                    entity=entity,
                    existing_objects=existing_objects,
                    snowflake_dependencies=snowflake_dependencies,
                    entities_to_artifact_map=entities_to_imports_map,
                    artifact_repository_requirements=artifact_repository_requirements,
                )
                deploy_status.append(operation_result)

    return CollectionResult(deploy_status)


def validate_all_artifacts_exists(
    project_paths: SnowparkProjectPaths, snowpark_entities: SnowparkEntities
):
    for key, entity in snowpark_entities.items():
        for artifact in entity.artifacts:
            path = project_paths.get_artifact_dto(artifact).post_build_path
            if not path.exists():
                raise UsageError(
                    f"Artifact {path} required for {entity.type} {key} does not exist."
                )


def check_for_existing_objects(
    om: ObjectManager, replace: bool, snowpark_entities: SnowparkEntities
) -> Dict[str, SnowflakeCursor]:
    existing_objects: Dict[str, SnowflakeCursor] = _find_existing_objects(
        snowpark_entities, om
    )
    if existing_objects and not replace:
        existing_entities = [snowpark_entities[e] for e in existing_objects]
        msg = "Following objects already exists. Consider using --replace.\n"
        msg += "\n".join(f"{e.type}: {e.entity_id}" for e in existing_entities)
        raise ClickException(msg)
    return existing_objects


def build_artifacts_mappings(
    project_paths: SnowparkProjectPaths, snowpark_entities: SnowparkEntities
) -> Tuple[EntityToImportPathsMapping, StageToArtifactMapping]:
    stages_to_artifact_map: StageToArtifactMapping = defaultdict(set)
    entities_to_imports_map: EntityToImportPathsMapping = defaultdict(set)
    for name, entity in snowpark_entities.items():
        stage = entity.stage
        required_artifacts = set()
        for artifact in entity.artifacts:
            artifact_dto = project_paths.get_artifact_dto(artifact)
            required_artifacts.add(artifact_dto)
            entities_to_imports_map[name].add(artifact_dto.import_path(stage))
        stages_to_artifact_map[stage].update(required_artifacts)

        deps_artifact = project_paths.get_dependencies_artifact()
        if deps_artifact.post_build_path.exists():
            stages_to_artifact_map[stage].add(deps_artifact)
            entities_to_imports_map[name].add(deps_artifact.import_path(stage))
    return entities_to_imports_map, stages_to_artifact_map


def create_stages_and_upload_artifacts(
    stages_to_artifact_map: StageToArtifactMapping, prune: bool
):
    stage_manager = StageManager()
    metrics = get_cli_context().metrics
    if prune:
        with metrics.span("cmd.snowpark.deploy.upload.prune"):
            # snowflake.cli._plugins.snowpark.snowpark_project_paths.Artifact class assumes that "stage"
            # is a stage object, not path on stage - whole stage is managed by snowpark - it can be removed
            for stage in stages_to_artifact_map.keys():
                cli_console.step(f"Removing contents of stage {stage}")
                stage_manager.remove(stage, path="")

    for stage, artifacts in stages_to_artifact_map.items():
        cli_console.step(f"Creating (if not exists) stage: {stage}")
        stage = FQN.from_stage(stage).using_context()
        with metrics.span("cmd.snowpark.deploy.upload.stage"):
            stage_manager.create(
                fqn=stage, comment="deployments managed by Snowflake CLI"
            )
        for artifact in artifacts:
            post_build_path = artifact.post_build_path
            cli_console.step(
                f"Uploading {post_build_path.name} to {artifact.upload_path(stage)}"
            )
            stage_manager.put(
                local_path=post_build_path,
                stage_path=artifact.upload_path(stage),
                overwrite=True,
            )


def _find_existing_objects(
    objects: SnowparkEntities,
    om: ObjectManager,
) -> Dict[str, SnowflakeCursor]:
    existing_objects = {}
    for entity_id, entity in objects.items():
        identifier = entity.udf_sproc_identifier.identifier_with_arg_types
        try:
            current_state = om.describe(
                object_type=entity.type,
                fqn=FQN.from_string(identifier),
            )
            existing_objects[entity_id] = current_state
        except ProgrammingError:
            pass
    return existing_objects


def _check_if_all_defined_integrations_exists(
    om: ObjectManager,
    snowpark_entities: SnowparkEntities,
):
    existing_integrations = {
        i["name"].lower()
        for i in om.show(object_type="integration", cursor_class=DictCursor, like=None)
        if i["type"] == "EXTERNAL_ACCESS"
    }
    declared_integration: Set[str] = set()
    for object_definition in snowpark_entities.values():
        external_access_integrations = {
            s.lower() for s in object_definition.external_access_integrations
        }
        secrets = [s.lower() for s in object_definition.secrets]

        if not external_access_integrations and secrets:
            raise SecretsWithoutExternalAccessIntegrationError(object_definition.fqn)

        declared_integration = declared_integration | external_access_integrations

    missing = declared_integration - existing_integrations
    if missing:
        raise ClickException(
            f"Following external access integration does not exists in Snowflake: {', '.join(missing)}"
        )


def _read_snowflake_requirements_file(file_path: SecurePath):
    if not file_path.exists():
        return []
    return file_path.read_text(file_size_limit_mb=DEFAULT_SIZE_LIMIT_MB).splitlines()


# An artifact repository resolves a package name and a version specifier, the way a
# package index does. Everything else a dependency declaration can hold - a URL, a
# repository, a local path - has no meaning for one. The parsed Requirement is not
# enough to tell those apart: `uri` is set for "git+https://..." but not for the PEP
# 508 "name @ https://..." form, and the "===" arbitrary-equality operator accepts
# almost any version, so a quote survives parsing and would reach the PACKAGES clause.
# Matching the requirement as written is what keeps both out, and lets it be forwarded
# verbatim - an artifact repository is a package index, so "scikit-learn" has to stay
# "scikit-learn" and its specifier has to survive. Whitespace is `\s*` so a tab
# between name and specifier is still a legal PEP 508 requirement, not a rejection.
# Specifiers may be parenthesized (`pkg (>=1.4)`), the other PEP 508 form.
_PEP440_SPEC = r"(?:===|==|!=|<=|>=|~=|<|>)\s*[A-Za-z0-9][A-Za-z0-9.*+!_-]*"
_INSTALLABLE_BY_NAME = re.compile(
    rf"""
    [A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?          # PEP 508 name
    \s*
    (?:\[\s*[A-Za-z0-9._-]+(?:\s*,\s*[A-Za-z0-9._-]+)*\s*\])?   # extras
    (?:
        \s*\(\s*{_PEP440_SPEC}(?:\s*,\s*{_PEP440_SPEC})*\s*\)   # parenthesized specs
        |
        \s*{_PEP440_SPEC}(?:\s*,\s*{_PEP440_SPEC})*             # unparenthesized specs
    )?
    """,
    re.VERBOSE,
)
_PIP_HASH_OPTION = re.compile(r"(?:^|\s)--hash=\S+")


def _requirement_line_for_repository(line: str) -> str:
    """Requirement text an artifact repository can be asked for.

    Drops pip `--hash=` options (`uv export`, pip-tools). A repository resolves a
    name and specifier; it does not verify file hashes.
    """
    return _PIP_HASH_OPTION.sub("", line).strip()


def _read_artifact_repository_requirements(
    project_paths: SnowparkProjectPaths, snowpark_entities: SnowparkEntities
) -> List[str] | None:
    """Requirements of the project, sent as PACKAGES of artifact repository entities.

    An entity that declares an artifact repository and no packages of its own is
    deployed with the requirements of the project, so that dependencies do not have
    to be duplicated in the project definition file.

    Returns None when this feature does not apply (flag off, or no entity uses
    project requirements). Returns a list, possibly empty, when it does: an empty
    list must not be confused with None, or create_or_replace falls through to
    Anaconda packages from a leftover requirements.snowflake.txt.
    """
    if not FeatureFlag.ENABLE_SNOWPARK_ARTIFACT_REPOSITORY_REQUIREMENTS.is_enabled():
        return None

    if not any(uses_project_requirements(e) for e in snowpark_entities.values()):
        return None

    # The same resolution build performs, so that requirements.txt and the [project]
    # dependencies of pyproject.toml reach a repository on the same terms.
    requirements_source = package_utils.resolve_requirements_source(
        requirements_file=project_paths.requirements,
        pyproject_file=project_paths.pyproject,
    )
    if not requirements_source or not requirements_source.requirements:
        cli_console.warning(
            "Entities that declare an artifact repository declare no packages, and the"
            " project declares no dependencies in requirements.txt or under [project]"
            " in pyproject.toml, so no packages are sent for them."
        )
        return []

    packages = []
    not_installable = []
    for requirement in requirements_source.requirements:
        # parse_line drops environment markers, so matching against r.line would
        # forward `pandas==2.2.0 ; python_version < "3.11"` as `pandas==2.2.0`.
        # A repository is what would have honoured the marker; reject the line
        # as written instead. `--hash=` is stripped first: uv export / pip-tools
        # write it, and a repository cannot verify file hashes.
        declared = _requirement_line_for_repository(
            getattr(requirement, "declared_line", requirement.line).strip()
        )
        if not declared or not _INSTALLABLE_BY_NAME.fullmatch(declared):
            not_installable.append(
                getattr(requirement, "declared_line", requirement.line).strip()
            )
        else:
            packages.append(declared)
    if not_installable:
        raise CliError(
            f"Cannot ask an artifact repository for"
            f" {', '.join(sanitize_for_terminal(line) or '' for line in not_installable)}."
            f" A repository resolves a package name and an optional version specifier."
            f" Declare artifact_repository_packages for the entity instead."
        )
    return packages


_BUILD_DOCS = CommandDocs(
    related=_SNOWPARK_RELATED,
    usage_notes=(
        bullet_list(
            bullet(
                "The ",
                code("app.zip"),
                " contains everything needed to run the functions and procedures in the project, apart from packages available through ",
                link(
                    "https://repo.anaconda.com/pkgs/snowflake/",
                    "Snowflake Anaconda channel",
                ),
                ", which you can call directly from Snowflake.-",
            ),
            bullet(
                "The command parses ",
                code("requirements.txt"),
                " for packages available on Conda channel. This process creates the ",
                code("requirements.snowflake.txt"),
                " file that contains project dependencies available on the Conda channel, which is later used by the ",
                code("snow snowpark deploy"),
                " command.",
            ),
            bullet(
                "By default, the command looks for the ",
                code("snowflake.yml"),
                " file in the current directory. Alternatively, you can specify a different path with the ",
                code("--project"),
                " option.",
            ),
            bullet(
                "This command automatically downloads dependencies and adds them to a file called ",
                code("app.zip"),
                ", together with project source code (specified by the ",
                code("src"),
                " field in the ",
                code("snowflake.yml"),
                " file.",
            ),
            bullet(
                "To use different Python Package Index than PyPi, specify one using the ",
                code("--index-url"),
                " option.",
            ),
            bullet(
                "You can use ",
                code("--skip-version-check"),
                " option to skip version requirements between project dependencies and the Anaconda Channel.",
            ),
            bullet(
                "You can use the ",
                code("--ignore-anaconda"),
                " option to include all the required dependencies in the ",
                code("app.zip"),
                " file, even those available in Snowflake Anaconda channel. The dependencies aren't downloaded from Anaconda, but from PyPi.",
            ),
            bullet(
                "The ",
                code("--allow-shared-libraries"),
                " option checks whether any of the packages downloaded from PyPi are using native dependencies, which can cause problems as Snowpark currently supports only native dependencies for packages taken from Conda channel",
            ),
        ),
    ),
    examples=(
        Example(
            description=plain_text("Build a project located in the current directory:"),
            command="snow snowpark build",
            output=(
                "Resolving dependencies from requirements.txt\n"
                "  No external dependencies.\n"
                "Preparing artifacts for source code\n"
                "  Creating: app.zip\n"
                "Build done."
            ),
        ),
        Example(
            description=plain_text(
                "Build a project located in a different directory when the current directory contains ",
                code("project_dir"),
                ", ",
                code("some_other_dir"),
                ", and ",
                code("some_file.txt"),
                ":",
            ),
            command="snow snowpark build -p project_dir",
            output=(
                "Resolving dependencies from requirements.txt\n"
                "  No external dependencies.\n"
                "Preparing artifacts for source code\n"
                "  Creating: app.zip\n"
                "Build done."
            ),
        ),
        Example(
            description=plain_text(
                "Build a project in a directory with no ",
                code("snowflake.yml"),
                " project definition when the current directory contains ",
                code("project_dir"),
                ", ",
                code("some_other_dir"),
                ", and ",
                code("some_file.txt"),
                ":",
            ),
            command="snow snowpark build",
            output=(
                "╭─ Error ──────────────────────────────────────────────────────────╮\n"
                "  Cannot find project definition (snowflake.yml). Please provide\n"
                "  a path to the project or run this command in a valid\n"
                "  project directory.\n"
                "╰──────────────────────────────────────────────────────────────────╯"
            ),
        ),
        Example(
            description=plain_text("Build a project with native libraries:"),
            command="snow snowpark build --ignore-anaconda --allow-shared-libraries",
            output=(
                "2024-04-16 16:05:52 ERROR Following dependencies utilise shared libraries, not supported by Conda:\n"
                "2024-04-16 16:05:52 ERROR contourpy\n"
                "pillow\n"
                "numpy\n"
                "kiwisolver\n"
                "fonttools\n"
                "matplotlib\n"
                "2024-04-16 16:05:52 ERROR You may still try to create your package with --allow-shared-libraries, but the might not work.\n"
                "2024-04-16 16:05:52 ERROR You may also request adding the package to Snowflake Conda channel\n"
                "2024-04-16 16:05:52 ERROR at https://support.anaconda.com/\n"
                "Build done. Artifact path: /Path/to/current/dir/project_dir/app.zip"
            ),
        ),
        Example(
            description=plain_text("Build a project and include all dependencies:"),
            command="snow snowpark build --ignore-anaconda",
            output=(
                "Resolving dependencies from requirements.txt\n"
                "  No external dependencies.\n"
                "Preparing artifacts for source code\n"
                "  Creating: app.zip\n"
                "Build done."
            ),
        ),
    ),
)


@app.command("build", requires_connection=True, docs=_BUILD_DOCS)
@with_project_definition()
def build(
    ignore_anaconda: bool = IgnoreAnacondaOption,
    allow_shared_libraries: bool = AllowSharedLibrariesOption,
    index_url: Optional[str] = IndexUrlOption,
    skip_version_check: bool = SkipVersionCheckOption,
    skip_dependencies: bool = SkipDependenciesOption,
    **options,
) -> CommandResult:
    """
    Builds artifacts required for the Snowpark project. The artifacts can be used by `deploy` command.
    For each directory in artifacts a .zip file is created. All non-anaconda dependencies are packaged in
    dependencies.zip file. Dependencies are collected from requirements.txt, or from [project] dependencies
    in pyproject.toml if there is no requirements.txt.
    """
    if skip_dependencies:
        _validate_skip_dependencies_is_used_alone(
            ignore_anaconda=ignore_anaconda,
            allow_shared_libraries=allow_shared_libraries,
            index_url=index_url,
            skip_version_check=skip_version_check,
        )

    cli_context = get_cli_context()
    metrics = cli_context.metrics

    with metrics.span("cmd.snowpark.build.validate.project"):
        pd = _get_v2_project_definition(cli_context)

        project_paths = SnowparkProjectPaths(
            project_root=cli_context.project_root,
        )

        anaconda_packages_manager = AnacondaPackagesManager()

    with metrics.span("cmd.snowpark.build.cleanup.bundle"):
        # Clean up bundle root
        project_paths.remove_up_bundle_root()

    if skip_dependencies:
        with metrics.span("cmd.snowpark.build.validate.requirements"):
            snowpark_entities = get_snowpark_entities(pd)
            _warn_if_skip_dependencies_leaves_no_packages(
                snowpark_entities, project_paths
            )
        with metrics.span("cmd.snowpark.build.cleanup.leftovers"):
            _remove_files_left_by_previous_build(project_paths)
    else:
        with metrics.span("cmd.snowpark.build.validate.requirements"):
            requirements_source = package_utils.resolve_requirements_source(
                requirements_file=project_paths.requirements,
                pyproject_file=project_paths.pyproject,
            )
        if requirements_source:
            with (
                cli_console.phase(
                    f"Resolving dependencies from {requirements_source.file_name}"
                ),
                SecurePath.temporary_directory() as temp_deps_dir,
            ):
                with metrics.span("cmd.snowpark.build.resolve"):
                    anaconda_packages = (
                        AnacondaPackages.empty()
                        if ignore_anaconda
                        else anaconda_packages_manager.find_packages_available_in_snowflake_anaconda()
                    )
                with metrics.span("cmd.snowpark.build.fetch"):
                    download_result = package_utils.download_unavailable_packages(
                        requirements=requirements_source.requirements,
                        target_dir=temp_deps_dir,
                        anaconda_packages=anaconda_packages,
                        skip_version_check=skip_version_check,
                        pip_index_url=index_url,
                    )

                with metrics.span("cmd.snowpark.build.build.dependencies"):
                    log.info(
                        "Checking to see if packages have shared (.so/.dll) libraries..."
                    )
                    if package_utils.detect_and_log_shared_libraries(
                        download_result.downloaded_packages_details
                    ):
                        if not allow_shared_libraries:
                            raise CliError(
                                "Some packages contain shared (.so/.dll) libraries. "
                                "Try again with --allow-shared-libraries."
                            )
                    if download_result.anaconda_packages:
                        anaconda_packages.write_requirements_file_in_snowflake_format(  # type: ignore
                            file_path=project_paths.snowflake_requirements,
                            requirements=download_result.anaconda_packages,
                        )

                    if any(temp_deps_dir.path.iterdir()):
                        dep_artifact = project_paths.get_dependencies_artifact()
                        cli_console.step(f"Creating {dep_artifact.path.name}")
                        zip_dir(
                            source=temp_deps_dir.path,
                            dest_zip=dep_artifact.post_build_path,
                        )
                    else:
                        cli_console.step(f"No external dependencies.")

    artifacts = set()
    with (
        cli_console.phase("Preparing artifacts for source code"),
        metrics.span("cmd.snowpark.build.build.artifacts"),
    ):
        for entity in get_snowpark_entities(pd).values():
            artifacts.update(
                map_path_mapping_to_artifact(project_paths, entity.artifacts)
            )

        if FeatureFlag.ENABLE_SNOWPARK_GLOB_SUPPORT.is_enabled():
            zip_and_copy_artifacts_to_deploy(artifacts, project_paths.bundle_root)
        else:
            for artifact in artifacts:
                artifact.build()

    return MessageResult(f"Build done.")


def _validate_skip_dependencies_is_used_alone(
    ignore_anaconda: bool,
    allow_shared_libraries: bool,
    index_url: Optional[str],
    skip_version_check: bool,
) -> None:
    """The other dependency options configure a resolution that does not happen."""
    dependency_options = {
        "--ignore-anaconda": ignore_anaconda,
        "--allow-shared-libraries": allow_shared_libraries,
        "--index-url": index_url is not None,
        "--skip-version-check": skip_version_check,
    }
    used_options = [option for option, is_used in dependency_options.items() if is_used]
    if used_options:
        raise IncompatibleParametersError(["--skip-dependencies", *used_options])


def _warn_if_skip_dependencies_leaves_no_packages(
    snowpark_entities: SnowparkEntities,
    project_paths: SnowparkProjectPaths,
) -> None:
    # A skipped build writes no requirements.snowflake.txt, so the packages deploy
    # sends are only the ones declared for an artifact repository — or, when the
    # feature flag is on, the ones uses_project_requirements will read from
    # requirements.txt / pyproject.toml. Those entities are not "deployed with no
    # dependencies" when that list is non-empty; they are the pairing with
    # --skip-dependencies. An empty list is still packages=() at deploy, so the
    # warning still fires.
    project_requirement_lines = _project_requirement_lines_for_skip_dependencies(
        snowpark_entities, project_paths
    )
    entities_without_packages = [
        key
        for key, entity in snowpark_entities.items()
        if not _entity_has_packages_after_skip_dependencies(
            entity, project_requirement_lines
        )
    ]
    if entities_without_packages:
        if FeatureFlag.ENABLE_SNOWPARK_ARTIFACT_REPOSITORY_REQUIREMENTS.is_enabled():
            why = (
                "--skip-dependencies does not zip dependencies, and no packages were "
                "found for these entities in requirements.txt, pyproject.toml, or "
                "artifact_repository_packages, so they are deployed with no dependencies "
                "and imports of them fail at runtime. "
            )
            how = (
                "Declare artifact_repository for the entity and list the packages in "
                "requirements.txt or pyproject.toml, or declare artifact_repository_packages "
                "in the project definition."
            )
        else:
            why = (
                "--skip-dependencies reads neither requirements.txt nor pyproject.toml, so "
                "these are deployed with no dependencies and imports of them fail at runtime. "
            )
            how = (
                "Declare artifact_repository and packages in the project definition "
                "to install them from an artifact repository."
            )
        cli_console.warning(
            f"No packages are declared for: {', '.join(entities_without_packages)}. "
            f"{why}{how}"
        )


def _project_requirement_lines_for_skip_dependencies(
    snowpark_entities: SnowparkEntities,
    project_paths: SnowparkProjectPaths,
) -> List[str] | None:
    """Requirements deploy would send for uses_project_requirements entities.

    None when the feature does not apply. A list, possibly empty, when it does —
    empty is packages=() at deploy, not "has packages".
    """
    if not FeatureFlag.ENABLE_SNOWPARK_ARTIFACT_REPOSITORY_REQUIREMENTS.is_enabled():
        return None
    if not any(uses_project_requirements(e) for e in snowpark_entities.values()):
        return None
    requirements_source = package_utils.resolve_requirements_source(
        requirements_file=project_paths.requirements,
        pyproject_file=project_paths.pyproject,
    )
    if not requirements_source or not requirements_source.requirements:
        return []
    return [
        _requirement_line_for_repository(
            getattr(requirement, "declared_line", requirement.line).strip()
        )
        for requirement in requirements_source.requirements
    ]


def _entity_has_packages_after_skip_dependencies(
    entity: ProcedureEntityModel | FunctionEntityModel,
    project_requirement_lines: List[str] | None,
) -> bool:
    if entity.artifact_repository and (
        entity.artifact_repository_packages or entity.packages
    ):
        return True
    return bool(project_requirement_lines) and uses_project_requirements(entity)


def _remove_files_left_by_previous_build(
    project_paths: SnowparkProjectPaths,
) -> None:
    _delete_if_exists(project_paths.snowflake_requirements)
    _delete_if_exists(
        SecurePath(project_paths.get_dependencies_artifact().post_build_path)
    )


def _delete_if_exists(path: SecurePath) -> None:
    if path.path.exists():
        cli_console.step(f"Removing {path.path.name} left by a previous build")
        path.unlink()


def get_snowpark_entities(
    pd: ProjectDefinition,
) -> Dict[str, ProcedureEntityModel | FunctionEntityModel]:
    procedures: Dict[str, ProcedureEntityModel] = pd.get_entities_by_type("procedure")
    functions: Dict[str, FunctionEntityModel] = pd.get_entities_by_type("function")
    snowpark_entities = {**procedures, **functions}
    return snowpark_entities


_EXECUTE_DOCS = CommandDocs(
    related=_SNOWPARK_RELATED,
    usage_notes=(
        plain_text(
            "The ",
            code("snow snowpark execute"),
            " command executes a function or procedure stored in Snowflake. It uses the database defined for the connection.",
        ),
        plain_text(
            "Based on which command shell you use, you might need to wrap the ",
            code("execution_identifier"),
            " argument in quotes, as illustrated in the **Examples** section.",
        ),
    ),
    examples=(
        Example(
            description=plain_text(
                "The following example calls a Snowpark function called ",
                code("hello_function"),
                ":",
            ),
            command="snow snowpark execute function \"hello_function('Olaf')\"",
            output=(
                "+--------------------------------------+\n"
                "| key                    | value       |\n"
                "|------------------------+-------------|\n"
                "| HELLO_FUNCTION('Olaf') | Hello Olaf! |\n"
                "+--------------------------------------+"
            ),
        ),
    ),
)


@app.command("execute", requires_connection=True, docs=_EXECUTE_DOCS)
def execute(
    object_type: SnowparkObject = ObjectTypeArgument,
    execution_identifier: str = execution_identifier_argument(
        "procedure/function", "hello(1, 'world')"
    ),
    **options,
) -> CommandResult:
    """Executes a procedure or function in a specified environment."""
    cursor = SnowparkObjectManager().execute(
        execution_identifier=execution_identifier, object_type=object_type
    )
    return SingleQueryResult(cursor)


_SNOWPARK_OBJECT_ALIAS_DOCS = CommandDocs(
    related=_SNOWPARK_RELATED,
    usage_notes=(plain_text("None."),),
)


@app.command("list", requires_connection=True, docs=_SNOWPARK_OBJECT_ALIAS_DOCS)
def list_(
    object_type: SnowparkObject = ObjectTypeArgument,
    like: str = LikeOption,
    scope: Tuple[str, str] = scope_option(
        help_example="`list function --in database my_db`"
    ),
    in_account: bool = in_account_option_(),
    **options,
):
    """Lists all available procedures or functions."""
    return object_list(
        object_type=object_type.value,
        like=like,
        scope=scope,
        in_account=in_account,
        terse=None,
        limit=None,
        **options,
    )


@app.command("drop", requires_connection=True, docs=_SNOWPARK_OBJECT_ALIAS_DOCS)
def drop(
    object_type: SnowparkObject = ObjectTypeArgument,
    identifier: FQN = IdentifierArgument,
    if_exists: bool = IfExistsOption(),
    **options,
):
    """Drop procedure or function."""
    return object_drop(
        object_type=object_type.value,
        object_name=identifier,
        if_exists=if_exists,
        **options,
    )


@app.command("describe", requires_connection=True, docs=_SNOWPARK_OBJECT_ALIAS_DOCS)
def describe(
    object_type: SnowparkObject = ObjectTypeArgument,
    identifier: FQN = IdentifierArgument,
    **options,
):
    """Provides description of a procedure or function."""
    return object_describe(
        object_type=object_type.value, object_name=identifier, **options
    )


def _get_v2_project_definition(cli_context) -> ProjectDefinitionV2:
    pd = cli_context.project_definition
    if not pd.meets_version_requirement("2"):
        pd = convert_project_definition_to_v2(cli_context.project_root, pd)
    return pd
