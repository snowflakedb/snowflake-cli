# Copyright (c) 2025 Snowflake Inc.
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

import inspect
import json
import logging
import os
import signal
from contextlib import contextmanager
from typing import Generator, Optional, get_type_hints

import click
import typer
from click import types
from click.shell_completion import CompletionItem
from rich.markup import escape
from snowflake.cli._plugins.dbt.constants import (
    DBT_PROJECTS_PROFILES_FILENAME,
    ENV_FILENAME,
    OUTPUT_COLUMN_NAME,
    PROFILES_FILENAME,
    RESULT_COLUMN_NAME,
)
from snowflake.cli._plugins.dbt.manager import (
    DBTDeployAttributes,
    DBTManager,
    _reject_control_chars,
)
from snowflake.cli._plugins.dbt.run_logs import RunEndedWithoutLogError
from snowflake.cli._plugins.object.command_aliases import add_object_command_aliases
from snowflake.cli._plugins.object.commands import scope_option
from snowflake.cli._plugins.stage.commands import copy as stage_copy
from snowflake.cli.api.cli_global_context import get_cli_context
from snowflake.cli.api.commands.command_docs import (
    DBT_DEPLOY_FORCE_WARNING,
    CommandDocs,
    Example,
    bullet,
    bullet_list,
    code,
    link,
    plain_text,
)
from snowflake.cli.api.commands.decorators import global_options_with_connection
from snowflake.cli.api.commands.flags import identifier_argument, like_option
from snowflake.cli.api.commands.overrideable_parameter import OverrideableOption
from snowflake.cli.api.commands.snow_typer import SnowTyperFactory, SortedTyperGroup
from snowflake.cli.api.console.console import cli_console, write_raw_line
from snowflake.cli.api.constants import ObjectType
from snowflake.cli.api.errno import DBT_UNSUPPORTED_COMMAND
from snowflake.cli.api.exceptions import (
    CliArgumentError,
    CliError,
    DbtUnsupportedCommandError,
)
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.cli.api.identifiers import FQN
from snowflake.cli.api.output.formats import OutputFormat
from snowflake.cli.api.output.types import (
    CommandResult,
    MessageResult,
    QueryResult,
    StreamResult,
)
from snowflake.cli.api.sanitizers import sanitize_for_terminal
from snowflake.cli.api.secure_path import SecurePath
from snowflake.connector import DatabaseError
from snowflake.connector.cursor import SnowflakeCursor

app = SnowTyperFactory(
    name="dbt",
    help="Manages dbt on Snowflake projects.",
)
log = logging.getLogger(__name__)


DBTNameArgument = identifier_argument(sf_object="DBT Project", example="my_pipeline")

# in passthrough commands we need to support that user would either provide the name of dbt object or name of dbt
# command, in which case FQN validation could fail
DBTNameOrCommandArgument = identifier_argument(
    sf_object="DBT Project", example="my_pipeline", click_type=types.StringParamType()
)
DefaultTargetOption = OverrideableOption(
    None,
    "--default-target",
    mutually_exclusive=["unset_default_target"],
)
UnsetDefaultTargetOption = OverrideableOption(
    False,
    "--unset-default-target",
    mutually_exclusive=["default_target"],
)
DefaultEnvironmentOption = OverrideableOption(
    None,
    "--default-env",
    mutually_exclusive=["unset_default_env"],
)
UnsetDefaultEnvironmentOption = OverrideableOption(
    False,
    "--unset-default-env",
    mutually_exclusive=["default_env"],
)

_DBT_BASE_RELATED = (
    link("/developer-guide/snowflake-cli/index"),
    link("/developer-guide/snowflake-cli/command-reference/dbt-commands/overview"),
)

add_object_command_aliases(
    app=app,
    object_type=ObjectType.DBT_PROJECT,
    name_argument=DBTNameArgument,
    like_option=like_option(
        help_example='`list --like "my%"` lists all dbt projects that begin with "my"'
    ),
    scope_option=scope_option(help_example="`list --in database my_db`"),
    ommit_commands=["create"],
    list_docs=CommandDocs(
        related=_DBT_BASE_RELATED
        + (
            link(
                "/developer-guide/snowflake-cli/command-reference/dbt-commands/deploy"
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/dbt-commands/execute/overview"
            ),
            link("/developer-guide/snowflake-cli/data-pipelines/dbt-projects"),
            link("#label-snow" + "cli-snow-dbt-list"),
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dbt list"),
                " command lists all available dbt project objects on Snowflake.",
            ),
        ),
        examples=(
            Example(
                description=plain_text("List all available dbt project objects:"),
                command="snow dbt list",
            ),
            Example(
                description=plain_text(
                    "List dbt project objects in the ",
                    code("product"),
                    " database whose names begin with ",
                    code("JAFFLE"),
                    ":",
                ),
                command="snow dbt list --like JAFFLE% --in database product",
            ),
        ),
    ),
    describe_docs=CommandDocs(
        related=_DBT_BASE_RELATED
        + (
            link("/developer-guide/snowflake-cli/command-reference/dbt-commands/list"),
            link("/developer-guide/snowflake-cli/data-pipelines/dbt-projects"),
            link("#label-snow" + "cli-snow-dbt-deploy"),
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dbt describe"),
                " command describes a dbt project object on Snowflake. It returns "
                "information such as the project name, owner, dbt version and dbt "
                "snowflake version, default versions with their names and aliases, "
                "and ",
                link(
                    "/developer-guide/external-network-access/creating-using-external-network-access",
                    "external access integrations",
                ),
                ".",
            ),
            plain_text(
                "For more information, see ",
                link("/sql-reference/sql/desc-dbt-project"),
                ".",
            ),
        ),
        examples=(
            Example(
                description=plain_text(
                    "The following example describes the dbt project object named ",
                    code("my_dbt_project"),
                    " in Snowflake:",
                ),
                command="snow dbt describe my_dbt_project",
            ),
        ),
    ),
    drop_docs=CommandDocs(
        related=_DBT_BASE_RELATED
        + (
            link("/developer-guide/snowflake-cli/command-reference/dbt-commands/list"),
            link("/developer-guide/snowflake-cli/data-pipelines/dbt-projects"),
            link("#label-snow" + "cli-snow-dbt-deploy"),
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dbt drop"),
                " command deletes a dbt project object in Snowflake.",
            ),
        ),
        examples=(
            Example(
                description=plain_text(
                    "The following example deletes the dbt project object named ",
                    code("my_dbt_project"),
                    " in Snowflake:",
                ),
                command="snow dbt drop my_dbt_project",
            ),
        ),
    ),
)

# Wrapper around `snow stage copy` so dbt copy can carry its own CommandDocs without
# overwriting docs on the shared stage command implementation.
@app.command(
    "copy",
    requires_connection=True,
    docs=CommandDocs(
        related=(
            link("/developer-guide/snowflake-cli/index"),
            link(
                "/developer-guide/snowflake-cli/command-reference/dbt-commands/overview"
            ),
            link("/developer-guide/snowflake-cli/data-pipelines/dbt-projects"),
            link(
                "/developer-guide/snowflake-cli/command-reference/dbt-commands/execute/overview"
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/stage-commands/copy"
            ),
        ),
        usage_notes=(
            plain_text(
                "Use the ",
                code("versions/live"),
                " path to copy files into, out of, or between dbt project objects. "
                "A dbt project object path has the form ",
                code(
                    "snow://dbt/<database>.<schema>.<dbt_project>/versions/live/<path>"
                ),
                ".",
            ),
            plain_text(
                code("snow dbt copy"),
                " moves files between locations. It can persist files in the live "
                "version when that path is the destination. In contrast, repeatable ",
                code("snow dbt execute --import"),
                " options mount files under ",
                code("./imports/<alias>"),
                " only for an execution. For more information, see ",
                link(
                    "/developer-guide/snowflake-cli/command-reference/dbt-commands/execute/overview"
                ),
                ".",
            ),
        ),
        examples=(
            Example(
                description=plain_text("Copy local dbt project files to a stage:"),
                command="snow dbt copy ./models/ @MY_DB.MY_SCHEMA.MY_STAGE/dbt/models/",
            ),
            Example(
                description=plain_text("Copy from one stage to another:"),
                command="snow dbt copy @SOURCE_STAGE/dbt/ @DEST_STAGE/dbt/",
            ),
            Example(
                description=plain_text(
                    "Copy a directory recursively, overwriting existing files:"
                ),
                command=(
                    "snow dbt copy ./project/ @MY_STAGE/dbt/ --recursive --overwrite"
                ),
            ),
            Example(
                description=plain_text(
                    "Copy local model files into a dbt project object's live version:"
                ),
                command=(
                    "snow dbt copy ./models/ \\\n"
                    "  snow://dbt/MY_DB.MY_SCHEMA.MY_DBT_PROJECT/versions/live/models/ \\\n"
                    "  --recursive \\\n"
                    "  --overwrite"
                ),
            ),
            Example(
                description=plain_text(
                    "Copy the live target artifacts to a local directory:"
                ),
                command=(
                    "snow dbt copy \\\n"
                    "  snow://dbt/MY_DB.MY_SCHEMA.MY_DBT_PROJECT/versions/live/target/ \\\n"
                    "  ./target/ \\\n"
                    "  --recursive"
                ),
            ),
            Example(
                description=plain_text(
                    "Copy files from one dbt project object's live version into "
                    "another:"
                ),
                command=(
                    "snow dbt copy \\\n"
                    "  snow://dbt/MY_DB.MY_SCHEMA.SOURCE_PROJECT/versions/live/ \\\n"
                    "  snow://dbt/MY_DB.MY_SCHEMA.DESTINATION_PROJECT/versions/live/imported/"
                ),
            ),
            Example(
                description=plain_text(
                    "Copy target artifacts to another location in the same dbt project "
                    "object's live version:"
                ),
                command=(
                    "snow dbt copy \\\n"
                    "  snow://dbt/MY_DB.MY_SCHEMA.MY_DBT_PROJECT/versions/live/target/ \\\n"
                    "  snow://dbt/MY_DB.MY_SCHEMA.MY_DBT_PROJECT/versions/live/previous_target/"
                ),
            ),
        ),
    ),
    help=(
        "Copies files between local directories, stages, or a dbt project "
        "object's live version. This command behaves exactly like "
        "`snow stage copy`; it's provided as a convenience when working with "
        "dbt project files."
    ),
)
def dbt_copy(*args, **kwargs) -> CommandResult:
    return stage_copy(*args, **kwargs)


_stage_copy_signature = inspect.signature(stage_copy)
_stage_copy_type_hints = get_type_hints(stage_copy)
dbt_copy.__signature__ = _stage_copy_signature.replace(
    parameters=[
        parameter.replace(
            annotation=_stage_copy_type_hints.get(parameter.name, parameter.annotation)
        )
        for parameter in _stage_copy_signature.parameters.values()
    ]
)


def _env_callback(value: Optional[str]) -> Optional[str]:
    return _reject_control_chars(value, "--env")


def _import_callback(value: Optional[list[str]]) -> Optional[list[str]]:
    # Validate each --import value at parse time (before the connection is
    # established) so a malformed value fails fast. Runs the same renderer the
    # SQL builder uses (discarding the result) so validation and rendering can't
    # drift.
    for entry in value or []:
        DBTManager._render_import(entry)  # noqa: SLF001
    return value


def _execute_external_access_integration_callback(
    value: Optional[list[str]],
) -> Optional[list[str]]:
    # Same approach as _import_callback: reuse the SQL renderer so a malformed
    # integration name fails before the connection is established.
    DBTManager._format_external_access_integrations_clause(value)  # noqa: SLF001
    return value


def _default_target_callback(value: Optional[str]) -> Optional[str]:
    return _reject_control_chars(value, "--default-target")


def _default_env_callback(value: Optional[str]) -> Optional[str]:
    return _reject_control_chars(value, "--default-env")


def _git_commit_callback(value: Optional[str]) -> Optional[str]:
    return _reject_control_chars(value, "--git-commit")


def _git_branch_callback(value: Optional[str]) -> Optional[str]:
    return _reject_control_chars(value, "--git-branch")


def _git_url_callback(value: Optional[str]) -> Optional[str]:
    return _reject_control_chars(value, "--git-url")


def _github_actions_git_metadata() -> tuple[
    Optional[str], Optional[str], Optional[str]
]:
    """Auto-detect ``(git_commit, git_branch, git_url)`` from GitHub Actions env vars.

    Best-effort: returns ``(None, None, None)`` on any failure (or when not running
    under GitHub Actions) so auto-detection can never block a deploy — explicit
    ``--git-commit``/``--git-branch``/``--git-url`` flags always take precedence.

    On ``push`` events ``GITHUB_SHA`` / ``GITHUB_REF_NAME`` are the branch-tip
    commit and branch name. On ``pull_request`` events ``GITHUB_SHA`` is an
    ephemeral merge commit (PR branch merged into base) that is not the deployed
    source, so it is never recorded; the commit comes only from the real PR head
    SHA in the event payload (``.pull_request.head.sha``), and the branch from
    ``GITHUB_HEAD_REF``. If the payload can't be read, the commit is left unset
    (``None``) so an explicit ``--git-commit`` can supply it. ``pull_request_target``
    is intentionally not special-cased: it runs in the base-branch context, so its
    ``GITHUB_SHA`` (the base commit) already matches what is deployed.

    The repository URL is derived from ``GITHUB_SERVER_URL``/``GITHUB_REPOSITORY``
    (e.g. ``https://github.com/owner/repo``) and is event-independent.
    """
    if os.getenv("GITHUB_ACTIONS") != "true":
        return None, None, None

    try:
        server_url = (os.getenv("GITHUB_SERVER_URL") or "").rstrip("/")
        repository = os.getenv("GITHUB_REPOSITORY") or ""
        url = f"{server_url}/{repository}" if server_url and repository else None

        if os.getenv("GITHUB_EVENT_NAME") == "pull_request":
            # Feature-branch deploy: the branch is GITHUB_HEAD_REF and the commit is
            # the real PR head SHA from the event payload (GITHUB_SHA here is the
            # ephemeral merge commit). If the payload is unavailable, leave the commit
            # unset so an explicit --git-commit can supply it.
            branch = os.getenv("GITHUB_HEAD_REF") or None
            commit = None
            event_path = os.getenv("GITHUB_EVENT_PATH")
            if event_path and os.path.isfile(event_path):
                with open(event_path, encoding="utf-8") as event_file:
                    payload = json.load(event_file)
                commit = (
                    payload.get("pull_request", {}).get("head", {}).get("sha") or None
                )
        else:
            # push — and everything else, including pull_request_target, which runs in
            # the base-branch context: GITHUB_SHA/GITHUB_REF_NAME are the commit and
            # branch that were actually deployed. On a tag push GITHUB_REF_NAME is the
            # tag (not a branch), so leave the branch unset rather than record a tag.
            commit = os.getenv("GITHUB_SHA") or None
            if os.getenv("GITHUB_REF_TYPE") == "tag":
                branch = None
            else:
                branch = os.getenv("GITHUB_REF_NAME") or None

        return commit, branch, url
    except Exception:
        # Best-effort: never let auto-detection break the deploy.
        cli_console.warning(
            "Could not auto-detect git metadata from the GitHub Actions environment; "
            "last_deployed_from will omit it. Pass --git-commit/--git-branch/--git-url "
            "to set them explicitly."
        )
        return None, None, None


@app.command(
    "deploy",
    requires_connection=True,
    docs=CommandDocs(
        related=(
            link("/developer-guide/snowflake-cli/index"),
            link(
                "/developer-guide/snowflake-cli/command-reference/dbt-commands/overview"
            ),
            link(
                "/developer-guide/snowflake-cli/command-reference/dbt-commands/execute/overview"
            ),
            link("/developer-guide/snowflake-cli/command-reference/dbt-commands/list"),
            link("/developer-guide/snowflake-cli/data-pipelines/dbt-projects"),
            link(
                "/developer-guide/snowflake-cli/data-pipelines/dbt-projects#label-snow"
                + "cli-snow-dbt-deploy"
            ),
        ),
        usage_notes=(
            plain_text(
                "The ",
                code("snow dbt deploy"),
                " command uploads local files to a temporary stage and either creates "
                "a new object or replaces the existing object's live version in a "
                "single operation. A valid dbt project object must contain ",
                code("dbt_project.yml"),
                " and one of the supported profile files:",
            ),
            bullet_list(
                bullet(
                    code("dbt_project.yml"),
                    ": A standard dbt configuration file that specifies the profile "
                    "to use.",
                ),
                bullet(
                    link(
                        "/user-guide/data-engineering/dbt-projects-on-snowflake-best-practices#label-dbt-projects-profiles-file",
                        "dbt_projects_profiles.yml",
                    ),
                    " or ",
                    code("profiles.yml"),
                    ": A dbt connection profile definition referenced in ",
                    code("dbt_project.yml"),
                    ". The selected profile file must define the database, role, "
                    "schema, and type. If both files are present, Snowflake uses ",
                    code("dbt_projects_profiles.yml"),
                    " and ignores ",
                    code("profiles.yml"),
                    " during deployment, compilation, and subsequent commands.",
                ),
                bullet(
                    "By default, dbt Projects on Snowflake uses your target schema (",
                    code("target.schema"),
                    ") specified from your dbt environment or profile. When you "
                    "execute a dbt project object, dbt attempts to create the target "
                    "schema specified in the profile file if it doesn't already exist. "
                    "For more information, see ",
                    link(
                        "/user-guide/data-engineering/dbt-projects-on-snowflake-schema-customization"
                    ),
                    ".",
                ),
            ),
            plain_text(
                "The command uploads every file and folder under ",
                code("--source"),
                " except names that start with a dot, such as ",
                code(".git"),
                ", ",
                code(".env"),
                ", and ",
                code(".venv"),
                ". To leave out other files, use ",
                code("--exclude"),
                ", ",
                code("--exclude-gitignore"),
                ", or both. When files are excluded, the command output shows how "
                "many. These rules apply:",
            ),
            bullet_list(
                bullet(
                    code("--exclude"),
                    " takes a folder or file path relative to the project root (",
                    code("--source"),
                    "), not to the current directory. Pass ",
                    code("--exclude"),
                    " once for each path.",
                ),
                bullet(
                    "An excluded folder is excluded with everything in it. Values are "
                    "paths, not glob patterns. For example, ",
                    code("--exclude docs"),
                    " excludes only the ",
                    code("docs"),
                    " folder at the project root, not every folder named ",
                    code("docs"),
                    ".",
                ),
                bullet(
                    "If an ",
                    code("--exclude"),
                    " path does not exist, the command prints a warning, skips the "
                    "path, and continues the deploy. A CI job can exclude a generated "
                    "folder such as ",
                    code("dbt_packages"),
                    " even when a fresh checkout does not have it.",
                ),
                bullet(
                    code("--exclude-gitignore"),
                    " applies the ",
                    code(".gitignore"),
                    " file in the project root with standard gitignore rules, "
                    "including ",
                    code("!"),
                    " negation, ",
                    code("/"),
                    " anchoring, ",
                    code("**"),
                    ", and a trailing ",
                    code("/"),
                    " for folders. As in git, a file cannot be included again once "
                    "its parent folder is excluded.",
                ),
                bullet(
                    "Only the ",
                    code(".gitignore"),
                    " file in the project root is read. Nested ",
                    code(".gitignore"),
                    " files, ",
                    code(".git/info/exclude"),
                    ", and the global git excludes file are not applied. If the "
                    "project root has no ",
                    code(".gitignore"),
                    " file, the command prints a warning and deploys without "
                    "gitignore filtering.",
                ),
                bullet(
                    "When you combine the two options, an ",
                    code("--exclude"),
                    " path stays excluded even if a ",
                    code(".gitignore"),
                    " negation rule would include it again.",
                ),
                bullet(
                    code("dbt_project.yml"),
                    " and the profiles file that the deploy uses are always uploaded. "
                    "A ",
                    code(".gitignore"),
                    " rule never removes them. If one of them comes from ",
                    code("--source"),
                    " and matches a rule, the command prints a warning. Passing one "
                    "of them to ",
                    code("--exclude"),
                    " is an error.",
                ),
                bullet(
                    "A source ",
                    code("env.yml"),
                    " file that you exclude with either option is not uploaded or "
                    "validated. An ",
                    code("env.yml"),
                    " file from ",
                    code("--env-file-dir"),
                    " is always uploaded, and passing ",
                    code("env.yml"),
                    " to ",
                    code("--exclude"),
                    " together with ",
                    code("--env-file-dir"),
                    " is an error.",
                ),
                bullet(
                    "The command fails before it uploads anything if an ",
                    code("--exclude"),
                    " value is empty, points to the project root, or points outside "
                    "the project, such as ",
                    code("../shared"),
                    ". Passing ",
                    code("--exclude .gitignore"),
                    " is also an error. Use ",
                    code("--exclude-gitignore"),
                    " instead.",
                ),
                bullet(
                    "When auto-compile is enabled, the compile on deploy writes new ",
                    code("target"),
                    " and ",
                    code("logs"),
                    " folders to the dbt project object. These come from the "
                    "compile, not from your upload, so they appear even when you "
                    "exclude your local ",
                    code("target"),
                    " and ",
                    code("logs"),
                    " folders.",
                ),
            ),
            plain_text(
                "A profile defines ",
                code("target"),
                ", ",
                code("outputs"),
                ", and per-output fields such as ",
                code("database"),
                ", ",
                code("role"),
                ", ",
                code("schema"),
                ", ",
                code("warehouse"),
                ", and ",
                code("type: snowflake"),
                ".",
            ),
            plain_text(
                "When ",
                code("snow dbt deploy"),
                " runs in GitHub Actions, Snowflake CLI automatically captures the "
                "commit and branch. For other CI runners, explicitly pass ",
                code("--git-commit"),
                " and ",
                code("--git-branch"),
                " to preserve this source metadata.",
            ),
            DBT_DEPLOY_FORCE_WARNING,
        ),
        examples=(
            Example(
                description=plain_text(
                    "Deploy a dbt project named ", code("jaffle_shop"), ":"
                ),
                command="snow dbt deploy jaffle_shop",
            ),
            Example(
                description=plain_text(
                    "Deploy a project with automatic compilation disabled. Useful for ",
                    link(
                        "/user-guide/data-engineering/dbt-projects-on-snowflake-slim-ci-defer-to-prod",
                        "optimizing Slim CI workflows",
                    ),
                    ":",
                ),
                command="snow dbt deploy jaffle_shop --no-auto-compile",
            ),
            Example(
                description=plain_text(
                    "Deploy from a CI runner and record the source commit and branch. "
                    "Snowflake CLI captures this information automatically when "
                    "deploying from GitHub Actions:"
                ),
                command=(
                    "snow dbt deploy jaffle_shop \\\n"
                    '  --git-commit "<commit_sha>" \\\n'
                    '  --git-branch "<branch_name>"'
                ),
            ),
            Example(
                description=plain_text(
                    "Deploy a project named ",
                    code("jaffle_shop"),
                    " from a specified directory, using a profile file from a "
                    "separate directory:",
                ),
                command=(
                    "snow dbt deploy jaffle_shop --source /path/to/dbt/directory "
                    "--profiles-dir ~/my_profiles/"
                ),
            ),
            Example(
                description=plain_text(
                    "Deploy a project named ",
                    code("jaffle_shop"),
                    " from a specified directory, supplying a profile file from "
                    "outside the project, setting a default target, and enabling ",
                    link(
                        "/developer-guide/external-network-access/creating-using-external-network-access",
                        "external access integrations",
                    ),
                    ":",
                ),
                command=(
                    "snow dbt deploy jaffle_shop --source /path/to/dbt/directory \\\n"
                    "  --profiles-dir ~/my_profiles/ \\\n"
                    "  --default-target dev \\\n"
                    "  --external-access-integration dbthub-integration \\\n"
                    "  --external-access-integration github-integration"
                ),
            ),
            Example(
                description=plain_text(
                    "Deploy a project named ",
                    code("jaffle_shop"),
                    " and set a specific dbt runtime version:",
                ),
                command="snow dbt deploy jaffle_shop --dbt-version '1.11.11'",
            ),
            Example(
                description=plain_text(
                    "Deploy a project named ",
                    code("jaffle_shop"),
                    ", pull in an ",
                    code("env.yml"),
                    " file from a separate directory, and set the default environment "
                    "for compilation and later executions:",
                ),
                command=(
                    "snow dbt deploy jaffle_shop --source /path/to/dbt/directory \\\n"
                    "  --env-file-dir /path/to/env/directory \\\n"
                    "  --default-env prod"
                ),
            ),
            Example(
                description=plain_text(
                    "Deploy a project named ",
                    code("jaffle_shop"),
                    " and leave the ",
                    code("docs"),
                    " and ",
                    code("integration_tests"),
                    " folders and one model file out of the upload:",
                ),
                command=(
                    "snow dbt deploy jaffle_shop \\\n"
                    "  --exclude docs \\\n"
                    "  --exclude integration_tests \\\n"
                    "  --exclude models/scratch.sql"
                ),
            ),
            Example(
                description=plain_text(
                    "Deploy a project named ",
                    code("jaffle_shop"),
                    ", leave out the files that the project-root ",
                    code(".gitignore"),
                    " file matches, and also leave out the ",
                    code("docs"),
                    " folder:",
                ),
                command="snow dbt deploy jaffle_shop --exclude-gitignore --exclude docs",
            ),
        ),
    ),
)
def deploy_dbt(
    name: FQN = DBTNameArgument,
    source: Optional[str] = typer.Option(
        help="Path to directory containing dbt files to deploy. Defaults to current working directory.",
        show_default=False,
        default=None,
    ),
    profiles_dir: Optional[str] = typer.Option(
        help=(
            f"Path to directory containing {PROFILES_FILENAME} or "
            f"{DBT_PROJECTS_PROFILES_FILENAME} (the latter takes precedence and "
            "is staged under its own name). Defaults to directory provided in "
            "--source or current working directory"
        ),
        show_default=False,
        default=None,
    ),
    env_file_dir: Optional[str] = typer.Option(
        help=(
            f"Path to directory containing {ENV_FILENAME}. If provided, the file is "
            f"injected into the deployed project root, overwriting any {ENV_FILENAME} "
            f"present in --source."
        ),
        show_default=False,
        default=None,
    ),
    exclude: list[str] = typer.Option(
        [],
        "--exclude",
        show_default=False,
        help="Folder or file in the project to leave out of the upload, as a path "
        "relative to the project root, e.g. docs or models/scratch.sql. "
        "Repeatable: pass --exclude once per path. An excluded folder is "
        "excluded with everything in it. A path that does not exist prints a "
        "warning and is skipped. Excluded files are not uploaded to the dbt "
        "project object.",
    ),
    exclude_gitignore: bool = typer.Option(
        False,
        "--exclude-gitignore",
        show_default=False,
        help="Leave out files matched by the .gitignore file in the project root. "
        "Only the project-root .gitignore is read. dbt_project.yml and the "
        "profiles file used for the deploy are always uploaded. Can be combined "
        "with --exclude.",
    ),
    force: Optional[bool] = typer.Option(
        False,
        help="Recreates the dbt project object with CREATE OR REPLACE DBT PROJECT. This removes all existing versions and run history.",
    ),
    default_target: Optional[str] = DefaultTargetOption(
        help="Default target for the dbt project. Mutually exclusive with --unset-default-target.",
        callback=_default_target_callback,
    ),
    unset_default_target: Optional[bool] = UnsetDefaultTargetOption(
        help="Unset the default target for the dbt project. Mutually exclusive with --default-target.",
    ),
    default_env: Optional[str] = DefaultEnvironmentOption(
        help=(
            f"Default environment for the dbt project. "
            f"Selects the environment block from {ENV_FILENAME} that the project "
            f"compiles and executes with by default. "
            f"Mutually exclusive with --unset-default-env."
        ),
        callback=_default_env_callback,
    ),
    unset_default_env: Optional[bool] = UnsetDefaultEnvironmentOption(
        help="Unset the default environment for the dbt project. Mutually exclusive with --default-env.",
    ),
    external_access_integrations: Optional[list[str]] = typer.Option(
        None,
        "--external-access-integration",
        show_default=False,
        help="External access integration for the dbt project. Repeatable. With "
        "auto-compile enabled, Snowflake uses it to run dbt deps during deploy.",
    ),
    install_local_deps: Optional[bool] = typer.Option(
        False,
        "--install-local-deps",
        show_default=False,
        help="Sets EXTERNAL_ACCESS_INTEGRATIONS = () on the dbt project. Snowflake still runs dbt deps at compile; Hub or Git packages in packages.yml still need network access.",
    ),
    dbt_version: Optional[str] = typer.Option(
        None,
        "--dbt-version",
        show_default=False,
        help="dbt Core version to use for the project, for example '1.10.15'. Full list of supported versions can be found at https://docs.snowflake.com/en/user-guide/data-engineering/dbt-projects-on-snowflake-dbt-core-versions",
    ),
    default_writeback: Optional[bool] = typer.Option(
        None,
        "--default-writeback/--no-default-writeback",
        show_default=False,
        help="Set the writeback default persisted on the dbt project. Omit to leave "
        "the existing setting unchanged.",
    ),
    auto_compile: Optional[bool] = typer.Option(
        None,
        "--auto-compile/--no-auto-compile",
        show_default=False,
        help="Set whether the dbt project is compiled on deploy; persisted on the "
        "project and applied to subsequent deploys until changed. Omit to leave the "
        "existing setting unchanged.",
    ),
    git_commit: Optional[str] = typer.Option(
        None,
        "--git-commit",
        show_default=False,
        help="Git commit hash to record in last_deployed_from metadata when deploying from a stage that isn't a Git repository stage (for example, the SnowCLI temporary stage). In GitHub Actions it is auto-detected when not provided.",
        hidden=not FeatureFlag.ENABLE_DBT_GIT_METADATA.is_enabled(),
        callback=_git_commit_callback,
    ),
    git_branch: Optional[str] = typer.Option(
        None,
        "--git-branch",
        show_default=False,
        help="Git branch name to record in last_deployed_from metadata when deploying from a stage that isn't a Git repository stage (for example, the SnowCLI temporary stage). In GitHub Actions it is auto-detected when not provided.",
        hidden=not FeatureFlag.ENABLE_DBT_GIT_METADATA.is_enabled(),
        callback=_git_branch_callback,
    ),
    git_url: Optional[str] = typer.Option(
        None,
        "--git-url",
        show_default=False,
        help="Git repository URL to record in last_deployed_from metadata when deploying from a stage that isn't a Git repository stage (for example, the SnowCLI temporary stage). In GitHub Actions it is auto-detected from GITHUB_SERVER_URL and GITHUB_REPOSITORY when not provided.",
        hidden=not FeatureFlag.ENABLE_DBT_GIT_METADATA.is_enabled(),
        callback=_git_url_callback,
    ),
    **options,
) -> CommandResult:
    """Upload local dbt project files and create or update a dbt project object on Snowflake."""
    project_path = SecurePath(source) if source is not None else SecurePath.cwd()
    profiles_dir_path = SecurePath(profiles_dir) if profiles_dir else project_path
    env_file_path = SecurePath(env_file_dir) if env_file_dir else None

    if not FeatureFlag.ENABLE_DBT_GIT_METADATA.is_enabled():
        git_commit = None
        git_branch = None
        git_url = None
    elif git_commit is None or git_branch is None or git_url is None:
        # Explicit flags take precedence; only auto-detect when there's a gap to
        # fill, so we never do needless work (or warn about auto-detection) when the
        # caller already passed all three values.
        auto_commit, auto_branch, auto_url = _github_actions_git_metadata()
        detected = []
        if git_commit is None and auto_commit is not None:
            git_commit = auto_commit
            detected.append(f"commit {auto_commit}")
        if git_branch is None and auto_branch is not None:
            git_branch = auto_branch
            detected.append(f"branch {auto_branch}")
        if git_url is None and auto_url is not None:
            git_url = auto_url
            detected.append(f"url {auto_url}")
        if detected:
            cli_console.message(
                "Auto-detected git metadata from the GitHub Actions environment ("
                + ", ".join(detected)
                + "); pass --git-commit/--git-branch/--git-url to override."
            )

    attrs = DBTDeployAttributes(
        default_target=default_target,
        unset_default_target=unset_default_target,
        default_env=default_env,
        unset_default_env=unset_default_env,
        external_access_integrations=external_access_integrations,
        install_local_deps=install_local_deps,
        dbt_version=dbt_version,
        default_writeback=default_writeback,
        auto_compile=auto_compile,
        git_commit=git_commit,
        git_branch=git_branch,
        git_url=git_url,
    )
    return QueryResult(
        DBTManager().deploy(
            name,
            path=project_path.resolve(),
            profiles_path=profiles_dir_path.resolve(),
            env_file_path=env_file_path.resolve() if env_file_path else None,
            force=force,
            attrs=attrs,
            exclude=exclude,
            exclude_gitignore=exclude_gitignore,
        )
    )


@app.command(
    "logs",
    requires_connection=True,
    hidden=not FeatureFlag.ENABLE_DBT_LOGS.is_enabled(),
    docs=CommandDocs(
        related=_DBT_BASE_RELATED
        + (
            link(
                "/developer-guide/snowflake-cli/command-reference/dbt-commands/execute/overview"
            ),
        ),
        usage_notes=(
            plain_text(
                "Prints the log of a dbt project execution, identified by its query "
                "ID. Without ",
                code("--follow"),
                ", the execution must have finished, and the command prints the "
                "same log as ",
                code("SYSTEM$GET_DBT_LOG"),
                ".",
            ),
            plain_text(
                "With ",
                code("--follow"),
                ", the command streams the log of a running execution until it "
                "finishes, and prints the log of a finished one. Use ",
                code("--from-offset"),
                " to start the stream partway into the log, for example to resume "
                "a stream that stopped.",
            ),
            plain_text(
                "Reading the log requires MONITOR on the dbt project the execution "
                "came from.",
            ),
        ),
        examples=(
            Example(
                description=plain_text("Save the log of a finished execution:"),
                command="snow dbt logs 01b2c3d4-0000-1111-0000-000123456789 > ./dbt.log",
            ),
            Example(
                description=plain_text("Stream the log of a running execution:"),
                command="snow dbt logs 01b2c3d4-0000-1111-0000-000123456789 --follow",
            ),
            Example(
                description=plain_text(
                    "Resume a lost stream from the value its error message printed, "
                    "appending to a file:"
                ),
                command=(
                    "snow dbt logs 01b2c3d4-0000-1111-0000-000123456789 --follow "
                    "--from-offset MV8xOjE1ODYx >> ./dbt.log"
                ),
            ),
        ),
    ),
)
def logs(
    query_id: str = typer.Argument(
        ...,
        help="Query ID of the dbt project execution, as printed by "
        "`snow dbt execute --run-async`.",
        show_default=False,
        hidden=not FeatureFlag.ENABLE_DBT_LOGS.is_enabled(),
    ),
    follow: bool = typer.Option(
        False,
        "--follow",
        help="Stream the log while the execution runs, until it finishes.",
        hidden=not FeatureFlag.ENABLE_DBT_LOGS.is_enabled(),
    ),
    from_offset: Optional[str] = typer.Option(
        None,
        "--from-offset",
        show_default=False,
        help="Byte offset in the log to start streaming from, or the value a lost "
        "stream printed. Requires --follow.",
        hidden=not FeatureFlag.ENABLE_DBT_LOGS.is_enabled(),
    ),
    **options,
) -> CommandResult:
    """Prints the log of a dbt project execution."""
    if from_offset is not None and not follow:
        raise CliArgumentError("--from-offset requires --follow.")
    if from_offset is not None and from_offset.startswith("-"):
        raise CliArgumentError("--from-offset must not be negative.")
    manager = DBTManager()
    if not follow:
        return MessageResult(manager.get_run_log(query_id))
    return StreamResult(
        MessageResult(line) for line in manager.follow_run_log(query_id, from_offset)
    )


# Name of the single handler registered on the execute group. Every command
# name resolves to it; see DbtExecuteGroup.get_command.
PASSTHROUGH_COMMAND_NAME = "dbt-command"

# Where DbtExecuteGroup.resolve_command leaves the command the user typed.
TYPED_COMMAND_META_KEY = "snowflake.cli.dbt.execute.typed_command"

SUPPORTED_COMMANDS_DOCS_URL = (
    "https://docs.snowflake.com/en/user-guide/data-engineering/"
    "dbt-projects-on-snowflake-supported-commands"
)


class DbtExecuteGroup(SortedTyperGroup):
    """``snow dbt execute`` forwards any subcommand straight through to dbt.

    The CLI keeps no allow-list of dbt commands: whatever command the user
    types after the project name is passed through and validated server-side by
    ``EXECUTE DBT PROJECT``, which enforces its own ``DBT_ALLOWED_COMMANDS`` list
    and returns a clear "not supported" error for anything it rejects. A single
    passthrough handler backs every command name; the command actually typed is
    kept in ``ctx.meta`` for the handler to read.
    """

    # Commands we recognize. They drive tab completion, and they are the only
    # command names that appear in telemetry and the connector application
    # name. get_command still accepts any name, so this list can lag the
    # backend without blocking anything.
    KNOWN_COMMANDS = (
        "build",
        "check",
        "clean",
        "clone",
        "compile",
        "debug",
        "deps",
        "deps_compile",
        "docs",
        "list",
        "ls",
        "parse",
        "retry",
        "run",
        "run-operation",
        "seed",
        "show",
        "snapshot",
        "source",
        "test",
    )

    def get_command(self, ctx: click.Context, name: str) -> Optional[click.Command]:
        # Forward every real command name to the passthrough handler instead of
        # raising "No such command", so commands the CLI doesn't know about reach
        # the backend rather than being rejected locally. Look the handler up by
        # name (rather than "the only registered command") so this can never
        # silently misroute if another command is ever registered on this group.
        # Option-like tokens (e.g. "--help", "-h") must still return None so
        # Click's group help fallback keeps working; dbt commands are never flags.
        if name.startswith("-") or self._is_rejected_token(name):
            return None
        return self.commands.get(PASSTHROUGH_COMMAND_NAME)

    @staticmethod
    def _is_rejected_token(name: str) -> bool:
        # The backend reads an empty, padded or bare "dbt" command as an empty
        # args string and runs `dbt run`, so these never reach it.
        return name != name.strip() or name in ("", "dbt")

    def resolve_command(
        self, ctx: click.Context, args: list[str]
    ) -> tuple[Optional[str], Optional[click.Command], list[str]]:
        # Click treats tokens such as " " as option-like and prints group help with
        # exit 0. Fail them explicitly so a script with an empty $CMD gets exit 2.
        if (
            args
            and not ctx.resilient_parsing
            and not args[0].startswith("-")
            and self._is_rejected_token(args[0])
        ):
            ctx.fail(f"No such command {args[0]!r}.")
        name, command, remaining_args = super().resolve_command(ctx, args)
        if command is None:
            return name, command, remaining_args
        # Click names the sub-context after the typed token, and that name ends
        # up in ctx.command_path, which telemetry and the connector application
        # name are built from. Keep free-form text out of both by naming the
        # context after the handler unless the token is a command we know.
        ctx.meta[TYPED_COMMAND_META_KEY] = name
        if name not in self.KNOWN_COMMANDS:
            name = PASSTHROUGH_COMMAND_NAME
        return name, command, remaining_args

    def shell_complete(
        self, ctx: click.Context, incomplete: str
    ) -> list[CompletionItem]:
        hints = [
            CompletionItem(command)
            for command in self.KNOWN_COMMANDS
            if command.startswith(incomplete)
        ]
        return hints + super().shell_complete(ctx, incomplete)


dbt_execute_app = SnowTyperFactory(
    name="execute",
    help="Execute a dbt command on Snowflake. The command after the project "
    "name and everything following it are passed through to dbt and validated "
    "by Snowflake. For the commands Snowflake supports, see "
    f"{SUPPORTED_COMMANDS_DOCS_URL}."
    + (
        " In the TABLE and PLAIN formats, the dbt log is printed while the run "
        "goes on. Other formats print only its result."
        if FeatureFlag.ENABLE_DBT_LOGS.is_enabled()
        else ""
    ),
    subcommand_metavar="DBT_COMMAND",
    group_class=DbtExecuteGroup,
)
app.add_typer(dbt_execute_app)


@dbt_execute_app.callback()
@global_options_with_connection
def before_callback(
    name: str = DBTNameOrCommandArgument,
    run_async: Optional[bool] = typer.Option(
        False, help="Run dbt command asynchronously and check it's result later."
    ),
    dbt_version: Optional[str] = typer.Option(
        None,
        "--dbt-version",
        show_default=False,
        help="dbt Core version to use for execution (ephemeral, does not change project configuration). Full list of supported versions can be found at https://docs.snowflake.com/en/user-guide/data-engineering/dbt-projects-on-snowflake-dbt-core-versions",
    ),
    environment: Optional[str] = typer.Option(
        None,
        "--env",
        show_default=False,
        callback=_env_callback,
        help="Selects the target environment from env.yml at execution time. "
        "Use 'NO_ENV' to skip env.yml entirely.",
    ),
    env_vars: Optional[str] = typer.Option(
        None,
        "--env-vars",
        show_default=False,
        help="Environment variable overrides as a YAML/JSON object, e.g. "
        '\'{"DBT_FOO": "1", "DBT_BAR": "2"}\'. '
        "Values must be strings; numbers, booleans, null, nested objects, "
        "and arrays are rejected (quote scalars, e.g. 'DBT_FOO: \"1\"'). "
        "Keys must be uppercase, start with 'DBT_', and contain only "
        "letters, digits, and underscores. Variables with the "
        "DBT_ENV_SECRET_ prefix are accepted but appear in the SQL text "
        "and query history; to avoid that, use the secrets: block in "
        "env.yml.",
    ),
    use_shell_env_vars: bool = typer.Option(
        False,
        "--use-shell-env-vars",
        show_default=False,
        help="Forward exported shell environment variables with uppercase "
        "names starting with DBT_ (excluding the DBT_ENV_SECRET_ prefix) as "
        "ENV_VARS=(); non-uppercase or otherwise invalid names are skipped. "
        "Overridden by --env-vars on collisions. WARNING: forwarded values "
        "are embedded as literals in the query and appear in Snowflake query "
        "history. Never put credentials, tokens, passwords, or other "
        "confidential data in shell environment variables with the DBT_ "
        "prefix.",
    ),
    writeback: Optional[bool] = typer.Option(
        None,
        "--writeback/--no-writeback",
        show_default=False,
        help="Whether to write dbt results back for this run. Must be placed before "
        "the dbt command. Omit to use the project's default.",
    ),
    imports: list[str] = typer.Option(
        [],
        "--import",
        show_default=False,
        callback=_import_callback,
        help="Stage contents to import into the run, as an IMPORTS clause. "
        "Repeatable. Each value is a stage path (@stage/s1), a dbt snow URL "
        "(snow://dbt/db.schema.project/versions/live), or a SYSTEM$ function "
        "(e.g. SYSTEM$DBT_GET_LAST_RUN_TARGET('proj')) — optionally with "
        '"as folder" (an ASCII name of letters, digits, underscores, and '
        "hyphens). Single-quote a value that contains spaces, e.g. "
        "'@\"my stage\"/dir'.",
    ),
    external_access_integrations: list[str] = typer.Option(
        [],
        "--external-access-integration",
        show_default=False,
        callback=_execute_external_access_integration_callback,
        help="External access integration for this run, as an "
        "EXTERNAL_ACCESS_INTEGRATIONS clause. Repeatable. Use it when the dbt "
        "command needs network access during execution, for example deps on a "
        "project deployed with --no-auto-compile.",
    ),
    **options,
):
    """Handles global options passed before the command and takes pipeline name to be accessed through child context later."""
    pass


# A single passthrough handler backs every dbt command. DbtExecuteGroup routes
# any subcommand name to it. It is hidden so it stays out of help, completion,
# `snow --structure` and the generated docs.
@dbt_execute_app.command(
    name=PASSTHROUGH_COMMAND_NAME,
    hidden=True,
    requires_connection=False,
    requires_global_options=False,
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
    help="Execute a dbt command on Snowflake. Command name and all parameters following it will be passed over to dbt.",
    add_help_option=False,
)
def _dbt_execute(
    ctx: typer.Context,
) -> CommandResult:
    dbt_cli_args = ctx.args
    dbt_command = ctx.meta.get(TYPED_COMMAND_META_KEY, ctx.info_name)
    name = FQN.from_string(ctx.parent.params["name"])
    run_async = ctx.parent.params["run_async"]
    dbt_version = ctx.parent.params.get("dbt_version")
    environment = ctx.parent.params.get("environment")
    env_vars = ctx.parent.params.get("env_vars")
    use_shell_env_vars = ctx.parent.params.get("use_shell_env_vars", False)
    writeback = ctx.parent.params.get("writeback")
    imports = ctx.parent.params.get("imports")
    external_access_integrations = ctx.parent.params.get("external_access_integrations")
    execute_args = (
        dbt_command,
        name,
        run_async,
        dbt_version,
        environment,
        env_vars,
        *dbt_cli_args,
    )

    def run(submit_async: bool = run_async):
        with _unsupported_command_as_usage_error(ctx):
            return DBTManager().execute(
                dbt_command,
                name,
                submit_async,
                *execute_args[3:],
                use_shell_env_vars=use_shell_env_vars,
                writeback=writeback,
                imports=imports,
                external_access_integrations=external_access_integrations,
            )

    if run_async is True:
        result = run()
        message = f"Command submitted. You can check the result with `snow sql -q \"select execution_status from table(information_schema.query_history_by_user()) where query_id in ('{result.sfqid}');\"`"
        if FeatureFlag.ENABLE_DBT_LOGS.is_enabled():
            message += f"\nYou can run snow dbt logs {result.sfqid} --follow to stream its log."
        return MessageResult(message)

    if _streams_live_log():
        submitted = run(submit_async=True)
        return StreamResult(
            _execute_with_live_log(DBTManager(), submitted.sfqid, dbt_command, ctx)
        )

    if FeatureFlag.ENABLE_DBT_LOGS.is_enabled():
        log.debug(
            "Not printing the dbt log: the %s format prints only the result",
            get_cli_context().output_format.value,
        )
    with cli_console.spinner() as spinner:
        spinner.add_task(
            description=f"Executing 'dbt {escape(sanitize_for_terminal(dbt_command))}'",
            total=None,
        )
        result = run()

        metrics = get_cli_context().metrics
        with metrics.span("cmd.dbt.execute.fetch"):
            try:
                with metrics.span("cmd.dbt.execute.fetch.columns"):
                    columns = [column.name for column in result.description]
                    success_column_index = columns.index(RESULT_COLUMN_NAME)
                    stdout_column_index = columns.index(OUTPUT_COLUMN_NAME)
            except ValueError:
                raise CliError("Malformed server response")
            try:
                with metrics.span("cmd.dbt.execute.fetch.rows"):
                    is_success, output = [
                        (row[success_column_index], row[stdout_column_index])
                        for row in result
                    ][-1]
            except IndexError:
                raise CliError("No data returned from server")

        if is_success is True:
            return MessageResult(output)
        else:
            raise CliError(output)


def _streams_live_log() -> bool:
    """Whether a synchronous execution prints its log while it runs.

    Only for output meant to be read, not for JSON or CSV.
    """
    return (
        FeatureFlag.ENABLE_DBT_LOGS.is_enabled()
        and get_cli_context().output_format
        in (
            OutputFormat.TABLE,
            OutputFormat.PLAIN,
        )
    )


@contextmanager
def _cancel_run_on_sigint(dbt_manager: DBTManager, query_id: str):
    """On Ctrl+C, cancels the run ``query_id``, then raises ``KeyboardInterrupt``.

    A signal handler, like the connector's, since Ctrl+C can land anywhere,
    including in a log read that blocks, or between the items of a generator.
    A second Ctrl+C exits at once.
    """

    def handler(signum, frame):
        signal.signal(signal.SIGINT, signal.default_int_handler)
        _cancel_run(dbt_manager, query_id)
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGINT, handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, previous)


def _cancel_run(dbt_manager: DBTManager, query_id: str) -> None:
    safe_id = sanitize_for_terminal(query_id)
    try:
        reply = dbt_manager.cancel(query_id).fetchone()[0]
    except Exception:  # noqa: BLE001 — still exit on Ctrl+C
        log.debug("Cancelling dbt run %s failed", query_id, exc_info=True)
        write_raw_line(
            f"Could not cancel dbt run {safe_id}, which may still be running. "
            f"Cancel it with: SELECT SYSTEM$CANCEL_QUERY('{safe_id}');"
        )
        return
    # The cancel takes effect asynchronously, and a run that already ended is
    # not cancelled, so the reply is shown rather than a "cancelled".
    cli_console.stderr_warning(
        f"Requested cancellation of dbt run {safe_id}. "
        f"Snowflake replied: {sanitize_for_terminal(str(reply))}"
    )


@contextmanager
def _unsupported_command_as_usage_error(ctx: typer.Context):
    """Reports a dbt command Snowflake rejects as a usage error (exit code 2).

    The server rejects unknown commands before running anything, the same way
    a CLI-side check would. An asynchronous run reports it with its result.
    """
    try:
        yield
    except DatabaseError as err:
        if err.errno == DBT_UNSUPPORTED_COMMAND:
            raise DbtUnsupportedCommandError(
                f"{sanitize_for_terminal(err.raw_msg)} For the commands Snowflake supports, see "
                f"{SUPPORTED_COMMANDS_DOCS_URL}.",
                ctx=ctx.parent,
            ) from err
        raise


def _execute_with_live_log(
    dbt_manager: DBTManager, query_id: str, dbt_command: str, ctx: typer.Context
) -> Generator[CommandResult, None, None]:
    """Prints the log of the execution ``query_id`` as it runs, then its outcome.

    The log is only a view of the run: if it fails, a warning says so and the
    run's output is printed once it finishes, as without the log.

    Ctrl+C cancels the run, which the connector only does while submitting it.
    """
    with _cancel_run_on_sigint(
        dbt_manager, query_id
    ), _unsupported_command_as_usage_error(ctx):
        yield from _follow_run(dbt_manager, query_id, dbt_command)


def _follow_run(
    dbt_manager: DBTManager, query_id: str, dbt_command: str
) -> Generator[CommandResult, None, None]:
    cli_console.plain_message(
        f"dbt query id: {query_id}.\nYou can run snow dbt logs {query_id} --follow in another session"
    )
    streamed = False
    printed_any = False
    try:
        for line in dbt_manager.follow_run_log(query_id, None, wait_for_run=True):
            printed_any = True
            yield MessageResult(line)
        # An empty log showed nothing, so the run's output is printed instead.
        streamed = printed_any
    except RunEndedWithoutLogError:
        log.debug("dbt run %s ended before its log was found", query_id)
    except Exception as error:  # noqa: BLE001 — the run goes on whatever its log does
        log.debug("dbt run log of %s stopped", query_id, exc_info=True)
        reason = str(error).rstrip(".")
        cli_console.stderr_warning(
            f"Stopped showing the log of dbt run {sanitize_for_terminal(query_id)}: "
            f"{reason}. The run goes on, and its output is printed when it finishes."
        )
    if streamed:
        is_success, _ = _execution_outcome(dbt_manager.wait_for_result(query_id))
        if not is_success:
            raise CliError(
                f"dbt {sanitize_for_terminal(dbt_command)} failed. See the log above, "
                "or print it with "
                f"snow dbt logs {sanitize_for_terminal(query_id)}."
            )
        return
    with cli_console.spinner() as spinner:
        spinner.add_task(
            description=f"Executing 'dbt {escape(sanitize_for_terminal(dbt_command))}'",
            total=None,
        )
        is_success, output = _execution_outcome(dbt_manager.wait_for_result(query_id))
    if not is_success:
        raise CliError(output)
    yield MessageResult(output)


def _execution_outcome(result: SnowflakeCursor) -> tuple[object, str]:
    """The success flag and the output of an execution's result."""
    metrics = get_cli_context().metrics
    with metrics.span("cmd.dbt.execute.fetch"):
        try:
            with metrics.span("cmd.dbt.execute.fetch.columns"):
                columns = [column.name for column in result.description]
                success_column_index = columns.index(RESULT_COLUMN_NAME)
                stdout_column_index = columns.index(OUTPUT_COLUMN_NAME)
        except ValueError:
            raise CliError("Malformed server response")
        try:
            with metrics.span("cmd.dbt.execute.fetch.rows"):
                return [
                    (row[success_column_index], row[stdout_column_index])
                    for row in result
                ][-1]
        except IndexError:
            raise CliError("No data returned from server")
