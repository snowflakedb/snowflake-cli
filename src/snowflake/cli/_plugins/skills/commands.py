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

from enum import Enum
from typing import List, Optional

import typer
from snowflake.cli._app.printing import is_structured_format, print_result
from snowflake.cli._plugins.skills.manager import (
    AGENT_CLAUDE,
    NO_SKILLS_ENV,
    SkillActionStatus,
    SkillOperationReport,
    install_skills,
    uninstall_skills,
)
from snowflake.cli.api.cli_global_context import get_cli_context
from snowflake.cli.api.commands.snow_typer import SnowTyperFactory
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.cli.api.output.types import CommandResult, MessageResult, ObjectResult


class SkillAgent(str, Enum):
    CLAUDE = AGENT_CLAUDE


app = SnowTyperFactory(
    name="skills",
    help="Manages coding agent skills for Snowflake CLI.",
    is_hidden=FeatureFlag.ENABLE_SKILLS_COMMANDS.is_disabled,
)


def _format_install_report(report: SkillOperationReport) -> str:
    if report.disabled:
        return f"Skipped Snowflake CLI skill installation ({NO_SKILLS_ENV} is set)."

    lines: List[str] = []
    for item in report.results:
        if item.status == SkillActionStatus.INSTALLED:
            lines.append(f"Installed Snowflake CLI skill to {item.path}")
        elif item.status == SkillActionStatus.UPDATED:
            lines.append(f"Updated Snowflake CLI skill at {item.path}")
        elif item.status == SkillActionStatus.UP_TO_DATE:
            lines.append(f"Snowflake CLI skill already up to date at {item.path}")
        elif item.status == SkillActionStatus.SKIPPED_UNMANAGED:
            lines.append(f"Skipped {item.path}: {item.detail}")
        elif item.status == SkillActionStatus.ERROR:
            lines.append(f"Failed to install skill to {item.path}: {item.detail}")
    return "\n".join(lines)


def _format_uninstall_report(report: SkillOperationReport) -> str:
    lines: List[str] = []
    for item in report.results:
        if item.status == SkillActionStatus.REMOVED:
            lines.append(f"Removed Snowflake CLI skill from {item.path}")
        elif item.status == SkillActionStatus.SKIPPED_NOT_FOUND:
            lines.append(f"Skipped {item.path}: {item.detail}")
        elif item.status == SkillActionStatus.SKIPPED_UNMANAGED:
            lines.append(f"Skipped {item.path}: {item.detail}")
        elif item.status == SkillActionStatus.ERROR:
            lines.append(f"Failed to remove skill from {item.path}: {item.detail}")
    return "\n".join(lines)


def _emit_report(report: SkillOperationReport, message: str) -> CommandResult:
    if is_structured_format(get_cli_context().output_format):
        result: CommandResult = ObjectResult(report.to_dict())
        if report.errors:
            print_result(result)
            raise typer.Exit(1)
        return result
    if report.errors:
        raise CliError(message)
    return MessageResult(message)


@app.command(
    name="install",
    requires_connection=False,
)
def install(
    agent: Optional[SkillAgent] = typer.Option(
        None,
        "--agent",
        help=(
            "Install the skill for a specific coding agent "
            "(for example, claude) even when auto-detection does not find it."
        ),
    ),
    **options,
) -> CommandResult:
    """Installs the Snowflake CLI skill for coding agents."""
    report = install_skills(
        agent=agent.value if agent else None,
        respect_opt_out=True,
    )
    return _emit_report(report, _format_install_report(report))


@app.command(
    name="uninstall",
    requires_connection=False,
)
def uninstall(
    agent: Optional[SkillAgent] = typer.Option(
        None,
        "--agent",
        help="Uninstall the skill for a specific coding agent.",
    ),
    **options,
) -> CommandResult:
    """Removes Snowflake CLI-managed skills for coding agents."""
    report = uninstall_skills(agent=agent.value if agent else None)
    return _emit_report(report, _format_uninstall_report(report))
