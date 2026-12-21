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

"""Install and uninstall the bundled Snowflake CLI coding-agent skill."""

from __future__ import annotations

import logging
import os
import shutil
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

from packaging.version import InvalidVersion, Version
from snowflake.cli.__about__ import VERSION
from snowflake.cli.api.constants import DEFAULT_SIZE_LIMIT_MB
from snowflake.cli.api.exceptions import FileTooLargeError
from snowflake.cli.api.secure_path import SecurePath

log = logging.getLogger(__name__)

SKILL_NAME = "snowflake-cli"
SKILL_FILENAME = "SKILL.md"
MARKER_FILENAME = ".snow-managed"
MANUAL_MARKER_VALUE = "manual"
NO_SKILLS_ENV = "SNOWFLAKE_CLI_NO_SKILLS"

AGENT_SHARED = "shared"
AGENT_CLAUDE = "claude"

_BUNDLED_SKILL_PATH = Path(__file__).parent / "data" / SKILL_NAME / SKILL_FILENAME
_FALSY_VALUES = frozenset({"", "0", "false", "no", "off"})


class SkillActionStatus(str, Enum):
    INSTALLED = "installed"
    UPDATED = "updated"
    UP_TO_DATE = "up_to_date"
    REMOVED = "removed"
    SKIPPED_UNMANAGED = "skipped_unmanaged"
    SKIPPED_NOT_FOUND = "skipped_not_found"
    ERROR = "error"


@dataclass(frozen=True)
class SkillTargetResult:
    target: str
    path: Path
    status: SkillActionStatus
    detail: str = ""

    def to_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "target": self.target,
            "path": str(self.path),
            "status": self.status.value,
        }
        if self.detail:
            payload["detail"] = self.detail
        return payload


@dataclass(frozen=True)
class SkillOperationReport:
    results: Tuple[SkillTargetResult, ...] = field(default_factory=tuple)
    disabled: bool = False

    @property
    def written(self) -> Tuple[SkillTargetResult, ...]:
        return tuple(
            r
            for r in self.results
            if r.status in {SkillActionStatus.INSTALLED, SkillActionStatus.UPDATED}
        )

    @property
    def removed(self) -> Tuple[SkillTargetResult, ...]:
        return tuple(r for r in self.results if r.status == SkillActionStatus.REMOVED)

    @property
    def skipped(self) -> Tuple[SkillTargetResult, ...]:
        return tuple(
            r
            for r in self.results
            if r.status
            in {
                SkillActionStatus.UP_TO_DATE,
                SkillActionStatus.SKIPPED_UNMANAGED,
                SkillActionStatus.SKIPPED_NOT_FOUND,
            }
        )

    @property
    def errors(self) -> Tuple[SkillTargetResult, ...]:
        return tuple(r for r in self.results if r.status == SkillActionStatus.ERROR)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "disabled": self.disabled,
            "results": [r.to_dict() for r in self.results],
        }


def is_skills_opt_out_set(env: Optional[Mapping[str, str]] = None) -> bool:
    """Return True when ``SNOWFLAKE_CLI_NO_SKILLS`` requests skipping skill writes."""
    source = os.environ if env is None else env
    raw = source.get(NO_SKILLS_ENV, "")
    return raw.strip().lower() not in _FALSY_VALUES


def bundled_skill_path() -> Path:
    """Return the path to the bundled ``SKILL.md`` shipped with Snowflake CLI."""
    return _BUNDLED_SKILL_PATH


def bundled_skill_content() -> str:
    """Read the bundled ``SKILL.md`` text."""
    return SecurePath(_BUNDLED_SKILL_PATH).read_text(
        file_size_limit_mb=DEFAULT_SIZE_LIMIT_MB, encoding="utf-8"
    )


def is_claude_code_present(home: Optional[Path] = None) -> bool:
    """Return True when ``claude`` is on PATH or ``~/.claude`` exists."""
    resolved_home = Path.home() if home is None else home
    if shutil.which("claude") is not None:
        return True
    return (resolved_home / ".claude").is_dir()


def resolve_skill_targets(
    home: Optional[Path] = None,
    *,
    agent: Optional[str] = None,
    for_uninstall: bool = False,
) -> List[Tuple[str, Path]]:
    """Resolve ``(target_name, skill_dir)`` pairs to install or uninstall.

    Shared skills live at ``~/.agents/skills/snowflake-cli`` (Cursor, Codex,
    Gemini CLI, GitHub Copilot). Claude Code reads
    ``~/.claude/skills/snowflake-cli`` and is included when Claude Code is
    detected or when ``agent="claude"`` is requested explicitly.
    """
    resolved_home = Path.home() if home is None else home
    shared_dir = resolved_home / ".agents" / "skills" / SKILL_NAME
    claude_dir = resolved_home / ".claude" / "skills" / SKILL_NAME

    if agent == AGENT_CLAUDE:
        return [(AGENT_CLAUDE, claude_dir)]
    if agent is not None:
        raise ValueError(f"Unsupported agent: {agent!r}")

    if for_uninstall:
        return [(AGENT_SHARED, shared_dir), (AGENT_CLAUDE, claude_dir)]

    targets: List[Tuple[str, Path]] = [(AGENT_SHARED, shared_dir)]
    if is_claude_code_present(resolved_home):
        targets.append((AGENT_CLAUDE, claude_dir))
    return targets


def _should_replace_marker(marker_value: str, target_version: str) -> bool:
    """Return True when an existing managed marker should be replaced on refresh."""
    cleaned = marker_value.strip()
    if cleaned == MANUAL_MARKER_VALUE:
        return True
    try:
        return Version(cleaned) < Version(target_version)
    except InvalidVersion:
        return False


def _has_symlink(target_dir: Path) -> bool:
    if target_dir.is_symlink():
        return True
    if (target_dir / SKILL_FILENAME).is_symlink():
        return True
    if (target_dir / MARKER_FILENAME).is_symlink():
        return True
    return False


def _cleanup_failed_install(target_dir: Path, *, created_dir: bool) -> None:
    """Best-effort rollback of a failed fresh install so retries stay clean."""
    for path in (target_dir / SKILL_FILENAME, target_dir / MARKER_FILENAME):
        try:
            if not path.is_symlink():
                SecurePath(path).unlink(missing_ok=True)
        except OSError:
            log.debug("Failed to clean up %s after install error", path, exc_info=True)
    if created_dir:
        try:
            target_dir.rmdir()
        except OSError:
            log.debug(
                "Failed to remove %s after install error", target_dir, exc_info=True
            )


def _install_one(
    target_name: str,
    target_dir: Path,
    skill_text: str,
    *,
    version: str,
    only_if_older: bool,
) -> SkillTargetResult:
    existed = True
    is_managed_update = False
    started_fresh_write = False
    try:
        if _has_symlink(target_dir):
            return SkillTargetResult(
                target=target_name,
                path=target_dir,
                status=SkillActionStatus.SKIPPED_UNMANAGED,
                detail="symlink present; leaving existing skill untouched",
            )

        marker_path = target_dir / MARKER_FILENAME
        existed = target_dir.exists()

        if existed:
            if not target_dir.is_dir():
                return SkillTargetResult(
                    target=target_name,
                    path=target_dir,
                    status=SkillActionStatus.SKIPPED_UNMANAGED,
                    detail=(
                        f"exists without {MARKER_FILENAME} marker; "
                        "leaving user skill untouched"
                    ),
                )
            if marker_path.is_file():
                is_managed_update = True
                if only_if_older:
                    current_marker = SecurePath(marker_path).read_text(
                        file_size_limit_mb=DEFAULT_SIZE_LIMIT_MB, encoding="utf-8"
                    )
                    if not _should_replace_marker(current_marker, version):
                        return SkillTargetResult(
                            target=target_name,
                            path=target_dir,
                            status=SkillActionStatus.UP_TO_DATE,
                            detail=f"managed skill already at {current_marker.strip()}",
                        )
            elif any(target_dir.iterdir()):
                return SkillTargetResult(
                    target=target_name,
                    path=target_dir,
                    status=SkillActionStatus.SKIPPED_UNMANAGED,
                    detail=(
                        f"exists without {MARKER_FILENAME} marker; "
                        "leaving user skill untouched"
                    ),
                )

        if not existed:
            SecurePath(target_dir).mkdir(parents=True, exist_ok=True)

        started_fresh_write = not is_managed_update
        SecurePath(target_dir / SKILL_FILENAME).write_text(
            skill_text, encoding="utf-8", newline="\n"
        )
        SecurePath(marker_path).write_text(
            f"{version}\n", encoding="utf-8", newline="\n"
        )

        status = (
            SkillActionStatus.UPDATED
            if is_managed_update
            else SkillActionStatus.INSTALLED
        )
        return SkillTargetResult(
            target=target_name,
            path=target_dir,
            status=status,
        )
    except (OSError, UnicodeDecodeError, FileTooLargeError) as exc:
        if started_fresh_write or (
            not existed and target_dir.is_dir() and not target_dir.is_symlink()
        ):
            _cleanup_failed_install(target_dir, created_dir=not existed)
        log.debug("Failed to install skill at %s", target_dir, exc_info=True)
        return SkillTargetResult(
            target=target_name,
            path=target_dir,
            status=SkillActionStatus.ERROR,
            detail=str(exc),
        )


def _uninstall_one(target_name: str, target_dir: Path) -> SkillTargetResult:
    try:
        if _has_symlink(target_dir):
            return SkillTargetResult(
                target=target_name,
                path=target_dir,
                status=SkillActionStatus.SKIPPED_UNMANAGED,
                detail="symlink present; leaving existing skill untouched",
            )
        if not target_dir.exists():
            return SkillTargetResult(
                target=target_name,
                path=target_dir,
                status=SkillActionStatus.SKIPPED_NOT_FOUND,
                detail="not installed",
            )
        marker_path = target_dir / MARKER_FILENAME
        if not target_dir.is_dir() or not marker_path.is_file():
            return SkillTargetResult(
                target=target_name,
                path=target_dir,
                status=SkillActionStatus.SKIPPED_UNMANAGED,
                detail=(
                    f"exists without {MARKER_FILENAME} marker; "
                    "leaving user skill untouched"
                ),
            )

        skill_path = target_dir / SKILL_FILENAME
        if skill_path.is_file():
            SecurePath(skill_path).unlink(missing_ok=True)
        SecurePath(marker_path).unlink(missing_ok=True)
        if not any(target_dir.iterdir()):
            target_dir.rmdir()
        return SkillTargetResult(
            target=target_name,
            path=target_dir,
            status=SkillActionStatus.REMOVED,
        )
    except OSError as exc:
        log.debug("Failed to uninstall skill at %s", target_dir, exc_info=True)
        return SkillTargetResult(
            target=target_name,
            path=target_dir,
            status=SkillActionStatus.ERROR,
            detail=str(exc),
        )


def install_skills(
    *,
    home: Optional[Path] = None,
    agent: Optional[str] = None,
    version: str = VERSION,
    only_if_older: bool = False,
    respect_opt_out: bool = False,
    env: Optional[Mapping[str, str]] = None,
) -> SkillOperationReport:
    """Install the bundled Snowflake CLI skill into agent skill directories.

    Never overwrites a non-empty directory that lacks the ``.snow-managed``
    marker. Filesystem errors are captured per target so one failure does not
    abort other targets.
    """
    if respect_opt_out and is_skills_opt_out_set(env):
        return SkillOperationReport(results=(), disabled=True)

    skill_text = bundled_skill_content()
    targets = resolve_skill_targets(home=home, agent=agent)
    results = tuple(
        _install_one(
            target_name,
            target_dir,
            skill_text,
            version=version,
            only_if_older=only_if_older,
        )
        for target_name, target_dir in targets
    )
    return SkillOperationReport(results=results)


def uninstall_skills(
    *,
    home: Optional[Path] = None,
    agent: Optional[str] = None,
) -> SkillOperationReport:
    """Remove only Snowflake CLI-managed skill directories (with ``.snow-managed``)."""
    targets = resolve_skill_targets(home=home, agent=agent, for_uninstall=True)
    results = tuple(
        _uninstall_one(target_name, target_dir) for target_name, target_dir in targets
    )
    return SkillOperationReport(results=results)
