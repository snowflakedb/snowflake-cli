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

import json
from pathlib import Path
from unittest import mock

from snowflake.cli._plugins.skills.manager import (
    MARKER_FILENAME,
    NO_SKILLS_ENV,
    SKILL_FILENAME,
    SKILL_NAME,
    SkillActionStatus,
    SkillOperationReport,
    SkillTargetResult,
)
from snowflake.cli.api.feature_flags import FeatureFlag

from tests_common.feature_flag_utils import with_feature_flags


def test_skills_group_is_hidden_when_feature_flag_is_off(runner):
    result = runner.invoke(["--help"])
    assert result.exit_code == 0, result.output
    assert "Manages coding agent skills" not in result.output


def test_skills_group_is_visible_when_feature_flag_is_on(runner):
    with with_feature_flags({FeatureFlag.ENABLE_SKILLS_COMMANDS: True}):
        result = runner.invoke(["--help"])
    assert result.exit_code == 0, result.output
    assert "skills" in result.output
    assert "Manages coding agent skills" in result.output


def test_skills_install_writes_shared_and_reports_path(runner, tmp_path: Path):
    with (
        mock.patch("pathlib.Path.home", return_value=tmp_path),
        mock.patch(
            "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
        ),
    ):
        result = runner.invoke(["skills", "install"])

    assert result.exit_code == 0, result.output
    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    assert (shared_dir / SKILL_FILENAME).is_file()
    assert (shared_dir / MARKER_FILENAME).is_file()
    assert "Installed Snowflake CLI skill" in result.output


def test_skills_install_agent_claude_forces_claude_copy(runner, tmp_path: Path):
    with (
        mock.patch("pathlib.Path.home", return_value=tmp_path),
        mock.patch(
            "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
        ),
    ):
        result = runner.invoke(["skills", "install", "--agent", "claude"])

    assert result.exit_code == 0, result.output
    claude_dir = tmp_path / ".claude" / "skills" / SKILL_NAME
    assert (claude_dir / SKILL_FILENAME).is_file()
    assert not (tmp_path / ".agents" / "skills" / SKILL_NAME).exists()


def test_skills_install_json_output(runner, tmp_path: Path):
    with (
        mock.patch("pathlib.Path.home", return_value=tmp_path),
        mock.patch(
            "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
        ),
    ):
        result = runner.invoke(["skills", "install", "--format", "JSON"])

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["disabled"] is False
    assert len(payload["results"]) == 1
    assert payload["results"][0]["target"] == "shared"
    assert payload["results"][0]["status"] == "installed"


def test_skills_install_skips_unmanaged_directory(runner, tmp_path: Path):
    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    shared_dir.mkdir(parents=True)
    (shared_dir / SKILL_FILENAME).write_text("custom\n", encoding="utf-8")

    with (
        mock.patch("pathlib.Path.home", return_value=tmp_path),
        mock.patch(
            "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
        ),
    ):
        result = runner.invoke(["skills", "install"])

    assert result.exit_code == 0, result.output
    assert "Skipped" in result.output
    assert (shared_dir / SKILL_FILENAME).read_text(encoding="utf-8") == "custom\n"


def test_skills_install_respects_no_skills_env(runner, tmp_path: Path, monkeypatch):
    monkeypatch.setenv(NO_SKILLS_ENV, "1")
    with mock.patch("pathlib.Path.home", return_value=tmp_path):
        result = runner.invoke(["skills", "install"])

    assert result.exit_code == 0, result.output
    assert NO_SKILLS_ENV in result.output
    assert not (tmp_path / ".agents" / "skills" / SKILL_NAME).exists()


def test_skills_install_returns_nonzero_on_io_error(runner, tmp_path: Path):
    error_report = SkillOperationReport(
        results=(
            SkillTargetResult(
                target="shared",
                path=tmp_path / ".agents" / "skills" / SKILL_NAME,
                status=SkillActionStatus.ERROR,
                detail="permission denied",
            ),
        )
    )
    with mock.patch(
        "snowflake.cli._plugins.skills.commands.install_skills",
        return_value=error_report,
    ):
        result = runner.invoke(["skills", "install"])

    assert result.exit_code == 1
    assert "permission denied" in result.output


def test_skills_uninstall_removes_managed_and_preserves_unmanaged(
    runner, tmp_path: Path
):
    (tmp_path / ".claude").mkdir()
    with (
        mock.patch("pathlib.Path.home", return_value=tmp_path),
        mock.patch(
            "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
        ),
    ):
        install_result = runner.invoke(["skills", "install"])
        assert install_result.exit_code == 0, install_result.output

        # Turn Claude copy into an unmanaged skill.
        claude_dir = tmp_path / ".claude" / "skills" / SKILL_NAME
        (claude_dir / MARKER_FILENAME).unlink()

        uninstall_result = runner.invoke(["skills", "uninstall"])

    assert uninstall_result.exit_code == 0, uninstall_result.output
    assert "Removed Snowflake CLI skill" in uninstall_result.output
    assert "Skipped" in uninstall_result.output
    assert not (tmp_path / ".agents" / "skills" / SKILL_NAME).exists()
    assert (claude_dir / SKILL_FILENAME).is_file()
