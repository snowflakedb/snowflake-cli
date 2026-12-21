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

import errno
import sys
from pathlib import Path
from unittest import mock

import pytest
from snowflake.cli._plugins.skills.manager import (
    AGENT_CLAUDE,
    AGENT_SHARED,
    MANUAL_MARKER_VALUE,
    MARKER_FILENAME,
    NO_SKILLS_ENV,
    SKILL_FILENAME,
    SKILL_NAME,
    SkillActionStatus,
    bundled_skill_content,
    bundled_skill_path,
    install_skills,
    is_claude_code_present,
    is_skills_opt_out_set,
    resolve_skill_targets,
    uninstall_skills,
)
from snowflake.cli.api.secure_path import SecurePath


def test_bundled_skill_has_valid_frontmatter():
    path = bundled_skill_path()
    assert path.is_file()
    content = bundled_skill_content()
    assert content.startswith("---\n")
    assert f"name: {SKILL_NAME}\n" in content
    assert "snow auth login" in content


def test_install_skills_writes_shared_directory_only_without_claude(tmp_path: Path):
    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        report = install_skills(home=tmp_path, version="3.35.0")

    assert not report.disabled
    assert not report.errors
    assert len(report.results) == 1
    result = report.results[0]
    assert result.target == AGENT_SHARED
    assert result.status == SkillActionStatus.INSTALLED

    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    assert result.path == shared_dir
    assert (shared_dir / SKILL_FILENAME).read_text(
        encoding="utf-8"
    ) == bundled_skill_content()
    assert (shared_dir / MARKER_FILENAME).read_text(encoding="utf-8") == "3.35.0\n"
    assert not (tmp_path / ".claude" / "skills" / SKILL_NAME).exists()


def test_install_skills_writes_claude_copy_when_claude_dir_exists(tmp_path: Path):
    (tmp_path / ".claude").mkdir()
    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        report = install_skills(home=tmp_path, version="3.35.0")

    assert [r.target for r in report.results] == [AGENT_SHARED, AGENT_CLAUDE]
    assert all(r.status == SkillActionStatus.INSTALLED for r in report.results)
    claude_dir = tmp_path / ".claude" / "skills" / SKILL_NAME
    assert (claude_dir / SKILL_FILENAME).read_text(
        encoding="utf-8"
    ) == bundled_skill_content()
    assert (claude_dir / MARKER_FILENAME).read_text(encoding="utf-8") == "3.35.0\n"


def test_install_skills_writes_claude_copy_when_claude_on_path(tmp_path: Path):
    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which",
        return_value="/usr/local/bin/claude",
    ):
        assert is_claude_code_present(tmp_path) is True
        report = install_skills(home=tmp_path, version="3.35.0")

    assert [r.target for r in report.results] == [AGENT_SHARED, AGENT_CLAUDE]
    assert all(r.status == SkillActionStatus.INSTALLED for r in report.results)


def test_install_skills_agent_claude_forces_claude_without_detection(tmp_path: Path):
    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        report = install_skills(home=tmp_path, agent=AGENT_CLAUDE, version="3.35.0")

    assert [r.target for r in report.results] == [AGENT_CLAUDE]
    assert report.results[0].status == SkillActionStatus.INSTALLED
    assert (tmp_path / ".claude" / "skills" / SKILL_NAME / SKILL_FILENAME).is_file()
    assert not (tmp_path / ".agents" / "skills" / SKILL_NAME).exists()


def test_resolve_skill_targets_rejects_unknown_agent(tmp_path: Path):
    with pytest.raises(ValueError, match="Unsupported agent"):
        resolve_skill_targets(home=tmp_path, agent="unknown")


def test_install_skills_preserves_unmanaged_user_directory(tmp_path: Path):
    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    shared_dir.mkdir(parents=True)
    custom_skill = shared_dir / SKILL_FILENAME
    custom_skill.write_text("# my custom skill\n", encoding="utf-8")

    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        report = install_skills(home=tmp_path, version="3.35.0")

    assert len(report.results) == 1
    assert report.results[0].status == SkillActionStatus.SKIPPED_UNMANAGED
    assert custom_skill.read_text(encoding="utf-8") == "# my custom skill\n"
    assert not (shared_dir / MARKER_FILENAME).exists()


def test_install_skills_replaces_managed_directory(tmp_path: Path):
    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    shared_dir.mkdir(parents=True)
    (shared_dir / SKILL_FILENAME).write_text("old content\n", encoding="utf-8")
    (shared_dir / MARKER_FILENAME).write_text("3.30.0\n", encoding="utf-8")

    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        report = install_skills(home=tmp_path, version="3.35.0")

    assert report.results[0].status == SkillActionStatus.UPDATED
    assert (shared_dir / SKILL_FILENAME).read_text(
        encoding="utf-8"
    ) == bundled_skill_content()
    assert (shared_dir / MARKER_FILENAME).read_text(encoding="utf-8") == "3.35.0\n"


@pytest.mark.parametrize(
    ("existing_marker", "expected_status"),
    [
        (MANUAL_MARKER_VALUE, SkillActionStatus.UPDATED),
        ("3.34.0", SkillActionStatus.UPDATED),
        ("3.35.0", SkillActionStatus.UP_TO_DATE),
        ("3.36.0", SkillActionStatus.UP_TO_DATE),
        ("not-a-version", SkillActionStatus.UP_TO_DATE),
    ],
)
def test_install_skills_only_if_older_respects_marker_version(
    tmp_path: Path, existing_marker: str, expected_status: SkillActionStatus
):
    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    shared_dir.mkdir(parents=True)
    (shared_dir / SKILL_FILENAME).write_text("old content\n", encoding="utf-8")
    (shared_dir / MARKER_FILENAME).write_text(f"{existing_marker}\n", encoding="utf-8")

    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        report = install_skills(home=tmp_path, version="3.35.0", only_if_older=True)

    assert report.results[0].status == expected_status
    if expected_status == SkillActionStatus.UPDATED:
        assert (shared_dir / MARKER_FILENAME).read_text(encoding="utf-8") == "3.35.0\n"
    else:
        assert (shared_dir / SKILL_FILENAME).read_text(
            encoding="utf-8"
        ) == "old content\n"


@pytest.mark.skipif(
    sys.platform == "win32", reason="Symlinks require privileges on Windows"
)
def test_install_and_uninstall_refuse_to_follow_symlink(tmp_path: Path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / MARKER_FILENAME).write_text("3.30.0\n", encoding="utf-8")
    (outside / SKILL_FILENAME).write_text("keep me\n", encoding="utf-8")

    skills_root = tmp_path / ".agents" / "skills"
    skills_root.mkdir(parents=True)
    (skills_root / SKILL_NAME).symlink_to(outside)

    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        install_report = install_skills(home=tmp_path, version="3.35.0")
        uninstall_report = uninstall_skills(home=tmp_path)

    assert install_report.results[0].status == SkillActionStatus.SKIPPED_UNMANAGED
    assert uninstall_report.results[0].status == SkillActionStatus.SKIPPED_UNMANAGED
    assert (outside / SKILL_FILENAME).read_text(encoding="utf-8") == "keep me\n"


def test_uninstall_skills_removes_only_managed_directories(tmp_path: Path):
    (tmp_path / ".claude").mkdir()
    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        install_skills(home=tmp_path, version="3.35.0")

    # Replace Claude copy with an unmanaged user directory.
    claude_dir = tmp_path / ".claude" / "skills" / SKILL_NAME
    (claude_dir / MARKER_FILENAME).unlink()
    (claude_dir / SKILL_FILENAME).write_text("user owned\n", encoding="utf-8")

    report = uninstall_skills(home=tmp_path)
    by_target = {r.target: r for r in report.results}

    assert by_target[AGENT_SHARED].status == SkillActionStatus.REMOVED
    assert not (tmp_path / ".agents" / "skills" / SKILL_NAME).exists()

    assert by_target[AGENT_CLAUDE].status == SkillActionStatus.SKIPPED_UNMANAGED
    assert (claude_dir / SKILL_FILENAME).read_text(encoding="utf-8") == "user owned\n"


def test_uninstall_skills_handles_missing_directories(tmp_path: Path):
    report = uninstall_skills(home=tmp_path)
    assert [r.target for r in report.results] == [AGENT_SHARED, AGENT_CLAUDE]
    assert all(r.status == SkillActionStatus.SKIPPED_NOT_FOUND for r in report.results)


def test_install_skills_captures_oserror_per_target(tmp_path: Path):
    (tmp_path / ".claude").mkdir()
    with (
        mock.patch(
            "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
        ),
        mock.patch(
            "snowflake.cli._plugins.skills.manager.SecurePath.mkdir",
            side_effect=PermissionError("read-only home"),
        ),
    ):
        report = install_skills(home=tmp_path, version="3.35.0")

    assert len(report.errors) == 2
    assert all(r.status == SkillActionStatus.ERROR for r in report.results)
    assert all("read-only home" in r.detail for r in report.results)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("", False),
        ("0", False),
        ("false", False),
        ("FALSE", False),
        ("no", False),
        ("off", False),
        ("1", True),
        ("true", True),
        ("yes", True),
    ],
)
def test_is_skills_opt_out_set(raw: str, expected: bool):
    assert is_skills_opt_out_set({NO_SKILLS_ENV: raw}) is expected


def test_install_skills_respects_no_skills_opt_out(tmp_path: Path):
    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        report = install_skills(
            home=tmp_path,
            version="3.35.0",
            respect_opt_out=True,
            env={NO_SKILLS_ENV: "1"},
        )

    assert report.disabled is True
    assert report.results == ()
    assert not (tmp_path / ".agents" / "skills" / SKILL_NAME).exists()


def test_install_skills_cleans_up_created_dir_on_skill_write_error_and_retry_succeeds(
    tmp_path: Path,
):
    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME

    def fail_on_skill_write(self: SecurePath, *args, **kwargs):
        if self.name == SKILL_FILENAME:
            self.touch()
            raise OSError(errno.ENOSPC, "No space left on device")
        raise AssertionError(f"Unexpected write to {self}")

    with (
        mock.patch(
            "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
        ),
        mock.patch.object(SecurePath, "write_text", fail_on_skill_write),
    ):
        first = install_skills(home=tmp_path, version="3.35.0")

    assert first.results[0].status == SkillActionStatus.ERROR
    assert "No space left on device" in first.results[0].detail
    assert not shared_dir.exists()

    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        retry = install_skills(home=tmp_path, version="3.35.0")

    assert retry.results[0].status == SkillActionStatus.INSTALLED
    assert (shared_dir / SKILL_FILENAME).read_text(
        encoding="utf-8"
    ) == bundled_skill_content()
    assert (shared_dir / MARKER_FILENAME).read_text(encoding="utf-8") == "3.35.0\n"


def test_install_skills_cleans_up_created_dir_on_marker_write_error_and_retry_succeeds(
    tmp_path: Path,
):
    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    original_write_text = SecurePath.write_text

    def fail_on_marker_write(self: SecurePath, *args, **kwargs):
        if self.name == MARKER_FILENAME:
            raise OSError(errno.ENOSPC, "No space left on device")
        return original_write_text(self, *args, **kwargs)

    with (
        mock.patch(
            "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
        ),
        mock.patch.object(SecurePath, "write_text", fail_on_marker_write),
    ):
        first = install_skills(home=tmp_path, version="3.35.0")

    assert first.results[0].status == SkillActionStatus.ERROR
    assert not shared_dir.exists()

    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        retry = install_skills(home=tmp_path, version="3.35.0")

    assert retry.results[0].status == SkillActionStatus.INSTALLED


def test_install_skills_installs_into_existing_empty_directory(tmp_path: Path):
    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    shared_dir.mkdir(parents=True)

    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        report = install_skills(home=tmp_path, version="3.35.0")

    assert report.results[0].status == SkillActionStatus.INSTALLED
    assert (shared_dir / SKILL_FILENAME).read_text(
        encoding="utf-8"
    ) == bundled_skill_content()
    assert (shared_dir / MARKER_FILENAME).read_text(encoding="utf-8") == "3.35.0\n"


def test_install_skills_cleans_partial_files_in_preexisting_empty_dir_on_error(
    tmp_path: Path,
):
    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    shared_dir.mkdir(parents=True)
    original_write_text = SecurePath.write_text

    def fail_on_marker_write(self: SecurePath, *args, **kwargs):
        if self.name == MARKER_FILENAME:
            raise OSError(errno.ENOSPC, "No space left on device")
        return original_write_text(self, *args, **kwargs)

    with (
        mock.patch(
            "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
        ),
        mock.patch.object(SecurePath, "write_text", fail_on_marker_write),
    ):
        first = install_skills(home=tmp_path, version="3.35.0")

    assert first.results[0].status == SkillActionStatus.ERROR
    assert shared_dir.is_dir()
    assert list(shared_dir.iterdir()) == []

    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        retry = install_skills(home=tmp_path, version="3.35.0")

    assert retry.results[0].status == SkillActionStatus.INSTALLED


def test_install_skills_only_if_older_captures_corrupt_marker_and_continues(
    tmp_path: Path,
):
    (tmp_path / ".claude").mkdir()
    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    shared_dir.mkdir(parents=True)
    (shared_dir / SKILL_FILENAME).write_text("old content\n", encoding="utf-8")
    (shared_dir / MARKER_FILENAME).write_bytes(b"\xff\xfe\x00")

    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        report = install_skills(home=tmp_path, version="3.35.0", only_if_older=True)

    by_target = {r.target: r for r in report.results}
    assert by_target[AGENT_SHARED].status == SkillActionStatus.ERROR
    assert by_target[AGENT_SHARED].detail
    assert by_target[AGENT_CLAUDE].status == SkillActionStatus.INSTALLED
    assert (tmp_path / ".claude" / "skills" / SKILL_NAME / MARKER_FILENAME).read_text(
        encoding="utf-8"
    ) == "3.35.0\n"


def test_uninstall_skills_preserves_extra_user_files_in_managed_directory(
    tmp_path: Path,
):
    with mock.patch(
        "snowflake.cli._plugins.skills.manager.shutil.which", return_value=None
    ):
        install_skills(home=tmp_path, version="3.35.0")

    shared_dir = tmp_path / ".agents" / "skills" / SKILL_NAME
    user_notes = shared_dir / "notes.md"
    user_notes.write_text("# my notes\n", encoding="utf-8")

    report = uninstall_skills(home=tmp_path)
    by_target = {r.target: r for r in report.results}

    assert by_target[AGENT_SHARED].status == SkillActionStatus.REMOVED
    assert not (shared_dir / SKILL_FILENAME).exists()
    assert not (shared_dir / MARKER_FILENAME).exists()
    assert shared_dir.is_dir()
    assert user_notes.read_text(encoding="utf-8") == "# my notes\n"
