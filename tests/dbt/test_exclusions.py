# Copyright (c) 2026 Snowflake Inc.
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

import os
import shutil
import subprocess
import threading
from pathlib import Path
from typing import Optional
from unittest import mock

import pytest
import yaml
from snowflake.cli._plugins.dbt.constants import (
    DBT_PROJECTS_PROFILES_FILENAME,
    DBTIGNORE_FILENAME,
    ENV_FILENAME,
    PROFILES_FILENAME,
)
from snowflake.cli._plugins.dbt.exclusions import (
    DeployExclusions,
    GitignoreMatcher,
    normalize_exclude_path,
    parse_gitignore,
)
from snowflake.cli._plugins.dbt.manager import DBTDeployAttributes, DBTManager
from snowflake.cli.api.exceptions import CliArgumentError, CliError
from snowflake.cli.api.identifiers import FQN
from snowflake.cli.api.secure_path import SecurePath

from tests_common import IS_WINDOWS

STAGE = "@MockDatabase.MockSchema.DBT_PROJECT_TEST_PIPELINE_1757333281_STAGE"


class _UploadCapture(dict):
    """Files PUT during deploy, plus names PUT as a single file (not a dir glob)."""

    def __init__(self) -> None:
        super().__init__()
        self.file_puts: list[str] = []

    def clear(self) -> None:  # noqa: A003
        super().clear()
        self.file_puts.clear()


def _write(root: Path, rel: str, content: str = "x") -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)


@pytest.fixture
def project(dbt_project_path):
    """A dbt project with the kinds of files Huntress prunes before deploying."""
    root = dbt_project_path
    for rel in (
        "models/a.sql",
        "models/b.sql",
        "models/staging/stg.sql",
        "models/scratch.sql",
        "docs/index.md",
        "docs/img/logo.png",
        "integration_tests/dbt_project.yml",
        "integration_tests/models/t.sql",
        "dbt_packages/pkg/macros/m.sql",
        "target/manifest.json",
        "logs/dbt.log",
        "macros/m.sql",
    ):
        _write(root, rel)
    return root


@pytest.fixture
def uploads():
    """Run the real put_recursive and record what each PUT would send.

    Only StageManager.put (the network call) is replaced. Everything before it
    (copy_to_tmp_dir, exclusions, profiles/env.yml handling, the per-directory
    walk in put_recursive) is the real deploy code.
    """
    captured: _UploadCapture = _UploadCapture()
    lock = threading.Lock()

    def fake_put(self, local_path, stage_path, **kwargs):
        path = Path(local_path)
        rel = str(stage_path)[len(STAGE) :].lstrip("/")
        rows = []
        # put_recursive PUTs a directory of visible files; .dbtignore is PUT
        # as a single file because a directory glob skips names that start
        # with a dot.
        if path.is_file():
            captured.file_puts.append(path.name)
            entries = [path]
        else:
            entries = sorted(path.iterdir())
        for entry in entries:
            if not entry.is_file():
                continue
            name = f"{rel}/{entry.name}" if rel else entry.name
            with lock:
                captured[name] = entry.read_text()
            rows.append({"source": entry.name, "target": entry.name})
        cursor = mock.Mock()
        cursor.fetchall.return_value = rows
        return cursor

    with mock.patch(
        "snowflake.cli._plugins.dbt.manager.StageManager.create"
    ), mock.patch(
        "snowflake.cli._plugins.stage.manager.StageManager.put", fake_put
    ), mock.patch(
        "snowflake.cli._plugins.stage.manager.StageManager.connection",
        new_callable=mock.PropertyMock,
    ):
        yield captured


@pytest.fixture
def deploy(
    uploads,
    mock_get_dbt_object_attributes,
    mock_execute_query,
    mock_from_resource,
    mock_validate_role,
):
    def _deploy(
        root: Path,
        profiles_dir: Optional[Path] = None,
        env_dir: Optional[Path] = None,
        **kw,
    ):
        uploads.clear()
        DBTManager().deploy(
            fqn=FQN.from_string("test_project"),
            path=SecurePath(root),
            profiles_path=SecurePath(profiles_dir or root),
            env_file_path=SecurePath(env_dir) if env_dir else None,
            force=False,
            attrs=DBTDeployAttributes(),
            **kw,
        )
        return set(uploads)

    return _deploy


BASE_FILES = {
    "dbt_project.yml",
    PROFILES_FILENAME,
    "models/a.sql",
    "models/b.sql",
    "models/staging/stg.sql",
    "models/scratch.sql",
    "docs/index.md",
    "docs/img/logo.png",
    "integration_tests/dbt_project.yml",
    "integration_tests/models/t.sql",
    "dbt_packages/pkg/macros/m.sql",
    "target/manifest.json",
    "logs/dbt.log",
    "macros/m.sql",
}


class TestDeployUploadsWithoutExclusions:
    def test_no_options_uploads_everything(self, project, deploy):
        assert deploy(project) == BASE_FILES

    def test_empty_options_match_no_options(self, project, deploy, uploads):
        assert deploy(project, exclude=[], exclude_gitignore=False) == BASE_FILES

    def test_gitignore_is_not_applied_without_the_flag(self, project, deploy):
        (project / ".gitignore").write_text("target/\nlogs/\n")
        assert deploy(project) == BASE_FILES


class TestDbtignore:
    """Project-root ``.dbtignore`` is uploaded so the server-side dbt parse can
    apply it. Other names that start with a dot are still not uploaded.
    """

    def test_project_root_dbtignore_is_uploaded(self, project, deploy, uploads):
        contents = "models/ignored/*\n!models/ignored/c.sql\n"
        (project / DBTIGNORE_FILENAME).write_text(contents)
        uploaded = deploy(project)
        assert DBTIGNORE_FILENAME in uploaded
        assert uploaded == BASE_FILES | {DBTIGNORE_FILENAME}
        assert uploads[DBTIGNORE_FILENAME] == contents
        # Connector glob of dir/* skips dotfiles, so deploy PUTs this as a
        # single file rather than relying on put_recursive's directory PUT.
        assert DBTIGNORE_FILENAME in uploads.file_puts

    def test_absent_dbtignore_leaves_upload_unchanged(self, project, deploy):
        assert not (project / DBTIGNORE_FILENAME).exists()
        assert deploy(project) == BASE_FILES

    def test_exclude_dbtignore_skips_upload(self, project, deploy, uploads, capsys):
        (project / DBTIGNORE_FILENAME).write_text("models/scratch.sql\n")
        uploaded = deploy(project, exclude=[DBTIGNORE_FILENAME])
        assert uploaded == BASE_FILES
        assert DBTIGNORE_FILENAME not in uploads.file_puts
        assert "Excluded 1 file" in capsys.readouterr().out

    def test_other_dotfiles_are_not_uploaded(self, project, deploy):
        (project / DBTIGNORE_FILENAME).write_text("models/scratch.sql\n")
        (project / ".gitignore").write_text("target/\n")
        (project / ".env").write_text("SECRET=1\n")
        git_dir = project / ".git"
        git_dir.mkdir()
        (git_dir / "config").write_text("x\n")
        nested = project / "models" / ".hidden.sql"
        nested.write_text("select 1\n")
        uploaded = deploy(project)
        assert DBTIGNORE_FILENAME in uploaded
        assert ".gitignore" not in uploaded
        assert ".env" not in uploaded
        assert ".git/config" not in uploaded
        assert "models/.hidden.sql" not in uploaded

    def test_nested_dbtignore_is_not_uploaded(self, project, deploy):
        (project / "models" / DBTIGNORE_FILENAME).write_text("*.sql\n")
        uploaded = deploy(project)
        assert DBTIGNORE_FILENAME not in uploaded
        assert f"models/{DBTIGNORE_FILENAME}" not in uploaded

    def test_dbtignore_directory_is_not_uploaded(self, project, deploy):
        (project / DBTIGNORE_FILENAME).mkdir()
        (project / DBTIGNORE_FILENAME / "x").write_text("nope\n")
        uploaded = deploy(project)
        assert DBTIGNORE_FILENAME not in uploaded
        assert f"{DBTIGNORE_FILENAME}/x" not in uploaded

    def test_matched_files_are_still_uploaded(self, project, deploy):
        # Local exclusion of .dbtignore-matched files is left to the
        # server-side dbt parse once the file is present on the object.
        (project / DBTIGNORE_FILENAME).write_text("models/scratch.sql\n")
        uploaded = deploy(project)
        assert "models/scratch.sql" in uploaded
        assert DBTIGNORE_FILENAME in uploaded


class TestExplicitExclude:
    def test_folder(self, project, deploy):
        uploaded = deploy(project, exclude=["docs"])
        assert uploaded == BASE_FILES - {"docs/index.md", "docs/img/logo.png"}

    def test_single_file(self, project, deploy):
        uploaded = deploy(project, exclude=["models/scratch.sql"])
        assert uploaded == BASE_FILES - {"models/scratch.sql"}

    def test_repeated_folders_and_a_file(self, project, deploy, capsys):
        uploaded = deploy(
            project,
            exclude=["docs", "integration_tests", "dbt_packages", "models/scratch.sql"],
        )
        assert uploaded == BASE_FILES - {
            "docs/index.md",
            "docs/img/logo.png",
            "integration_tests/dbt_project.yml",
            "integration_tests/models/t.sql",
            "dbt_packages/pkg/macros/m.sql",
            "models/scratch.sql",
        }
        assert "Excluded 6 files" in capsys.readouterr().out

    @pytest.mark.parametrize(
        "spelling", ["docs/", "./docs", "docs/.", "models/../docs", "docs//"]
    )
    def test_path_spellings_are_normalized(self, project, deploy, spelling):
        uploaded = deploy(project, exclude=[spelling])
        assert "docs/index.md" not in uploaded
        assert "models/a.sql" in uploaded

    def test_absolute_path_inside_project(self, project, deploy):
        uploaded = deploy(project, exclude=[str(project / "docs")])
        assert not any(p.startswith("docs/") for p in uploaded)

    def test_nested_folder_only(self, project, deploy):
        uploaded = deploy(project, exclude=["models/staging"])
        assert uploaded == BASE_FILES - {"models/staging/stg.sql"}

    def test_overlapping_and_duplicate_values(self, project, deploy, capsys):
        uploaded = deploy(project, exclude=["docs/img", "docs", "docs", "docs/img"])
        assert uploaded == BASE_FILES - {"docs/index.md", "docs/img/logo.png"}
        # Each file is counted once even when several values cover it.
        assert "Excluded 2 files" in capsys.readouterr().out

    def test_name_is_relative_to_root_not_any_depth(self, project, deploy):
        # Unlike a glob, "dbt_project.yml"-style names are not matched at depth:
        # excluding integration_tests/models leaves models/ alone.
        uploaded = deploy(project, exclude=["integration_tests/models"])
        assert "models/a.sql" in uploaded
        assert "integration_tests/models/t.sql" not in uploaded

    def test_relative_to_project_root_not_cwd(self, project, deploy, monkeypatch):
        monkeypatch.chdir(project / "models")
        uploaded = deploy(project, exclude=["docs"])
        assert "docs/index.md" not in uploaded

    def test_source_directory_is_untouched(self, project, deploy):
        before = sorted(p for p in project.rglob("*"))
        deploy(project, exclude=["docs", "models/scratch.sql"], exclude_gitignore=True)
        assert sorted(p for p in project.rglob("*")) == before

    @pytest.mark.skipif(IS_WINDOWS, reason="symlinks need privileges on Windows")
    def test_symlinked_folder_is_excluded_by_its_project_path(
        self, project, deploy, tmp_path_factory
    ):
        outside = tmp_path_factory.mktemp("shared_macros")
        _write(outside, "shared.sql")
        os.symlink(outside, project / "shared")
        assert "shared/shared.sql" in deploy(project)
        assert "shared/shared.sql" not in deploy(project, exclude=["shared"])

    @pytest.mark.skipif(IS_WINDOWS, reason="symlinks need privileges on Windows")
    def test_symlink_targets_outside_the_project_are_untouched(
        self, project, deploy, tmp_path_factory
    ):
        outside = tmp_path_factory.mktemp("outside")
        _write(outside, "macros/m.sql", "macro")
        _write(outside, "seed.csv", "seed")
        os.symlink(outside / "macros", project / "shared")
        os.symlink(outside / "seed.csv", project / "models" / "seed.csv")
        (project / ".gitignore").write_text("shared/\nseed.csv\n")
        uploaded = deploy(
            project,
            exclude=["shared/m.sql", "models/seed.csv"],
            exclude_gitignore=True,
        )
        assert not {"shared/m.sql", "models/seed.csv"} & uploaded
        assert (outside / "macros" / "m.sql").read_text() == "macro"
        assert (outside / "seed.csv").read_text() == "seed"
        assert (project / "shared").is_symlink()
        assert (project / "models" / "seed.csv").is_symlink()

    @pytest.mark.skipif(IS_WINDOWS, reason="symlinks need privileges on Windows")
    @pytest.mark.parametrize(
        "rule,excluded",
        [
            # Git treats a symlink as a file, so a folder-only rule skips it.
            pytest.param("shared/\n", False, id="dir-rule-keeps-symlink"),
            pytest.param("shared\n", True, id="name-rule-excludes-symlink"),
        ],
    )
    def test_gitignore_treats_symlinked_folder_like_git(
        self, project, deploy, tmp_path_factory, rule, excluded
    ):
        outside = tmp_path_factory.mktemp("outside")
        _write(outside, "m.sql", "macro")
        os.symlink(outside, project / "shared")
        (project / ".gitignore").write_text(rule)
        uploaded = deploy(project, exclude_gitignore=True)
        assert ("shared/m.sql" not in uploaded) is excluded
        assert (outside / "m.sql").read_text() == "macro"


class TestExplicitExcludeErrors:
    @pytest.mark.parametrize(
        "value,message",
        [
            pytest.param("../outside", "outside the project directory", id="parent"),
            pytest.param(
                "models/../../x", "outside the project directory", id="escape"
            ),
            pytest.param(".", "points at the project root", id="root"),
            pytest.param("./", "points at the project root", id="root-slash"),
            pytest.param("", "must not be empty", id="empty"),
            pytest.param("   ", "must not be empty", id="blank"),
            pytest.param("docs\nmodels", "control characters", id="newline"),
            pytest.param(
                "dbt_project.yml",
                "every dbt project object requires",
                id="project-file",
            ),
            pytest.param(
                "./profiles.yml", "the profiles file this deploy uses", id="profiles"
            ),
            pytest.param(".gitignore", "--exclude-gitignore", id="gitignore-file"),
        ],
    )
    def test_rejected_before_any_query(
        self,
        project,
        deploy,
        uploads,
        mock_execute_query,
        mock_validate_role,
        value,
        message,
    ):
        with pytest.raises(CliArgumentError, match=message):
            deploy(project, exclude=["docs", value])
        assert uploads == {}
        mock_execute_query.assert_not_called()
        mock_validate_role.assert_not_called()

    @pytest.mark.parametrize("missing", ["dbt_packages", "models/nope.sql"])
    def test_missing_path_warns_and_deploys(self, project, deploy, capsys, missing):
        # CI checkouts often lack generated folders such as dbt_packages, so a
        # missing path must not fail the deploy. The warning still exposes typos.
        shutil.rmtree(project / "dbt_packages")
        uploaded = deploy(project, exclude=["docs", missing])
        assert uploaded == BASE_FILES - {
            "docs/index.md",
            "docs/img/logo.png",
            "dbt_packages/pkg/macros/m.sql",
        }
        out = capsys.readouterr().out
        assert f"--exclude '{missing}' does not exist in the project" in out
        assert "Excluded 2 files" in out

    def test_case_variant_of_a_required_file_is_rejected(self, project, deploy):
        variant = project / "DBT_PROJECT.YML"
        if not variant.exists():
            # On a case-sensitive file system a hard link simulates macOS and
            # Windows, where DBT_PROJECT.YML and dbt_project.yml are one file.
            os.link(project / "dbt_project.yml", variant)
        with pytest.raises(CliArgumentError, match="would remove dbt_project.yml"):
            deploy(project, exclude=["DBT_PROJECT.YML"])

    def test_distinct_file_differing_only_in_case_can_be_excluded(
        self, project, deploy
    ):
        if (project / "Profiles.yml").exists():
            pytest.skip("needs a case-sensitive file system")
        _write(project, "Profiles.yml", "not the profiles file")
        uploaded = deploy(project, exclude=["Profiles.yml"])
        assert "Profiles.yml" not in uploaded
        assert PROFILES_FILENAME in uploaded

    def test_absolute_path_outside_project(self, project, deploy, tmp_path_factory):
        outside = tmp_path_factory.mktemp("elsewhere")
        with pytest.raises(CliArgumentError, match="outside the project directory"):
            deploy(project, exclude=[str(outside)])

    def test_sibling_with_shared_prefix_is_outside(self, project, deploy):
        sibling = project.parent / (project.name + "_sibling")
        sibling.mkdir()
        with pytest.raises(CliArgumentError, match="outside the project directory"):
            deploy(project, exclude=[str(sibling)])


class TestExcludeGitignore:
    def test_applies_project_root_gitignore(self, project, deploy):
        (project / ".gitignore").write_text(
            "# build output\ntarget/\nlogs/\ndbt_packages/\n*.png\n"
        )
        uploaded = deploy(project, exclude_gitignore=True)
        assert uploaded == BASE_FILES - {
            "target/manifest.json",
            "logs/dbt.log",
            "dbt_packages/pkg/macros/m.sql",
            "docs/img/logo.png",
        }

    def test_negation_re_includes_a_file(self, project, deploy):
        (project / ".gitignore").write_text("models/*.sql\n!models/a.sql\n")
        uploaded = deploy(project, exclude_gitignore=True)
        assert "models/a.sql" in uploaded
        assert "models/b.sql" not in uploaded
        assert "models/staging/stg.sql" in uploaded  # * does not cross "/"

    def test_negation_cannot_re_include_inside_an_excluded_folder(
        self, project, deploy
    ):
        (project / ".gitignore").write_text("docs/\n!docs/index.md\n")
        assert "docs/index.md" not in deploy(project, exclude_gitignore=True)

    def test_folder_contents_pattern_allows_re_including_a_subfolder(
        self, project, deploy
    ):
        (project / ".gitignore").write_text("docs/*\n!docs/img/\n")
        uploaded = deploy(project, exclude_gitignore=True)
        assert "docs/index.md" not in uploaded
        assert "docs/img/logo.png" in uploaded

    def test_anchored_vs_unanchored(self, project, deploy):
        _write(project, "models/target/keep.sql")
        (project / ".gitignore").write_text("/target\n")
        uploaded = deploy(project, exclude_gitignore=True)
        assert "target/manifest.json" not in uploaded
        assert "models/target/keep.sql" in uploaded

        (project / ".gitignore").write_text("target\n")
        uploaded = deploy(project, exclude_gitignore=True)
        assert "models/target/keep.sql" not in uploaded

    def test_directory_only_pattern_does_not_match_a_file(self, project, deploy):
        _write(project, "models/logs")  # a file named logs
        (project / ".gitignore").write_text("logs/\n")
        uploaded = deploy(project, exclude_gitignore=True)
        assert "logs/dbt.log" not in uploaded
        assert "models/logs" in uploaded

    def test_combined_with_explicit_exclude(self, project, deploy, capsys):
        (project / ".gitignore").write_text("target/\n!docs/\n")
        uploaded = deploy(
            project, exclude=["docs", "models/scratch.sql"], exclude_gitignore=True
        )
        # A .gitignore negation never re-includes an explicit --exclude.
        assert uploaded == BASE_FILES - {
            "target/manifest.json",
            "docs/index.md",
            "docs/img/logo.png",
            "models/scratch.sql",
        }
        assert "Excluded 4 files" in capsys.readouterr().out

    def test_missing_gitignore_warns_and_uploads_everything(
        self, project, deploy, capsys
    ):
        assert deploy(project, exclude_gitignore=True) == BASE_FILES
        assert "no .gitignore was found" in capsys.readouterr().out

    @pytest.mark.parametrize(
        "content", ["", "\n\n", "# only a comment\n", "   \n", "!\n", "/\n"]
    )
    def test_empty_or_inert_gitignore_excludes_nothing(
        self, project, deploy, capsys, content
    ):
        (project / ".gitignore").write_text(content)
        assert deploy(project, exclude_gitignore=True) == BASE_FILES
        assert "no .gitignore" not in capsys.readouterr().out

    def test_crlf_and_bom(self, project, deploy):
        (project / ".gitignore").write_bytes(b"\xef\xbb\xbftarget/\r\nlogs/\r\n")
        uploaded = deploy(project, exclude_gitignore=True)
        assert "target/manifest.json" not in uploaded
        assert "logs/dbt.log" not in uploaded

    def test_gitignore_that_is_a_directory_is_an_error(self, project, deploy, uploads):
        (project / ".gitignore").mkdir()
        with pytest.raises(CliError, match="is not a file"):
            deploy(project, exclude_gitignore=True)
        assert uploads == {}

    def test_nested_gitignore_files_are_not_read(self, project, deploy):
        (project / ".gitignore").write_text("target/\n")
        (project / "models" / ".gitignore").write_text("*.sql\n")
        assert "models/a.sql" in deploy(project, exclude_gitignore=True)

    def test_only_source_root_gitignore_is_read(
        self, project, deploy, tmp_path_factory
    ):
        parent = project.parent
        if (parent / ".gitignore").exists():
            pytest.skip("temp parent already has a .gitignore")
        (parent / ".gitignore").write_text("models/\n")
        try:
            assert "models/a.sql" in deploy(project, exclude_gitignore=True)
        finally:
            (parent / ".gitignore").unlink()


class TestExcludeDbtignore:
    """``--exclude-dbtignore`` keeps files listed in the project-root ``.dbtignore``
    out of the upload. It uses the same rules as ``--exclude-gitignore``, and the
    ``.dbtignore`` file itself is still uploaded.
    """

    def test_negation_re_includes_a_file(self, project, deploy, uploads, capsys):
        # snowflake-cli#3185: b.sql must not reach the dbt project object.
        for rel in (
            "models/keep/a.sql",
            "models/ignored/b.sql",
            "models/ignored/c.sql",
        ):
            _write(project, rel)
        contents = "models/ignored/*\n!models/ignored/c.sql\n"
        (project / DBTIGNORE_FILENAME).write_text(contents)
        uploaded = deploy(project, exclude_dbtignore=True)
        assert uploaded == BASE_FILES | {
            "models/keep/a.sql",
            "models/ignored/c.sql",
            DBTIGNORE_FILENAME,
        }
        assert uploads[DBTIGNORE_FILENAME] == contents
        assert "Excluded 1 file" in capsys.readouterr().out

    def test_negation_cannot_re_include_inside_an_excluded_folder(
        self, project, deploy
    ):
        (project / DBTIGNORE_FILENAME).write_text("docs/\n!docs/index.md\n")
        uploaded = deploy(project, exclude_dbtignore=True)
        assert uploaded == BASE_FILES - {"docs/index.md", "docs/img/logo.png"} | {
            DBTIGNORE_FILENAME
        }

    def test_union_with_gitignore(self, project, deploy, capsys):
        # A "!" rule in one ignore file never re-includes what the other excludes.
        (project / ".gitignore").write_text("docs/\ntarget/\n!models/scratch.sql\n")
        (project / DBTIGNORE_FILENAME).write_text(
            "logs/\nmodels/scratch.sql\n!docs/index.md\n"
        )
        uploaded = deploy(project, exclude_gitignore=True, exclude_dbtignore=True)
        assert uploaded == BASE_FILES - {
            "docs/index.md",
            "docs/img/logo.png",
            "target/manifest.json",
            "logs/dbt.log",
            "models/scratch.sql",
        } | {DBTIGNORE_FILENAME}
        assert "Excluded 5 files" in capsys.readouterr().out

    def test_combined_with_explicit_exclude_and_gitignore(
        self, project, deploy, capsys
    ):
        (project / ".gitignore").write_text("target/\n")
        (project / DBTIGNORE_FILENAME).write_text("logs/\n!docs/\n")
        uploaded = deploy(
            project, exclude=["docs"], exclude_gitignore=True, exclude_dbtignore=True
        )
        # A .dbtignore negation never re-includes an explicit --exclude.
        assert uploaded == BASE_FILES - {
            "docs/index.md",
            "docs/img/logo.png",
            "target/manifest.json",
            "logs/dbt.log",
        } | {DBTIGNORE_FILENAME}
        assert "Excluded 4 files" in capsys.readouterr().out

    def test_explicit_exclude_of_dbtignore_still_applies_its_rules(
        self, project, deploy, uploads, capsys
    ):
        (project / DBTIGNORE_FILENAME).write_text("docs/\n")
        uploaded = deploy(project, exclude=[DBTIGNORE_FILENAME], exclude_dbtignore=True)
        assert uploaded == BASE_FILES - {"docs/index.md", "docs/img/logo.png"}
        assert DBTIGNORE_FILENAME not in uploads.file_puts
        assert "Excluded 3 files" in capsys.readouterr().out

    @pytest.mark.parametrize(
        "gitignore,dbtignore,source",
        [
            (".*\n", "docs/\n", ".gitignore"),
            (None, ".dbtignore\ndocs/\n", DBTIGNORE_FILENAME),
            (None, ".*\ndocs/\n", DBTIGNORE_FILENAME),
        ],
    )
    def test_ignore_rules_never_remove_dbtignore(
        self, project, deploy, uploads, capsys, gitignore, dbtignore, source
    ):
        if gitignore is not None:
            (project / ".gitignore").write_text(gitignore)
        (project / DBTIGNORE_FILENAME).write_text(dbtignore)
        uploaded = deploy(
            project, exclude_gitignore=gitignore is not None, exclude_dbtignore=True
        )
        assert DBTIGNORE_FILENAME in uploaded
        assert uploads[DBTIGNORE_FILENAME] == dbtignore
        assert "docs/index.md" not in uploaded
        out = capsys.readouterr().out
        assert f".dbtignore matches a {source} rule but was uploaded anyway" in out

    def test_gitignore_alone_keeps_dbtignore(self, project, deploy, capsys):
        (project / ".gitignore").write_text(".dbtignore\ntarget/\n")
        (project / DBTIGNORE_FILENAME).write_text("docs/\n")
        uploaded = deploy(project, exclude_gitignore=True)
        # Without --exclude-dbtignore its rules are left to the server-side parse.
        assert uploaded == BASE_FILES - {"target/manifest.json"} | {DBTIGNORE_FILENAME}
        assert ".dbtignore matches a .gitignore rule" in capsys.readouterr().out

    def test_required_files_are_still_uploaded(self, project, deploy, capsys):
        (project / DBTIGNORE_FILENAME).write_text("*.yml\n")
        uploaded = deploy(project, exclude_dbtignore=True)
        assert {"dbt_project.yml", PROFILES_FILENAME, DBTIGNORE_FILENAME} <= uploaded
        # Only the root files are required, not every dbt_project.yml.
        assert "integration_tests/dbt_project.yml" not in uploaded
        out = capsys.readouterr().out
        assert "profiles.yml matches a .dbtignore rule" in out
        assert "dbt_project.yml matches a .dbtignore rule" in out

    def test_source_env_yml_is_not_uploaded(self, project, deploy):
        (project / ENV_FILENAME).write_text("env_config: {}\n")
        (project / DBTIGNORE_FILENAME).write_text("env.yml\n")
        assert ENV_FILENAME not in deploy(project, exclude_dbtignore=True)

    def test_env_file_dir_injection_survives(
        self, project, deploy, env_yml_dir, uploads, capsys
    ):
        (project / DBTIGNORE_FILENAME).write_text("env.yml\n")
        deploy(project, env_dir=env_yml_dir, exclude_dbtignore=True)
        assert uploads[ENV_FILENAME] == (env_yml_dir / ENV_FILENAME).read_text()
        assert "matches a .dbtignore rule" not in capsys.readouterr().out

    def test_missing_dbtignore_warns_and_uploads_everything(
        self, project, deploy, capsys
    ):
        assert deploy(project, exclude_dbtignore=True) == BASE_FILES
        assert "no .dbtignore was found" in capsys.readouterr().out

    def test_dbtignore_that_is_a_directory_is_an_error(self, project, deploy, uploads):
        (project / DBTIGNORE_FILENAME).mkdir()
        with pytest.raises(CliError, match="is not a file"):
            deploy(project, exclude_dbtignore=True)
        assert uploads == {}

    def test_nested_dbtignore_files_are_not_read(self, project, deploy):
        (project / DBTIGNORE_FILENAME).write_text("target/\n")
        (project / "models" / DBTIGNORE_FILENAME).write_text("*.sql\n")
        uploaded = deploy(project, exclude_dbtignore=True)
        assert "models/a.sql" in uploaded
        assert "target/manifest.json" not in uploaded

    def test_excludes_never_reports_dbtignore(self, tmp_path):
        exclusions = DeployExclusions(
            source_root=tmp_path,
            dbtignore=GitignoreMatcher(parse_gitignore(".dbtignore\nenv.yml\n")),
        )
        assert exclusions.active
        assert exclusions.excludes(ENV_FILENAME)
        assert not exclusions.excludes(DBTIGNORE_FILENAME)


class TestRequiredFilesAndInjectedFiles:
    def test_gitignored_profiles_file_is_still_uploaded(self, project, deploy, capsys):
        (project / ".gitignore").write_text("profiles.yml\ntarget/\n")
        uploaded = deploy(project, exclude_gitignore=True)
        assert PROFILES_FILENAME in uploaded
        assert "target/manifest.json" not in uploaded
        assert "profiles.yml matches a .gitignore rule" in capsys.readouterr().out

    def test_gitignore_cannot_remove_dbt_project_yml(self, project, deploy, capsys):
        (project / ".gitignore").write_text("*.yml\n")
        uploaded = deploy(project, exclude_gitignore=True)
        assert {"dbt_project.yml", PROFILES_FILENAME} <= uploaded
        assert "integration_tests/dbt_project.yml" not in uploaded

    def test_wildcard_everything_keeps_required_files(self, project, deploy):
        (project / ".gitignore").write_text("*\n")
        assert deploy(project, exclude_gitignore=True) == {
            "dbt_project.yml",
            PROFILES_FILENAME,
        }

    def test_profiles_from_profiles_dir_survive_and_do_not_warn(
        self, project, deploy, capsys, tmp_path_factory, profile
    ):
        profiles_dir = tmp_path_factory.mktemp("profiles")
        (profiles_dir / PROFILES_FILENAME).write_text(yaml.dump(profile))
        (project / ".gitignore").write_text("profiles.yml\n")
        uploaded = deploy(project, profiles_dir=profiles_dir, exclude_gitignore=True)
        assert PROFILES_FILENAME in uploaded
        assert "matches a .gitignore rule" not in capsys.readouterr().out

    def test_redacted_profiles_content_is_what_is_uploaded(
        self, project, deploy, uploads
    ):
        # Redaction drops comments. A comment marker stands in for a
        # credential someone left in a gitignored profiles.yml.
        (project / PROFILES_FILENAME).write_text(
            (project / PROFILES_FILENAME).read_text() + "# REDACTION-MARKER\n"
        )
        (project / ".gitignore").write_text("profiles.yml\n")
        deploy(project, exclude_gitignore=True)
        assert "REDACTION-MARKER" not in uploads[PROFILES_FILENAME]

    @pytest.mark.skipif(IS_WINDOWS, reason="links need privileges on Windows")
    @pytest.mark.parametrize(
        "filename", [PROFILES_FILENAME, DBT_PROJECTS_PROFILES_FILENAME]
    )
    @pytest.mark.parametrize(
        "link", [os.symlink, os.link], ids=["symlink", "hard-link"]
    )
    def test_link_to_an_excluded_profiles_file_is_uploaded_redacted(
        self, project, deploy, uploads, profile, link, filename
    ):
        # The root profiles file is another path to an excluded file under
        # config/. Only the excluded path is removed, so the root file is
        # uploaded and must be redacted like any other uploaded profiles file.
        # A linked profiles.yml loses to dbt_projects_profiles.yml, and a linked
        # dbt_projects_profiles.yml wins over the fixture's profiles.yml.
        if filename == PROFILES_FILENAME:
            (project / DBT_PROJECTS_PROFILES_FILENAME).write_text(yaml.dump(profile))
            (project / PROFILES_FILENAME).unlink()
        _write(
            project,
            f"config/{filename}",
            yaml.dump(profile) + "# REDACTION-MARKER\n",
        )
        link(project / "config" / filename, project / filename)
        uploaded = deploy(project, exclude=[f"config/{filename}"])
        assert f"config/{filename}" not in uploaded
        assert "REDACTION-MARKER" not in uploads[filename]

    @pytest.mark.skipif(IS_WINDOWS, reason="symlinks need privileges on Windows")
    def test_symlink_to_an_excluded_folder_is_uploaded(self, project, deploy):
        _write(project, "config/settings.yml")
        (project / "test").symlink_to("config")
        uploaded = deploy(project, exclude=["config"])
        assert "config/settings.yml" not in uploaded
        assert "test/settings.yml" in uploaded

    def test_excluded_non_winning_profiles_file_is_not_parsed(
        self, project, deploy, profile
    ):
        # dbt_projects_profiles.yml wins. A broken local profiles.yml that is
        # excluded must neither fail the deploy nor be uploaded.
        (project / DBT_PROJECTS_PROFILES_FILENAME).write_text(yaml.dump(profile))
        (project / PROFILES_FILENAME).write_text("key: {{ not yaml\n")
        uploaded = deploy(project, exclude=["profiles.yml"])
        assert DBT_PROJECTS_PROFILES_FILENAME in uploaded
        assert PROFILES_FILENAME not in uploaded

    def test_both_profiles_warning_reflects_exclusion(
        self, project, deploy, capsys, profile
    ):
        (project / DBT_PROJECTS_PROFILES_FILENAME).write_text(yaml.dump(profile))
        deploy(project, exclude=["profiles.yml"])
        out = capsys.readouterr().out
        assert "profiles.yml is excluded from the deployed object" in out
        assert "Both files will be present" not in out

    def test_both_profiles_warning_is_unchanged_without_exclusions(
        self, project, deploy, capsys, profile
    ):
        (project / DBT_PROJECTS_PROFILES_FILENAME).write_text(yaml.dump(profile))
        uploaded = deploy(project)
        assert {DBT_PROJECTS_PROFILES_FILENAME, PROFILES_FILENAME} <= uploaded
        out = capsys.readouterr().out
        assert (
            "Both dbt_projects_profiles.yml and profiles.yml found in the project "
            "root. dbt_projects_profiles.yml takes precedence and will be used for "
            "deployment. Both files will be present in the deployed object."
        ) in out
        assert "Excluded" not in out

    def test_excluded_source_env_yml_is_not_validated_or_uploaded(
        self, project, deploy
    ):
        (project / ENV_FILENAME).write_text("a: 1\na: 2\n")  # duplicate keys
        uploaded = deploy(project, exclude=[ENV_FILENAME])
        assert ENV_FILENAME not in uploaded

    def test_gitignored_source_env_yml_is_not_uploaded(self, project, deploy):
        (project / ENV_FILENAME).write_text("env_config: {}\n")
        (project / ".gitignore").write_text("env.yml\n")
        assert ENV_FILENAME not in deploy(project, exclude_gitignore=True)

    def test_env_file_dir_injection_survives_gitignore(
        self, project, deploy, env_yml_dir, uploads, capsys
    ):
        (project / ".gitignore").write_text("env.yml\n")
        deploy(project, env_dir=env_yml_dir, exclude_gitignore=True)
        assert uploads[ENV_FILENAME] == (env_yml_dir / ENV_FILENAME).read_text()
        assert "matches a .gitignore rule" not in capsys.readouterr().out

    def test_explicit_exclude_of_injected_env_yml_is_an_error(
        self, project, deploy, env_yml_dir
    ):
        (project / ENV_FILENAME).write_text("env_config: {}\n")
        with pytest.raises(CliArgumentError, match="--env-file-dir"):
            deploy(project, env_dir=env_yml_dir, exclude=[ENV_FILENAME])


class TestExcludesPath:
    @pytest.mark.parametrize(
        "explicit,rel,expected",
        [
            pytest.param("env.yml", "env.yml", True, id="same-path"),
            pytest.param("config", "config/env.yml", True, id="inside-folder"),
            pytest.param("mod", "models/a.sql", False, id="name-prefix-is-not-inside"),
            pytest.param("models/a.sql", "models", False, id="parent-not-covered"),
        ],
    )
    def test_covers_paths_not_string_prefixes(self, tmp_path, explicit, rel, expected):
        _write(tmp_path, "env.yml")
        _write(tmp_path, "config/env.yml")
        _write(tmp_path, "models/a.sql")
        (tmp_path / "mod").mkdir()
        exclusions = DeployExclusions(explicit=[Path(explicit)], source_root=tmp_path)
        assert exclusions.excludes(rel) is expected

    @pytest.mark.skipif(IS_WINDOWS, reason="symlinks need privileges on Windows")
    @pytest.mark.parametrize(
        "excluded,link,target,rel",
        [
            pytest.param(
                "config", "test", "config", "test/env.yml", id="link-to-folder"
            ),
            pytest.param(
                "config/env.yml",
                "env.yml",
                "config/env.yml",
                "env.yml",
                id="link-to-file",
            ),
        ],
    )
    def test_symlink_to_an_excluded_path_is_not_excluded(
        self, tmp_path, excluded, link, target, rel
    ):
        # Staging copies a symlink as its own folder or file, and apply()
        # removes only the excluded path, so the link is uploaded.
        _write(tmp_path, "config/env.yml")
        (tmp_path / link).symlink_to(target)
        exclusions = DeployExclusions(explicit=[Path(excluded)], source_root=tmp_path)
        assert not exclusions.excludes(rel)

    @pytest.mark.skipif(IS_WINDOWS, reason="hard links need privileges on Windows")
    def test_hard_link_to_an_excluded_file_is_not_excluded(self, tmp_path):
        _write(tmp_path, "config/env.yml")
        os.link(tmp_path / "config/env.yml", tmp_path / "env.yml")
        exclusions = DeployExclusions(
            explicit=[Path("config/env.yml")], source_root=tmp_path
        )
        assert not exclusions.excludes("env.yml")


class TestNormalizeExcludePath:
    @pytest.mark.parametrize(
        "value,expected",
        [
            ("docs", "docs"),
            ("docs/", "docs"),
            ("./docs/./img", "docs/img"),
            ("a/b/../c", "a/c"),
        ],
    )
    def test_normalizes(self, tmp_path, value, expected):
        assert normalize_exclude_path(value, tmp_path) == Path(expected)


# Each case: .gitignore content, then the tree. The expected result comes from
# git itself, so these check the matcher against the reference implementation.
GITIGNORE_CASES = {
    "basename-any-depth": ("foo\n", ["foo", "a/foo", "a/b/foo/x", "foobar", "a/xfoo"]),
    "anchored-leading-slash": ("/foo\n", ["foo", "a/foo", "a/b/foo"]),
    "anchored-dir": ("/foo\n", ["foo/x", "a/foo/y"]),
    "middle-slash-anchors": ("a/foo\n", ["a/foo", "b/a/foo", "a/foo2"]),
    "middle-slash-dir": ("a/foo\n", ["a/foo/x", "b/a/foo/y"]),
    "dir-only": ("foo/\n", ["foo/x", "a/foo/y", "bar/foo"]),
    "star-no-slash": ("a/*.sql\n", ["a/x.sql", "a/b/x.sql", "a/.sql", "b/a/x.sql"]),
    "question": ("?.md\n", ["a.md", "ab.md", "d/a.md"]),
    "leading-doublestar": ("**/foo\n", ["foo", "a/foo", "a/b/foo", "a/foox"]),
    "doublestar-dir": ("**/foo/bar\n", ["foo/bar", "a/foo/bar", "foo/x/bar"]),
    "trailing-doublestar": ("a/**\n", ["a/x", "a/b/c", "ab/x"]),
    "middle-doublestar": ("a/**/b\n", ["a/b", "a/x/b", "a/x/y/b", "ax/b"]),
    "triple-star": ("a/***/b\n", ["a/b", "a/x/b", "a/x/y/b"]),
    "doublestar-in-name": ("a**b\n", ["ab", "axb", "x/ab", "a/b"]),
    "star-in-dir-segment": ("doc*/\n", ["docs/x", "doc/y", "a/docz/z", "docfile"]),
    "negation-file": ("*.sql\n!keep.sql\n", ["a.sql", "keep.sql", "d/keep.sql"]),
    "negation-in-excluded-dir": ("d/\n!d/keep\n", ["d/keep", "d/x"]),
    "negation-subdir-of-star": ("d/*\n!d/s/\n", ["d/x", "d/s/y", "d/s/z/w"]),
    "re-exclude-after-negation": (
        "*.sql\n!a*.sql\nab.sql\n",
        ["aa.sql", "ab.sql", "b.sql"],
    ),
    "bracket": ("[ab].txt\n", ["a.txt", "b.txt", "c.txt"]),
    "bracket-range-negated": ("[!a-c]x\n", ["ax", "dx", "zx"]),
    "bracket-caret": ("[^a]y\n", ["ay", "by"]),
    "bracket-class": ("[[:digit:]]*.log\n", ["1.log", "a.log", "22x.log"]),
    "bracket-close-first": ("[]a]z\n", ["az", "]z", "bz"]),
    "bracket-unclosed": ("[ab\n", ["[ab", "a", "b"]),
    "bracket-dash-edges": ("[a-]x\n[-b]y\n", ["ax", "-x", "bx", "by", "-y", "ay"]),
    "bracket-escaped-close": ("[\\]a]z\n", ["]z", "az", "bz"]),
    "bracket-reversed-range": ("[z-a]x\n[!z-a]y\n", ["ax", "zx", "ay", "zy"]),
    "bracket-unknown-class": ("[[:nope:]]x\n", ["ax", ":x"]),
    "bare-doublestar": ("**\n!keep\n", ["a", "d/b", "keep"]),
    "doublestar-dir-only": ("a/**/\n", ["a/x", "a/b/y", "a/b/c/z"]),
    "question-not-slash": ("a?b\n", ["a/b", "axb"]),
    "doublestar-escaped-slash": (
        "**\\/foo\na/**\\/b\n",
        ["foo", "x/foo", "x/y/foo", "a/b", "a/x/b", "a/x/y/b"],
    ),
    "escaped-hash": ("\\#notes\n", ["#notes", "notes"]),
    "escaped-bang": ("\\!x\n", ["!x", "x"]),
    "escaped-star": ("a\\*\n", ["a*", "ab"]),
    "trailing-spaces-stripped": ("foo  \n", ["foo", "foo  "]),
    "escaped-trailing-space": ("foo\\ \n", ["foo ", "foo"]),
    "comment-and-blank": ("# foo\n\n  \nbar\n", ["foo", "bar"]),
    "only-slash": ("/\n", ["x", "d/y"]),
    "negated-dir-only": ("*\n!*/\n!*.sql\n", ["a.sql", "d/b.sql", "d/x.txt"]),
    "case-sensitive": ("Foo\n", ["Foo", "foo"]),
    "unicode": ("café/\n", ["café/x", "cafe/x"]),
    "crlf": ("foo\r\nbar\r\n", ["foo", "bar", "baz"]),
    "trailing-backslash": ("foo\\\n", ["foo", "foo\\"]),
    "dot-segments": ("a/./b\n", ["a/b"]),
}


# Files git 2.56.0 lists for each GITIGNORE_CASES entry (`git ls-files --others
# --exclude-standard`). Recorded, so the matcher test gives the same result on
# every machine. test_recorded_results_match_installed_git checks them against
# the git that is installed.
RECORDED_GIT_VERSION = "2.56.0"
GIT_KEPT = {
    "basename-any-depth": ["a/xfoo", "foobar"],
    "anchored-leading-slash": ["a/b/foo", "a/foo"],
    "anchored-dir": ["a/foo/y"],
    "middle-slash-anchors": ["a/foo2", "b/a/foo"],
    "middle-slash-dir": ["b/a/foo/y"],
    "dir-only": ["bar/foo"],
    "star-no-slash": ["a/b/x.sql", "b/a/x.sql"],
    "question": ["ab.md"],
    "leading-doublestar": ["a/foox"],
    "doublestar-dir": ["foo/x/bar"],
    "trailing-doublestar": ["ab/x"],
    "middle-doublestar": ["ax/b"],
    "triple-star": [],
    "doublestar-in-name": ["a/b"],
    "star-in-dir-segment": ["docfile"],
    "negation-file": ["d/keep.sql", "keep.sql"],
    "negation-in-excluded-dir": [],
    "negation-subdir-of-star": ["d/s/y", "d/s/z/w"],
    "re-exclude-after-negation": ["aa.sql"],
    "bracket": ["c.txt"],
    "bracket-range-negated": ["ax"],
    "bracket-caret": ["ay"],
    "bracket-class": ["a.log"],
    "bracket-close-first": ["bz"],
    "bracket-unclosed": ["[ab", "a", "b"],
    "bracket-dash-edges": ["ay", "bx"],
    "bracket-escaped-close": ["bz"],
    "bracket-reversed-range": ["ax", "zy"],
    "bracket-unknown-class": [":x", "ax"],
    "bare-doublestar": ["keep"],
    "doublestar-dir-only": ["a/x"],
    "question-not-slash": ["a/b"],
    "doublestar-escaped-slash": ["a/b", "foo"],
    "escaped-hash": ["notes"],
    "escaped-bang": ["x"],
    "escaped-star": ["ab"],
    "trailing-spaces-stripped": ["foo  "],
    "escaped-trailing-space": ["foo"],
    "comment-and-blank": ["foo"],
    "only-slash": ["d/y", "x"],
    "negated-dir-only": ["a.sql", "d/b.sql"],
    "case-sensitive": ["foo"],
    "unicode": ["cafe/x"],
    "crlf": ["baz"],
    "trailing-backslash": ["foo", "foo\\"],
    "dot-segments": ["a/b"],
}


def _git_kept(root: Path) -> set[str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    subprocess.run(["git", "init", "-q", str(root)], check=True, env=env)
    listed = subprocess.run(
        [
            "git",
            "-c",
            "core.excludesFile=/dev/null",
            "-c",
            "core.quotePath=false",
            "ls-files",
            "-z",
            "--others",
            "--exclude-standard",
        ],
        cwd=root,
        check=True,
        capture_output=True,
        env=env,
    ).stdout.decode("utf-8")
    return {p for p in listed.split("\0") if p and p != ".gitignore"}


def _write_case(root: Path, gitignore: str, files: list[str]) -> None:
    for rel in files:
        _write(root, rel)
    (root / ".gitignore").write_bytes(gitignore.encode("utf-8"))


@pytest.mark.skipif(IS_WINDOWS, reason="file names with \\ and trailing spaces")
@pytest.mark.parametrize("name", GITIGNORE_CASES.keys())
def test_gitignore_matches_git(tmp_path, name):
    gitignore, files = GITIGNORE_CASES[name]
    _write_case(tmp_path, gitignore, files)
    staging = tmp_path.parent / (tmp_path.name + "_staging")
    shutil.copytree(tmp_path, staging)
    (staging / ".gitignore").unlink()
    exclusions = DeployExclusions(
        source_root=tmp_path, gitignore=GitignoreMatcher(parse_gitignore(gitignore))
    )
    exclusions.apply(staging, protected=frozenset())
    kept = {
        Path(dirpath, name).relative_to(staging).as_posix()
        for dirpath, _, names in os.walk(staging)
        for name in names
    }
    assert kept == set(GIT_KEPT[name])


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
@pytest.mark.skipif(IS_WINDOWS, reason="file names with \\ and trailing spaces")
@pytest.mark.parametrize("name", GITIGNORE_CASES.keys())
def test_recorded_results_match_installed_git(tmp_path, name):
    # A failure means the installed git matches this case differently than
    # git RECORDED_GIT_VERSION did. Decide which behavior the matcher should
    # follow, then update GIT_KEPT and the matcher together.
    _write_case(tmp_path, *GITIGNORE_CASES[name])
    assert _git_kept(tmp_path) == set(GIT_KEPT[name])


def test_parse_skips_comments_blanks_and_bare_negation():
    rules = parse_gitignore("# c\n\n!\n   \nfoo\n")
    assert [r.pattern for r in rules] == ["foo"]


def test_reversed_bracket_range_matches_only_its_first_character():
    # git compares the first endpoint literally before it sees the "-", so a
    # reversed range such as [z-a] still matches "z".
    matcher = GitignoreMatcher(parse_gitignore("[z-a]x\n[!z-a]y\n"))
    assert matcher.is_ignored("zx", is_dir=False)
    assert not matcher.is_ignored("ax", is_dir=False)
    assert matcher.is_ignored("ay", is_dir=False)
    assert not matcher.is_ignored("zy", is_dir=False)


class TestDeployCommandOptions:
    @pytest.fixture
    def mock_deploy(self):
        with mock.patch(
            "snowflake.cli._plugins.dbt.manager.DBTManager.deploy"
        ) as _fixture:
            yield _fixture

    def test_defaults_when_options_are_absent(self, runner, project, mock_deploy):
        result = runner.invoke(["dbt", "deploy", "pipe", f"--source={project}"])
        assert result.exit_code == 0, result.output
        kwargs = mock_deploy.call_args.kwargs
        assert kwargs["exclude"] == []
        assert kwargs["exclude_gitignore"] is False
        assert kwargs["exclude_dbtignore"] is False

    def test_exclude_dbtignore_flag(self, runner, project, mock_deploy):
        result = runner.invoke(
            [
                "dbt",
                "deploy",
                "pipe",
                f"--source={project}",
                "--exclude-dbtignore",
                "--exclude-gitignore",
                "--exclude",
                "docs",
            ]
        )
        assert result.exit_code == 0, result.output
        kwargs = mock_deploy.call_args.kwargs
        assert kwargs["exclude_dbtignore"] is True
        assert kwargs["exclude_gitignore"] is True
        assert kwargs["exclude"] == ["docs"]

    def test_exclude_dbtignore_takes_no_value(self, runner, project, mock_deploy):
        result = runner.invoke(
            ["dbt", "deploy", "pipe", f"--source={project}", "--exclude-dbtignore=true"]
        )
        assert result.exit_code == 2
        mock_deploy.assert_not_called()

    def test_repeated_exclude_and_gitignore_flag(self, runner, project, mock_deploy):
        result = runner.invoke(
            [
                "dbt",
                "deploy",
                "pipe",
                f"--source={project}",
                "--exclude",
                "docs",
                "--exclude=integration_tests",
                "--exclude",
                "models/scratch.sql",
                "--exclude-gitignore",
            ]
        )
        assert result.exit_code == 0, result.output
        kwargs = mock_deploy.call_args.kwargs
        assert kwargs["exclude"] == ["docs", "integration_tests", "models/scratch.sql"]
        assert kwargs["exclude_gitignore"] is True

    def test_exclude_requires_a_value(self, runner, project, mock_deploy):
        result = runner.invoke(
            ["dbt", "deploy", "pipe", f"--source={project}", "--exclude"]
        )
        assert result.exit_code == 2
        assert "requires an argument" in result.output
        mock_deploy.assert_not_called()

    def test_exclude_gitignore_takes_no_value(self, runner, project, mock_deploy):
        result = runner.invoke(
            ["dbt", "deploy", "pipe", f"--source={project}", "--exclude-gitignore=true"]
        )
        assert result.exit_code == 2
        mock_deploy.assert_not_called()

    @pytest.mark.parametrize(
        "extra_args,expected_exit_code",
        [([], 1), (["--enhanced-exit-codes"], 2)],
    )
    def test_invalid_exclude_reports_argument_error(
        self, runner, project, mock_connect, extra_args, expected_exit_code
    ):
        result = runner.invoke(
            [
                "dbt",
                "deploy",
                "pipe",
                f"--source={project}",
                "--exclude",
                "../x",
                *extra_args,
            ]
        )
        assert result.exit_code == expected_exit_code, result.output
        assert "outside the project directory" in result.output
        assert mock_connect.mocked_ctx.get_query() == ""
