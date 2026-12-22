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

import pytest
import yaml
from snowflake.cli._plugins.snowpark.models import Requirement, RequirementWithFiles
from snowflake.cli._plugins.snowpark.package.anaconda_packages import AnacondaPackages
from snowflake.cli._plugins.snowpark.package_utils import (
    DownloadUnavailablePackagesResult,
)
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.connector import ProgrammingError

from tests_common.feature_flag_utils import with_feature_flags
from tests_common.span_assert import CompletedSpans, span

CANARY = "canary_secret_xyz123"
PREFIX = "cmd.snowpark.build."
INVALID_V2_YML = "definition_version: '2'\nnot_a_field: true\n"
ANACONDA = (
    "snowflake.cli._plugins.snowpark.commands.AnacondaPackagesManager"
    ".find_packages_available_in_snowflake_anaconda"
)
DOWNLOAD = (
    "snowflake.cli._plugins.snowpark.commands.package_utils"
    ".download_unavailable_packages"
)
DELETE_PREVIOUS = "snowflake.cli._plugins.snowpark.commands._delete_if_exists"
ARTIFACT_BUILD = (
    "snowflake.cli._plugins.snowpark.snowpark_project_paths.ArtifactOldBuild.build"
)

VALIDATE_PROJECT = "cmd.snowpark.build.validate.project"
CLEANUP_BUNDLE = "cmd.snowpark.build.cleanup.bundle"
VALIDATE_REQUIREMENTS = "cmd.snowpark.build.validate.requirements"
CLEANUP_LEFTOVERS = "cmd.snowpark.build.cleanup.leftovers"
RESOLVE = "cmd.snowpark.build.resolve"
FETCH = "cmd.snowpark.build.fetch"
DEPENDENCIES = "cmd.snowpark.build.build.dependencies"
ARTIFACTS = "cmd.snowpark.build.build.artifacts"
REMOVE_BUNDLE = (
    "snowflake.cli._plugins.snowpark.commands.SnowparkProjectPaths"
    ".remove_up_bundle_root"
)


def _privileges_error(msg: str = "Insufficient privileges") -> ProgrammingError:
    return ProgrammingError(msg=msg, errno=3001)


def _dependency_tree():
    return (
        span(VALIDATE_PROJECT),
        span(CLEANUP_BUNDLE),
        span(VALIDATE_REQUIREMENTS),
        span(RESOLVE),
        span(FETCH),
        span(DEPENDENCIES),
        span(ARTIFACTS),
    )


def _skip_dependencies_tree():
    return (
        span(VALIDATE_PROJECT),
        span(CLEANUP_BUNDLE),
        span(VALIDATE_REQUIREMENTS),
        span(CLEANUP_LEFTOVERS),
        span(ARTIFACTS),
    )


def _messages(mocked_ctx) -> list[dict]:
    batch = mocked_ctx._telemetry.try_add_log_to_batch  # noqa: SLF001
    return [call.args[0].to_dict()["message"] for call in batch.call_args_list]


def _build(runner, *args: str):
    return runner.invoke(["snowpark", "build", *args])


def _write_v2_project(
    directory: Path,
    *,
    entity: str = "func1",
    artifact: str = "app.py",
    requirement: str | None = "snowflake-snowpark-python",
    write_artifact: bool = True,
) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "snowflake.yml").write_text(
        yaml.dump(
            {
                "definition_version": "2",
                "entities": {
                    entity: {
                        "identifier": {"name": entity},
                        "handler": "app.func1_handler",
                        "returns": "string",
                        "signature": [{"name": "a", "type": "string"}],
                        "runtime": "3.10",
                        "stage": "dev_deployment",
                        "artifacts": [{"src": artifact, "dest": "my_snowpark_project"}],
                        "type": "function",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    if write_artifact:
        (directory / artifact).write_text("def func1_handler(a):\n    return a\n")
    if requirement is not None:
        (directory / "requirements.txt").write_text(f"{requirement}\n")
    return directory


@pytest.fixture
def mock_download():
    with mock.patch(
        DOWNLOAD, return_value=DownloadUnavailablePackagesResult()
    ) as fixture:
        yield fixture


@pytest.fixture
def mock_anaconda():
    with mock.patch(ANACONDA, return_value=AnacondaPackages.empty()) as fixture:
        yield fixture


# ── Success paths ─────────────────────────────────────────────────────


def test_default_emits_every_phase(
    mock_anaconda, mock_download, mock_connect, runner, project_directory
):
    with project_directory("snowpark_functions_v2"):
        result = _build(runner)
    assert result.exit_code == 0, result.output
    mock_anaconda.assert_called_once()
    mock_download.assert_called_once()

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_dependency_tree())
    spans.assert_clean()


def test_ignore_anaconda_keeps_resolve(
    mock_download, mock_connect, runner, project_directory
):
    with project_directory("snowpark_functions_v2"):
        result = _build(runner, "--ignore-anaconda")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_dependency_tree())
    spans.assert_clean()


def test_skip_version_check_keeps_the_same_tree(
    mock_anaconda, mock_download, mock_connect, runner, project_directory
):
    with project_directory("snowpark_functions_v2"):
        result = _build(runner, "--skip-version-check")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_dependency_tree())
    spans.assert_clean()


def test_skip_dependencies_emits_leftovers_instead_of_resolve(
    mock_anaconda, mock_download, mock_connect, runner, project_directory
):
    with project_directory("snowpark_functions_v2"):
        result = _build(runner, "--skip-dependencies")
    assert result.exit_code == 0, result.output
    mock_anaconda.assert_not_called()
    mock_download.assert_not_called()

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_skip_dependencies_tree())
    spans.assert_clean()


def test_no_dependency_file_skips_resolve_fetch_and_dependencies(
    mock_anaconda, mock_download, mock_connect, runner, project_directory
):
    with project_directory("snowpark_functions_v2") as project_dir:
        (project_dir / "requirements.txt").unlink()
        result = _build(runner)
    assert result.exit_code == 0, result.output
    mock_anaconda.assert_not_called()
    mock_download.assert_not_called()

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE_PROJECT),
        span(CLEANUP_BUNDLE),
        span(VALIDATE_REQUIREMENTS),
        span(ARTIFACTS),
    )
    spans.assert_clean()


def test_glob_support_keeps_the_same_tree(
    mock_download, mock_connect, runner, project_directory
):
    with (
        with_feature_flags({FeatureFlag.ENABLE_SNOWPARK_GLOB_SUPPORT: True}),
        project_directory("snowpark_functions_v2"),
    ):
        result = _build(runner, "--ignore-anaconda")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_dependency_tree())
    spans.assert_clean()


def test_skip_dependencies_with_another_flag_emits_no_command_spans(
    mock_connect, runner, project_directory
):
    with project_directory("snowpark_functions_v2"):
        result = _build(runner, "--skip-dependencies", "--ignore-anaconda")
    assert result.exit_code != 0, result.output
    assert "incompatible" in result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly()


# ── Failure paths ─────────────────────────────────────────────────────


def test_invalid_project_definition_fails_validate(
    mock_connect, runner, temporary_directory
):
    Path("snowflake.yml").write_text(INVALID_V2_YML, encoding="utf-8")

    result = _build(runner)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx)
    command = spans.prefix(PREFIX)
    command.assert_exactly(span(VALIDATE_PROJECT))
    command.assert_error(VALIDATE_PROJECT, "SchemaValidationError")
    spans.assert_error("core.project.validate", "SchemaValidationError")
    spans.assert_parent("core.project.validate", "core.project.render")


def test_invalid_pyproject_fails_validate_requirements(
    mock_connect, runner, project_directory
):
    with project_directory("snowpark_pyproject_dependencies") as project_dir:
        (project_dir / "pyproject.toml").write_text("[project\n", encoding="utf-8")
        result = _build(runner)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE_PROJECT), span(CLEANUP_BUNDLE), span(VALIDATE_REQUIREMENTS)
    )
    spans.assert_error(VALIDATE_REQUIREMENTS, "CliArgumentError")
    spans.assert_clean(VALIDATE_PROJECT, CLEANUP_BUNDLE)


def test_failed_anaconda_query_fails_resolve(
    mock_download, mock_connect, runner, project_directory
):
    with (
        mock.patch(ANACONDA, side_effect=_privileges_error()),
        project_directory("snowpark_functions_v2"),
    ):
        result = _build(runner)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE_PROJECT),
        span(CLEANUP_BUNDLE),
        span(VALIDATE_REQUIREMENTS),
        span(RESOLVE),
    )
    spans.assert_error(RESOLVE, "ProgrammingError", code=3001)
    spans.assert_clean(VALIDATE_PROJECT, CLEANUP_BUNDLE, VALIDATE_REQUIREMENTS)


def test_failed_pip_wheel_fails_fetch(
    mock_anaconda, mock_connect, runner, project_directory
):
    with (
        mock.patch(
            DOWNLOAD, side_effect=CliError("pip wheel finished with error code 1")
        ),
        project_directory("snowpark_functions_v2"),
    ):
        result = _build(runner)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE_PROJECT),
        span(CLEANUP_BUNDLE),
        span(VALIDATE_REQUIREMENTS),
        span(RESOLVE),
        span(FETCH),
    )
    spans.assert_error(FETCH, "CliError")
    spans.assert_clean(VALIDATE_PROJECT, CLEANUP_BUNDLE, VALIDATE_REQUIREMENTS, RESOLVE)


def test_shared_libraries_fail_build_dependencies(
    mock_anaconda, mock_connect, runner, project_directory
):
    download = DownloadUnavailablePackagesResult(
        downloaded_packages_details=[
            RequirementWithFiles(
                requirement=Requirement.parse_line("dummy-pkg-for-tests"),
                files=["dummy.so"],
            )
        ]
    )
    with (
        mock.patch(DOWNLOAD, return_value=download),
        project_directory("snowpark_functions_v2"),
    ):
        result = _build(runner)
    assert result.exit_code == 1, result.output
    assert "--allow-shared-libraries" in result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_dependency_tree()[:-1])
    spans.assert_error(DEPENDENCIES, "CliError")
    spans.assert_clean(
        VALIDATE_PROJECT, CLEANUP_BUNDLE, VALIDATE_REQUIREMENTS, RESOLVE, FETCH
    )


def test_failed_leftover_delete_fails_cleanup_leftovers(
    mock_connect, runner, project_directory
):
    with (
        mock.patch(DELETE_PREVIOUS, side_effect=CliError("cannot remove file")),
        project_directory("snowpark_functions_v2"),
    ):
        result = _build(runner, "--skip-dependencies")
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE_PROJECT),
        span(CLEANUP_BUNDLE),
        span(VALIDATE_REQUIREMENTS),
        span(CLEANUP_LEFTOVERS),
    )
    spans.assert_error(CLEANUP_LEFTOVERS, "CliError")
    spans.assert_clean(VALIDATE_PROJECT, CLEANUP_BUNDLE, VALIDATE_REQUIREMENTS)


def test_failed_bundle_wipe_fails_cleanup_bundle(
    mock_connect, runner, project_directory
):
    with (
        mock.patch(REMOVE_BUNDLE, side_effect=CliError("cannot remove bundle")),
        project_directory("snowpark_functions_v2"),
    ):
        result = _build(runner)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(span(VALIDATE_PROJECT), span(CLEANUP_BUNDLE))
    spans.assert_error(CLEANUP_BUNDLE, "CliError")
    spans.assert_clean(VALIDATE_PROJECT)


def test_failed_artifact_zip_fails_build_artifacts(
    mock_download, mock_connect, runner, project_directory
):
    with (
        mock.patch(ARTIFACT_BUILD, side_effect=CliError("cannot zip artifact")),
        project_directory("snowpark_functions_v2"),
    ):
        result = _build(runner, "--ignore-anaconda")
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_dependency_tree())
    spans.assert_error(ARTIFACTS, "CliError")
    spans.assert_clean(
        VALIDATE_PROJECT,
        CLEANUP_BUNDLE,
        VALIDATE_REQUIREMENTS,
        RESOLVE,
        FETCH,
        DEPENDENCIES,
    )


# ── Canary ────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "fail_at",
    [
        None,
        "validate",
        "bundle",
        "requirements",
        "resolve",
        "fetch",
        "dependencies",
        "artifacts",
        "leftovers",
    ],
)
def test_canary_values_are_not_in_events(
    mock_connect, runner, temporary_directory, fail_at
):
    if fail_at == "validate":
        Path("snowflake.yml").write_text(
            f"definition_version: '2'\n{CANARY}: true\n", encoding="utf-8"
        )
        project = Path(temporary_directory)
    else:
        requirement = None if fail_at == "leftovers" else CANARY
        project = _write_v2_project(
            Path(temporary_directory),
            entity=CANARY,
            artifact=f"{CANARY}.py",
            requirement=requirement,
        )
    assert project.exists()

    args = ["--index-url", f"https://example.invalid/{CANARY}/simple"]
    if fail_at == "leftovers":
        args = ["--skip-dependencies"]

    patches = []
    if fail_at == "bundle":
        patches.append(
            mock.patch(REMOVE_BUNDLE, side_effect=CliError(f"cannot remove {CANARY}"))
        )
    if fail_at == "requirements":
        patches.append(
            mock.patch(
                "snowflake.cli._plugins.snowpark.commands.package_utils"
                ".resolve_requirements_source",
                side_effect=CliError(f"bad requirements {CANARY}"),
            )
        )
    if fail_at == "resolve":
        patches.append(
            mock.patch(
                ANACONDA, side_effect=_privileges_error(msg=f"cannot query {CANARY}")
            )
        )
    elif fail_at is None or fail_at in {"fetch", "dependencies", "artifacts"}:
        patches.append(mock.patch(ANACONDA, return_value=AnacondaPackages.empty()))
    if fail_at == "fetch":
        patches.append(
            mock.patch(DOWNLOAD, side_effect=CliError(f"pip wheel failed for {CANARY}"))
        )
    elif fail_at == "dependencies":
        patches.append(
            mock.patch(
                DOWNLOAD,
                return_value=DownloadUnavailablePackagesResult(
                    downloaded_packages_details=[
                        RequirementWithFiles(
                            requirement=Requirement.parse_line(CANARY),
                            files=[f"{CANARY}.so"],
                        )
                    ]
                ),
            )
        )
    elif fail_at is None or fail_at == "artifacts":
        patches.append(
            mock.patch(DOWNLOAD, return_value=DownloadUnavailablePackagesResult())
        )
    if fail_at == "artifacts":
        patches.append(
            mock.patch(ARTIFACT_BUILD, side_effect=CliError(f"cannot zip {CANARY}"))
        )
    if fail_at == "leftovers":
        patches.append(
            mock.patch(DELETE_PREVIOUS, side_effect=CliError(f"cannot remove {CANARY}"))
        )

    for patch in patches:
        patch.start()
    try:
        result = _build(runner, *args)
    finally:
        for patch in patches:
            patch.stop()

    assert (result.exit_code == 0) == (fail_at is None), result.output
    if fail_at == "validate":
        assert CANARY in result.output
    if fail_at in (
        "bundle",
        "requirements",
        "resolve",
        "fetch",
        "artifacts",
        "leftovers",
    ):
        assert CANARY in result.output

    dumped = json.dumps(_messages(mock_connect.mocked_ctx))
    assert PREFIX in dumped
    assert CANARY.lower() not in dumped.lower()
