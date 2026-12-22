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
from snowflake.cli.api.errno import DOES_NOT_EXIST_OR_NOT_AUTHORIZED
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.connector import ProgrammingError

from tests_common.feature_flag_utils import with_feature_flags
from tests_common.span_assert import CompletedSpans, span

CANARY = "canary_secret_xyz123"
PREFIX = "cmd.snowpark.deploy."
INVALID_V2_YML = "definition_version: '2'\nnot_a_field: true\n"
OBJECT_MANAGER = "snowflake.cli._plugins.snowpark.commands.ObjectManager"
STAGE_CREATE = "snowflake.cli._plugins.snowpark.commands.StageManager.create"
STAGE_PUT = "snowflake.cli._plugins.snowpark.commands.StageManager.put"
STAGE_REMOVE = "snowflake.cli._plugins.snowpark.commands.StageManager.remove"
DEPLOY_ENTITY = (
    "snowflake.cli._plugins.snowpark.commands.SnowparkObjectManager.deploy_entity"
)
WAREHOUSE = "snowflake.cli.api.sql_execution.SqlExecutionMixin.session_has_warehouse"

VALIDATE = "cmd.snowpark.deploy.validate"
RESOLVE = "cmd.snowpark.deploy.resolve"
INTEGRATIONS = "cmd.snowpark.deploy.resolve.integrations"
EXISTING = "cmd.snowpark.deploy.resolve.existing_objects"
UPLOAD = "cmd.snowpark.deploy.upload"
PRUNE = "cmd.snowpark.deploy.upload.prune"
STAGE = "cmd.snowpark.deploy.upload.stage"
PROVISION = "cmd.snowpark.deploy.provision"
REQUIREMENTS = "cmd.snowpark.deploy.provision.requirements"
ENTITIES = "cmd.snowpark.deploy.provision.entities"


def _privileges_error(msg: str = "Insufficient privileges") -> ProgrammingError:
    return ProgrammingError(msg=msg, errno=3001)


def _default_tree(*, prune: bool = False):
    steps = [
        span(VALIDATE),
        span(RESOLVE),
        span(UPLOAD),
        span(PROVISION),
        span(INTEGRATIONS, parent=RESOLVE),
        span(EXISTING, parent=RESOLVE),
    ]
    if prune:
        steps.append(span(PRUNE, parent=UPLOAD))
    steps.extend(
        [
            span(STAGE, parent=UPLOAD),
            span(REQUIREMENTS, parent=PROVISION),
            span(ENTITIES, parent=PROVISION),
        ]
    )
    return tuple(steps)


def _messages(mocked_ctx) -> list[dict]:
    batch = mocked_ctx._telemetry.try_add_log_to_batch  # noqa: SLF001
    return [call.args[0].to_dict()["message"] for call in batch.call_args_list]


def _deploy(runner, *args: str):
    return runner.invoke(["snowpark", "deploy", *args])


def _write_v2_project(
    directory: Path,
    *,
    entity: str = "func1",
    stage: str = "dev_deployment",
    integrations: list[str] | None = None,
    artifact_repository: str | None = None,
    write_artifact: bool = True,
) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    entity_def: dict = {
        "identifier": {"name": entity},
        "handler": "app.func1_handler",
        "returns": "string",
        "signature": [{"name": "a", "type": "string"}],
        "runtime": "3.10",
        "stage": stage,
        "artifacts": [{"src": "app.py", "dest": "my_snowpark_project"}],
        "type": "function",
    }
    if integrations:
        entity_def["external_access_integrations"] = integrations
    if artifact_repository:
        entity_def["artifact_repository"] = artifact_repository
    (directory / "snowflake.yml").write_text(
        yaml.dump({"definition_version": "2", "entities": {entity: entity_def}}),
        encoding="utf-8",
    )
    if write_artifact:
        (directory / "app.py").write_text("def func1_handler(a):\n    return a\n")
    return directory


@pytest.fixture(autouse=True)
def _warehouse():
    with mock.patch(WAREHOUSE, lambda _: True):
        yield


@pytest.fixture(autouse=True)
def object_manager():
    with mock.patch(OBJECT_MANAGER) as om_cls:
        om = om_cls.return_value
        om.describe.side_effect = ProgrammingError(
            msg="does not exist", errno=DOES_NOT_EXIST_OR_NOT_AUTHORIZED
        )
        om.show.return_value = []
        yield om


# ── Success paths ─────────────────────────────────────────────────────


def test_default_emits_every_phase_and_step(mock_connect, runner, project_directory):
    with project_directory("snowpark_functions_v2"):
        result = _deploy(runner)
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_default_tree())
    spans.assert_clean()


def test_prune_adds_upload_prune_step(mock_connect, runner, project_directory):
    with project_directory("snowpark_functions_v2"):
        result = _deploy(runner, "--prune")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_default_tree(prune=True))
    spans.assert_clean()


def test_replace_keeps_the_same_tree(
    mock_connect, runner, project_directory, object_manager
):
    object_manager.describe.side_effect = None
    object_manager.describe.return_value = object()
    with (
        mock.patch(
            DEPLOY_ENTITY,
            return_value={"object": "func1", "type": "function", "status": "created"},
        ),
        project_directory("snowpark_functions_v2"),
    ):
        result = _deploy(runner, "--replace")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_default_tree())
    spans.assert_clean()


def test_force_replace_still_emits_existing_objects(
    mock_connect, runner, project_directory, object_manager
):
    with project_directory("snowpark_functions_v2"):
        result = _deploy(runner, "--force-replace")
    assert result.exit_code == 0, result.output
    object_manager.describe.assert_not_called()

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_default_tree())
    spans.assert_clean()


# ── Failure paths ─────────────────────────────────────────────────────


def test_invalid_project_definition_fails_validate(
    mock_connect, runner, temporary_directory
):
    Path("snowflake.yml").write_text(INVALID_V2_YML, encoding="utf-8")

    result = _deploy(runner)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx)
    command = spans.prefix(PREFIX)
    command.assert_exactly(span(VALIDATE))
    command.assert_error(VALIDATE, "SchemaValidationError")
    # Telemetry reads the project before the command body and swallows the
    # error, so core.project.* is a root tree. validate re-raises the cached
    # exception and does not load again.
    spans.assert_error("core.project.validate", "SchemaValidationError")
    spans.assert_parent("core.project.validate", "core.project.render")


def test_no_entities_fails_validate(mock_connect, runner, project_directory):
    with project_directory("empty_project"):
        result = _deploy(runner)
    assert result.exit_code == 1, result.output
    assert "No procedures or functions" in result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(span(VALIDATE))
    spans.assert_error(VALIDATE, "CliError")


def test_missing_artifact_fails_validate(mock_connect, runner, project_directory):
    with project_directory("snowpark_functions_v2") as project_dir:
        (project_dir / "app.py").unlink()
        result = _deploy(runner)
    assert result.exit_code != 0, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(span(VALIDATE))
    spans.assert_error(VALIDATE, "UsageError")


def test_missing_integration_fails_resolve_integrations(
    mock_connect, runner, project_directory
):
    with project_directory("snowpark_function_external_access_v2"):
        result = _deploy(runner)
    assert result.exit_code == 1, result.output
    assert "external access integration does not exists" in result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(RESOLVE),
        span(INTEGRATIONS, parent=RESOLVE),
    )
    spans.assert_error(INTEGRATIONS, "ClickException")
    spans.assert_error(RESOLVE, "ClickException")
    spans.assert_clean(VALIDATE)


def test_existing_object_without_replace_fails_resolve_existing_objects(
    mock_connect, runner, project_directory, object_manager
):
    object_manager.describe.side_effect = None
    object_manager.describe.return_value = object()
    with project_directory("snowpark_functions_v2"):
        result = _deploy(runner)
    assert result.exit_code == 1, result.output
    assert "already exists" in result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(RESOLVE),
        span(INTEGRATIONS, parent=RESOLVE),
        span(EXISTING, parent=RESOLVE),
    )
    spans.assert_error(EXISTING, "ClickException")
    spans.assert_error(RESOLVE, "ClickException")
    spans.assert_clean(VALIDATE, INTEGRATIONS)


def test_failed_create_stage_fails_upload_stage(
    mock_connect, runner, project_directory
):
    with (
        mock.patch(STAGE_CREATE, side_effect=_privileges_error()),
        mock.patch(STAGE_PUT) as put,
        project_directory("snowpark_functions_v2"),
    ):
        result = _deploy(runner)
    assert result.exit_code == 1, result.output
    put.assert_not_called()

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(RESOLVE),
        span(UPLOAD),
        span(INTEGRATIONS, parent=RESOLVE),
        span(EXISTING, parent=RESOLVE),
        span(STAGE, parent=UPLOAD),
    )
    spans.assert_error(STAGE, "ProgrammingError", code=3001)
    spans.assert_error(UPLOAD, "ProgrammingError", code=3001)
    spans.assert_clean(VALIDATE, RESOLVE, INTEGRATIONS, EXISTING)


def test_failed_put_fails_upload(mock_connect, runner, project_directory):
    with (
        mock.patch(STAGE_PUT, side_effect=_privileges_error()),
        project_directory("snowpark_functions_v2"),
    ):
        result = _deploy(runner)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(RESOLVE),
        span(UPLOAD),
        span(INTEGRATIONS, parent=RESOLVE),
        span(EXISTING, parent=RESOLVE),
        span(STAGE, parent=UPLOAD),
    )
    spans.assert_error(UPLOAD, "ProgrammingError", code=3001)
    spans.assert_clean(VALIDATE, RESOLVE, INTEGRATIONS, EXISTING, STAGE)


def test_failed_remove_fails_upload_prune(mock_connect, runner, project_directory):
    with (
        mock.patch(STAGE_REMOVE, side_effect=_privileges_error()),
        project_directory("snowpark_functions_v2"),
    ):
        result = _deploy(runner, "--prune")
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(RESOLVE),
        span(UPLOAD),
        span(INTEGRATIONS, parent=RESOLVE),
        span(EXISTING, parent=RESOLVE),
        span(PRUNE, parent=UPLOAD),
    )
    spans.assert_error(PRUNE, "ProgrammingError", code=3001)
    spans.assert_error(UPLOAD, "ProgrammingError", code=3001)
    spans.assert_clean(VALIDATE, RESOLVE, INTEGRATIONS, EXISTING)


def test_requirement_not_installable_fails_provision_requirements(
    mock_connect, runner, project_directory
):
    with (
        with_feature_flags(
            {FeatureFlag.ENABLE_SNOWPARK_ARTIFACT_REPOSITORY_REQUIREMENTS: True}
        ),
        project_directory("snowpark_artifact_repository_requirements") as project_dir,
    ):
        (project_dir / "requirements.txt").write_text(
            "git+https://github.com/user/repo.git@main\n"
        )
        result = _deploy(runner)
    assert result.exit_code == 1, result.output
    assert "artifact_repository_packages" in result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(
        span(VALIDATE),
        span(RESOLVE),
        span(UPLOAD),
        span(PROVISION),
        span(INTEGRATIONS, parent=RESOLVE),
        span(EXISTING, parent=RESOLVE),
        span(STAGE, parent=UPLOAD),
        span(REQUIREMENTS, parent=PROVISION),
    )
    spans.assert_error(REQUIREMENTS, "CliError")
    spans.assert_error(PROVISION, "CliError")
    spans.assert_clean(VALIDATE, RESOLVE, UPLOAD, INTEGRATIONS, EXISTING, STAGE)


def test_failed_create_fails_provision_entities(
    mock_connect, runner, project_directory
):
    with (
        mock.patch(DEPLOY_ENTITY, side_effect=_privileges_error()),
        project_directory("snowpark_functions_v2"),
    ):
        result = _deploy(runner)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(PREFIX)
    spans.assert_exactly(*_default_tree())
    spans.assert_error(ENTITIES, "ProgrammingError", code=3001)
    spans.assert_error(PROVISION, "ProgrammingError", code=3001)
    spans.assert_clean(
        VALIDATE, RESOLVE, UPLOAD, INTEGRATIONS, EXISTING, STAGE, REQUIREMENTS
    )


# ── Canary ────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "fail_at",
    [None, "validate", "resolve", "upload", "provision"],
)
def test_canary_values_are_not_in_events(
    mock_connect, runner, object_manager, temporary_directory, fail_at
):
    project = _write_v2_project(
        Path(temporary_directory),
        entity=CANARY,
        stage=CANARY,
        write_artifact=fail_at != "validate",
    )
    assert project.exists()

    if fail_at == "resolve":
        object_manager.describe.side_effect = None
        object_manager.describe.return_value = object()

    patches = []
    if fail_at == "upload":
        patches.append(
            mock.patch(
                STAGE_PUT, side_effect=_privileges_error(msg=f"cannot put {CANARY}")
            )
        )
    if fail_at == "provision":
        patches.append(
            mock.patch(
                DEPLOY_ENTITY,
                side_effect=_privileges_error(msg=f"cannot create {CANARY}"),
            )
        )
    for patch in patches:
        patch.start()
    try:
        result = _deploy(runner)
    finally:
        for patch in patches:
            patch.stop()

    assert (result.exit_code == 0) == (fail_at is None), result.output
    if fail_at == "validate":
        assert CANARY in result.output
    if fail_at == "resolve":
        assert CANARY in result.output
    if fail_at in ("upload", "provision"):
        assert CANARY in result.output

    dumped = json.dumps(_messages(mock_connect.mocked_ctx))
    assert PREFIX in dumped
    assert CANARY.lower() not in dumped.lower()
