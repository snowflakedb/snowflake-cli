import json
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
from snowflake.cli._plugins.dcm.commands import (
    _check_account_identifier,
    _check_project_owner,
)
from snowflake.cli._plugins.dcm.exceptions import QueryStatusUnavailableCliError
from snowflake.cli._plugins.dcm.manager import DCMProjectManager
from snowflake.cli._plugins.dcm.models import DCMAsset, DCMManifest, DCMTarget
from snowflake.cli._plugins.dcm.multistep_progress import MultiStepProgress
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.cli.api.identifiers import FQN, AccountIdentifier
from snowflake.cli.api.secure_path import SecurePath
from snowflake.cli.api.utils.path_utils import change_directory
from snowflake.connector import ProgrammingError

from tests.dcm.encoding_console import encoded_console
from tests_common.feature_flag_utils import with_feature_flags

TEST_SFQID = "af72f4cc-107c-4f1b-b8a9-7a9811203bc5"


def _analyze_response(files=None):
    """Helper to create a JSON analyze response string.

    Uses the new server response shape: ``issues[]`` arrays with a ``severity``
    field at each level (file / definition / top-level).
    """
    if files is None:
        files = [
            {
                "source_path": "sources/definitions/ok.sql",
                "definitions": [{"id": {"name": "OK"}, "issues": []}],
                "issues": [],
            }
        ]
    return json.dumps({"files": files})


def _assert_json_dumped(command: str, api_result: dict[str, Any], tmp_path: Path):
    json_file = tmp_path / "out" / f"{command}_result.json"
    assert json_file.exists()
    assert json.loads(json_file.read_text()) == api_result


def _mock_cursor_for_format(mock_cursor, data: dict, format_name: str):
    columns: list[str] | list[dict[str, object]]
    if format_name == "json":
        columns = ["result"]
    elif format_name == "json_ext":
        columns = [{"name": "result", "type_code": 5}]
    else:
        raise ValueError(f"Unsupported format: {format_name}")
    return mock_cursor(rows=[(json.dumps(data),)], columns=columns)


def _plan_cursor(mock_cursor, row: str = json.dumps({"version": 2, "changeset": []})):
    return mock_cursor(rows=[(row,)], columns=("result",))


def _created_output_path(mock_output_stage):
    """The OUTPUT_PATH the command should have passed: the stage output_stage
    created, plus the subdirectory it downloads artifacts from."""
    return f"@{mock_output_stage.create.call_args.args[0]}/outputs"


def _assert_format_result(payload, expected_data, format_name: str):
    if format_name == "json":
        assert payload == [{"result": json.dumps(expected_data)}]
    elif format_name == "json_ext":
        assert payload == [{"result": expected_data}]
    else:
        raise ValueError(f"Unsupported format: {format_name}")


@pytest.fixture
def mock_dcm_manager():
    with mock.patch(
        "snowflake.cli._plugins.dcm.commands.DCMProjectManager"
    ) as _fixture:
        yield _fixture


@pytest.fixture
def mock_manifest_load():
    with mock.patch("snowflake.cli._plugins.dcm.commands.DCMManifest.load") as _fixture:
        yield _fixture


@pytest.fixture
def mock_object_manager():
    with mock.patch("snowflake.cli._plugins.dcm.commands.ObjectManager") as _fixture:
        yield _fixture


@pytest.fixture
def mock_server_poll():
    with mock.patch("snowflake.cli._plugins.dcm.commands.ServerPoll") as _fixture:
        yield _fixture


@pytest.fixture(autouse=True)
def mock_output_stage():
    """The StageManager backing the --save-output output stage.

    output_stage creates and drains that stage from the command, so unlike the DCM
    manager it is not covered by mock_dcm_manager. Autouse because without it a
    --save-output test issues real stage queries.
    """
    with mock.patch(
        "snowflake.cli._plugins.dcm.utils.StageManager"
    ) as stage_manager_cls:
        yield stage_manager_cls.return_value


@pytest.fixture
def mock_multistep_progress():
    """Wraps (rather than replaces) MultiStepProgress: real progress-tracking
    behavior is preserved, but the constructor call is recorded so a test can
    assert on the exact StepDefinition list a command wired up."""
    with mock.patch(
        "snowflake.cli._plugins.dcm.commands.MultiStepProgress",
        wraps=MultiStepProgress,
    ) as _fixture:
        yield _fixture


@pytest.fixture
def mock_project_exists():
    with mock.patch(
        "snowflake.cli._plugins.dcm.commands.ObjectManager.object_exists",
        return_value=True,
    ) as _fixture:
        yield _fixture


_DEFAULT_TARGET_FIELDS = {
    "account_identifier": "MY_ORG-MY_ACCOUNT",
    "project_owner": "MY_ROLE",
}


class TestDCMCreate:
    def test_create(
        self, mock_dcm_manager, mock_object_manager, runner, project_directory
    ):
        mock_object_manager().object_exists.return_value = False
        with project_directory("dcm_project"):
            command = ["dcm", "create", "my_project"]
            result = runner.invoke(command)
            assert result.exit_code == 0, result.output

            mock_dcm_manager().create.assert_called_once_with(
                project_identifier=FQN.from_string("my_project")
            )

    @pytest.mark.parametrize("if_not_exists", [False, True])
    def test_create_object_exists(
        self,
        mock_dcm_manager,
        mock_object_manager,
        runner,
        project_directory,
        if_not_exists,
    ):
        mock_object_manager().object_exists.return_value = True
        with project_directory("dcm_project"):
            command = ["dcm", "create", "my_project"]
            if if_not_exists:
                command.append("--if-not-exists")
            result = runner.invoke(command)
            if if_not_exists:
                assert result.exit_code == 0, result.output
                assert "DCM Project 'my_project' already exists." in result.output
            else:
                assert result.exit_code == 1, result.output

            mock_dcm_manager().create.assert_not_called()

    def test_create_with_target_flag(
        self,
        mock_object_manager,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
    ):
        mock_object_manager().object_exists.return_value = False
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "create", "--target", "dev"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )


@pytest.fixture(autouse=True)
def mock_check_account_identifier():
    with mock.patch(
        "snowflake.cli._plugins.dcm.commands._check_account_identifier"
    ) as _fixture:
        yield _fixture


@pytest.fixture(autouse=True)
def mock_check_project_owner():
    with mock.patch(
        "snowflake.cli._plugins.dcm.commands._check_project_owner"
    ) as _fixture:
        yield _fixture


@pytest.fixture(autouse=True)
def frozen_elapsed_time():
    """Elapsed time in printed progress lines is wall-clock and non-deterministic.

    Without this, snapshot assertions on those lines would flake on a slow
    test run.
    """
    with mock.patch(
        "snowflake.cli._plugins.dcm.multistep_progress.MultiStepProgress._elapsed_suffix",
        return_value=" (1m 12s)",
    ):
        yield


def _manifest_without_config():
    """Helper to create a manifest with target that has no templating_config."""
    return DCMManifest.from_dict(
        {
            "manifest_version": 2,
            "type": "dcm_project",
            "default_target": "dev",
            "targets": {"dev": {"project_name": "ignored", **_DEFAULT_TARGET_FIELDS}},
        }
    )


def _manifest_with_assets():
    """Helper to create a manifest declaring an assets section."""
    return DCMManifest.from_dict(
        {
            "manifest_version": 2,
            "type": "dcm_project",
            "default_target": "dev",
            "targets": {"dev": {"project_name": "ignored", **_DEFAULT_TARGET_FIELDS}},
            "assets": {"seeds": {"paths": ["data/*.csv"]}},
        }
    )


def _manifest_with_env_vars():
    """Helper to create a manifest declaring env_vars/env_secrets."""
    return DCMManifest.from_dict(
        {
            "manifest_version": 2,
            "type": "dcm_project",
            "default_target": "dev",
            "targets": {"dev": {"project_name": "ignored", **_DEFAULT_TARGET_FIELDS}},
            "templating": {
                "env_vars": [{"DB_HOST": None}],
                "env_secrets": [{"AWS_SECRET_KEY": None}],
            },
        }
    )


class TestDCMDeploy:
    def test_deploy_project(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "fooBar"])

        assert result.exit_code == 0, result.output

        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            alias=None,
            skip_plan=False,
            env_vars={},
            deployment_name=None,
        )

    def test_deploy_wires_up_expected_progress_steps(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        mock_multistep_progress,
    ):
        # given
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        # when
        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "fooBar"])

        # then
        assert result.exit_code == 0, result.output
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == [
            "UPLOAD",
            "RENDER",
            "COMPILE",
            "PLAN",
            "DEPLOY",
        ]

    def test_deploy_project_with_variables(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "fooBar", "-D", "key=value"])
        assert result.exit_code == 0, result.output

        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=["key=value"],
            alias=None,
            skip_plan=False,
            env_vars={},
            deployment_name=None,
        )

    def test_deploy_project_with_alias(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "fooBar", "--alias", "my_alias"])
        assert result.exit_code == 0, result.output

        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            alias="my_alias",
            skip_plan=False,
            env_vars={},
            deployment_name=None,
        )

    def test_deploy_project_with_sync(
        self,
        mock_dcm_manager,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        """Test that files are synced to project stage when from_stage is not provided."""
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = (
            "MockDatabase.MockSchema.DCM_FOOBAR_1234567890_TMP_STAGE"
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "my_project"])
            assert result.exit_code == 0, result.output

        call_args = mock_dcm_manager().deploy_async.call_args
        assert "DCM_FOOBAR" in call_args.kwargs["from_stage"]
        assert call_args.kwargs["from_stage"].endswith("_TMP_STAGE")

    def test_deploy_project_with_from_local_directory(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        tmp_path,
        mock_server_poll,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = (
            "MockDatabase.MockSchema.DCM_FOOBAR_1234567890_TMP_STAGE"
        )
        mock_manifest_load.return_value = _manifest_without_config()

        source_dir = tmp_path / "source_project"
        source_dir.mkdir()

        manifest_file = source_dir / "manifest.yml"
        manifest_file.write_text("type: dcm_project\n")

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "deploy", "my_project", "--from", str(source_dir)]
            )
            assert result.exit_code == 0, result.output

        mock_dcm_manager().sync_local_files.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            source_directory=str(source_dir),
            progress=mock.ANY,
            assets=[],
        )

        call_args = mock_dcm_manager().deploy_async.call_args
        assert call_args.kwargs["from_stage"].endswith("_TMP_STAGE")

    def test_deploy_threads_declared_assets_into_sync(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        tmp_path,
        mock_server_poll,
    ):
        # The command resolves assets from the manifest (via TargetContext) and
        # hands them to sync_local_files -- there is no second manifest load.
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_assets()

        source_dir = tmp_path / "source_project"
        source_dir.mkdir()
        (source_dir / "manifest.yml").write_text("type: dcm_project\n")

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "deploy", "my_project", "--from", str(source_dir)]
            )
            assert result.exit_code == 0, result.output

        mock_dcm_manager().sync_local_files.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            source_directory=str(source_dir),
            progress=mock.ANY,
            assets=[DCMAsset(name="seeds", paths=["data/*.csv"])],
        )

    def test_deploy_with_target_flag(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "default_target": "dev",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "--target", "dev"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            alias=None,
            skip_plan=False,
            env_vars={},
            deployment_name=None,
        )

    def test_deploy_with_default_target(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "default_target": "dev",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            alias=None,
            skip_plan=False,
            env_vars={},
            deployment_name=None,
        )

    def test_deploy_explicit_identifier_still_uses_target_config(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        """When explicit identifier is provided, it overrides target's project_name
        but configuration from target should still be applied."""
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "default_target": "dev",
                "targets": {
                    "dev": {
                        "project_name": "target_project",
                        "templating_config": "dev_config",
                        **_DEFAULT_TARGET_FIELDS,
                    }
                },
                "templating": {"configurations": {"dev_config": {}}},
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "deploy", "explicit_project", "--target", "dev"]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("explicit_project"),
            configuration="DEV_CONFIG",
            from_stage="TMP_STAGE",
            variables=[],
            alias=None,
            skip_plan=False,
            env_vars={},
            deployment_name=None,
        )

    def test_deploy_with_target_uses_configuration(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "default_target": "dev",
                "targets": {
                    "dev": {
                        "project_name": "my_project",
                        "templating_config": "dev_config",
                        **_DEFAULT_TARGET_FIELDS,
                    }
                },
                "templating": {"configurations": {"dev_config": {}}},
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "--target", "dev"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            configuration="DEV_CONFIG",
            from_stage="TMP_STAGE",
            variables=[],
            alias=None,
            skip_plan=False,
            env_vars={},
            deployment_name=None,
        )

    def test_deploy_with_save_output(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
        mock_server_poll,
    ):
        plan_response = {"version": 2, "changeset": []}
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(
            mock_cursor, json.dumps(plan_response)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "deploy", "fooBar", "--save-output"])

            assert result.exit_code == 0, result.output
            _assert_json_dumped("deploy", plan_response, tmp_path)

    @pytest.mark.parametrize("format_name", ["json", "json_ext"])
    def test_deploy_with_json_formats_returns_response(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        project_directory,
        format_name,
        mock_server_poll,
    ):
        plan_response = {"version": 2, "changeset": []}
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _mock_cursor_for_format(
            mock_cursor, plan_response, format_name
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "fooBar", "--format", format_name])

        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        _assert_format_result(payload, plan_response, format_name)

    def test_deploy_collects_declared_env_vars_from_shell(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        monkeypatch,
        mock_server_poll,
    ):
        monkeypatch.setenv("DB_HOST", "prod.analytics.internal")
        monkeypatch.setenv("AWS_SECRET_KEY", "shhh")
        monkeypatch.setenv("UNRELATED_VAR", "should-not-be-sent")
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "fooBar"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            alias=None,
            skip_plan=False,
            env_vars={"DB_HOST": "prod.analytics.internal", "AWS_SECRET_KEY": "shhh"},
            deployment_name=None,
        )

    def test_deploy_omits_declared_env_var_missing_from_shell(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        monkeypatch,
        mock_server_poll,
    ):
        monkeypatch.delenv("DB_HOST", raising=False)
        monkeypatch.delenv("AWS_SECRET_KEY", raising=False)
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project"):
            with mock.patch(
                "snowflake.cli._plugins.dcm.env.cli_console"
            ) as mock_console:
                result = runner.invoke(["dcm", "deploy", "fooBar"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            alias=None,
            skip_plan=False,
            env_vars={},
            deployment_name=None,
        )
        mock_console.warning.assert_called_once()
        warning_message = mock_console.warning.call_args[0][0]
        assert "DB_HOST" in warning_message
        assert "AWS_SECRET_KEY" in warning_message

    def test_deploy_reads_env_vars_from_env_file(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        monkeypatch,
        mock_server_poll,
    ):
        """--env-file fills in names the shell doesn't already provide."""
        monkeypatch.delenv("DB_HOST", raising=False)
        monkeypatch.delenv("AWS_SECRET_KEY", raising=False)
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project") as project_dir:
            (project_dir / ".env").write_text(
                "DB_HOST=prod.analytics.internal\nAWS_SECRET_KEY=shhh\n"
            )
            result = runner.invoke(
                [
                    "dcm",
                    "deploy",
                    "fooBar",
                    "--env-file",
                    str(project_dir / ".env"),
                ]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            alias=None,
            skip_plan=False,
            env_vars={"DB_HOST": "prod.analytics.internal", "AWS_SECRET_KEY": "shhh"},
            deployment_name=None,
        )

    def test_deploy_env_file_shell_value_wins_over_file(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        monkeypatch,
        mock_server_poll,
    ):
        monkeypatch.setenv("DB_HOST", "from-shell")
        monkeypatch.delenv("AWS_SECRET_KEY", raising=False)
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project") as project_dir:
            (project_dir / ".env").write_text(
                "DB_HOST=from-file\nAWS_SECRET_KEY=from-file\n"
            )
            result = runner.invoke(
                [
                    "dcm",
                    "deploy",
                    "fooBar",
                    "--env-file",
                    str(project_dir / ".env"),
                ]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().deploy_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            alias=None,
            skip_plan=False,
            env_vars={"DB_HOST": "from-shell", "AWS_SECRET_KEY": "from-file"},
            deployment_name=None,
        )

    def test_deploy_env_file_missing_fails_even_with_no_declared_env_vars(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
    ):
        """A user who typed --env-file wants feedback on it regardless of
        whether the manifest happens to declare any env vars."""
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project") as project_dir:
            result = runner.invoke(
                [
                    "dcm",
                    "deploy",
                    "fooBar",
                    "--env-file",
                    str(project_dir / "does_not_exist.env"),
                ]
            )

        assert result.exit_code == 1, result.output
        # The error is rendered in a word-wrapped Rich panel, so a long path
        # (e.g. Windows temp dirs) can split "was not found" across two
        # bordered lines -- collapse border/whitespace before checking.
        normalized_output = " ".join(result.output.replace("|", " ").split())
        assert "was not found" in normalized_output
        mock_dcm_manager().deploy_async.assert_not_called()

    def test_deploy_env_file_rejects_stage_path(
        self, mock_dcm_manager, mock_manifest_load, runner, project_directory
    ):
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "deploy", "fooBar", "--env-file", "@my_stage"]
            )

        assert result.exit_code == 1, result.output
        assert "Stage paths are not supported" in result.output

    @pytest.mark.parametrize(
        "extra_args,expected_labels",
        [
            ([], ["RENDER", "COMPILE", "PLAN", "DEPLOY"]),
            (["--skip-plan"], ["RENDER", "COMPILE", "DEPLOY"]),
        ],
        ids=["with_plan", "skip_plan"],
    )
    def test_deploy_tracks_plan_step_only_when_planning(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        extra_args,
        expected_labels,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "fooBar", *extra_args])

        assert result.exit_code == 0, result.output
        server_steps = mock_server_poll.call_args.args[2]
        assert [step.label for step in server_steps] == expected_labels
        assert f"Step 1/{len(expected_labels) + 1} - UPLOAD" in result.output

    @pytest.mark.parametrize(
        "run_post_hooks,expected_labels",
        [
            (True, ["RENDER", "COMPILE", "PLAN", "DEPLOY", "POST HOOK"]),
            (False, ["RENDER", "COMPILE", "PLAN", "DEPLOY"]),
        ],
    )
    def test_deploy_tracks_post_hook_step_without_feature_flag(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        run_post_hooks,
        expected_labels,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "default_target": "dev",
                "run_post_hooks": run_post_hooks,
                "targets": {
                    "dev": {"project_name": "ignored", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"), with_feature_flags(
            {FeatureFlag.ENABLE_DCM_POST_HOOKS: False}
        ):
            result = runner.invoke(["dcm", "deploy", "fooBar"])

        assert result.exit_code == 0, result.output
        server_steps = mock_server_poll.call_args.args[2]
        assert [step.label for step in server_steps] == expected_labels
        assert (
            mock_server_poll.call_args.kwargs["settle_failed_phase"] is run_post_hooks
        )


class TestDCMPurge:
    @pytest.mark.parametrize(
        "project_identifier,user_inputs,expected_prompt_count",
        [
            ("fooBar", ["purge fooBar"], 1),
            ("fooBar", ["PURGE FOOBAR"], 1),
            ("fooBar", ["invalid", "purge", "purge wrong_project", "purge fooBar"], 4),
            (
                "fooBar",
                ["purge wrong_project", "purge different_project", "purge fooBar"],
                3,
            ),
            ("fooBar", ["purge ", "purge  ", "purge fooBar"], 3),
            (
                '"my db"."my schema"."my project"',
                ['purge "my db"."my schema"."my project"'],
                1,
            ),
        ],
    )
    @mock.patch("snowflake.cli._plugins.dcm.commands.typer.prompt")
    def test_purge_confirmation_input_validation(
        self,
        mock_prompt,
        project_identifier,
        user_inputs,
        expected_prompt_count,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_prompt.side_effect = user_inputs
        mock_dcm_manager().purge_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "purge", project_identifier, "--interactive"]
            )

        assert result.exit_code == 0, result.output
        assert mock_prompt.call_count == expected_prompt_count
        mock_dcm_manager().purge_async.assert_called_once_with(
            project_identifier=FQN.from_string(project_identifier),
            alias=None,
            skip_plan=False,
        )

    @mock.patch(
        "snowflake.cli._plugins.dcm.commands.typer.prompt", return_value="purge fooBar"
    )
    def test_purge_project_with_alias(
        self,
        mock_prompt,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().purge_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "purge", "fooBar", "--alias", "my_alias", "--interactive"]
            )

        assert result.exit_code == 0, result.output

        mock_dcm_manager().purge_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            alias="my_alias",
            skip_plan=False,
        )

    def test_purge_wires_up_expected_progress_steps(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        mock_multistep_progress,
    ):
        # given
        mock_dcm_manager().purge_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        # when
        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "purge", "fooBar", "--force"])

        # then
        assert result.exit_code == 0, result.output
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == [
            "PLAN",
            "PURGE",
        ]

    @mock.patch(
        "snowflake.cli._plugins.dcm.commands.typer.prompt", return_value="cancel"
    )
    def test_purge_cancel(
        self,
        mock_prompt,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "purge", "fooBar", "--interactive"])

        assert result.exit_code != 0
        mock_dcm_manager().purge_async.assert_not_called()

    @mock.patch(
        "snowflake.cli._plugins.dcm.commands.typer.prompt",
        return_value="purge my_project",
    )
    def test_purge_with_target_flag(
        self,
        mock_prompt,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().purge_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "default_target": "dev",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "purge", "--target", "dev", "--interactive"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().purge_async.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            alias=None,
            skip_plan=False,
        )

    @mock.patch(
        "snowflake.cli._plugins.dcm.commands.typer.prompt",
        side_effect=["purge wrong_project", "purge fooBar"],
    )
    def test_purge_shows_mismatch_message(
        self,
        mock_prompt,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().purge_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "purge", "fooBar", "--interactive"])

        assert result.exit_code == 0, result.output
        assert "  Project identifier mismatch" in result.output
        assert "Expected: fooBar" in result.output
        assert "provided: wrong_project" in result.output
        mock_dcm_manager().purge_async.assert_called_once()

    @mock.patch(
        "snowflake.cli._plugins.dcm.commands.typer.prompt", return_value="purge fooBar"
    )
    def test_purge_with_save_output(
        self,
        mock_prompt,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        tmp_path,
    ):
        plan_response = {"version": 2, "changeset": []}
        mock_dcm_manager().purge_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(
            mock_cursor, json.dumps(plan_response)
        )
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(
                ["dcm", "purge", "fooBar", "--save-output", "--interactive"]
            )

            assert result.exit_code == 0, result.output
            _assert_json_dumped("purge", plan_response, tmp_path)

    @pytest.mark.parametrize("extra_args", [[], ["--no-interactive"]])
    @mock.patch("snowflake.cli._plugins.dcm.commands._confirm_purge")
    def test_purge_with_force_skips_prompt(
        self,
        mock_confirm_purge,
        extra_args,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().purge_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "purge", "fooBar", "--force", *extra_args])

        assert result.exit_code == 0, result.output
        mock_confirm_purge.assert_not_called()
        mock_dcm_manager().purge_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            alias=None,
            skip_plan=False,
        )

    def test_purge_no_interactive_without_force_fails(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "purge", "fooBar", "--no-interactive"])

        assert result.exit_code != 0
        assert (
            "Cannot purge the DCM project non-interactively without --force"
            in result.output
        )
        mock_dcm_manager().purge_async.assert_not_called()

    @mock.patch(
        "snowflake.cli.api.commands.flags.is_tty_interactive", return_value=False
    )
    def test_purge_default_non_tty_without_force_fails(
        self,
        mock_is_tty,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "purge", "fooBar"])

        assert result.exit_code != 0
        assert (
            "Cannot purge the DCM project non-interactively without --force"
            in result.output
        )
        mock_dcm_manager().purge_async.assert_not_called()

    @mock.patch(
        "snowflake.cli.api.commands.flags.is_tty_interactive", return_value=True
    )
    @mock.patch(
        "snowflake.cli._plugins.dcm.commands.typer.prompt", return_value="purge fooBar"
    )
    def test_purge_default_tty_shows_prompt(
        self,
        mock_prompt,
        mock_is_tty,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().purge_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "purge", "fooBar"])

        assert result.exit_code == 0, result.output
        mock_prompt.assert_called()
        mock_dcm_manager().purge_async.assert_called_once()

    @pytest.mark.parametrize(
        "extra_args,expected_labels",
        [
            ([], ["PLAN", "PURGE"]),
            (["--skip-plan"], ["PURGE"]),
        ],
        ids=["with_plan", "skip_plan"],
    )
    def test_purge_tracks_plan_step_only_when_planning(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        extra_args,
        expected_labels,
    ):
        mock_dcm_manager().purge_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "purge", "fooBar", "--force", *extra_args])

        assert result.exit_code == 0, result.output
        server_steps = mock_server_poll.call_args.args[2]
        assert [step.label for step in server_steps] == expected_labels


class TestDCMPlan:
    def test_plan_project(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                [
                    "dcm",
                    "plan",
                    "fooBar",
                    "-D",
                    "key=value",
                ]
            )
        assert result.exit_code == 0, result.output

        mock_dcm_manager().plan_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=["key=value"],
            delta=False,
            output_path=None,
            env_vars={},
            deployment_name=None,
        )

    def test_plan_wires_up_expected_progress_steps(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        mock_multistep_progress,
    ):
        # given
        expected_labels = ["RENDER", "COMPILE", "PLAN"]
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        # when
        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "plan", "fooBar"])

        # then
        assert result.exit_code == 0, result.output
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == ["UPLOAD", *expected_labels]
        assert f"Step 1/{len(expected_labels) + 1} - UPLOAD" in result.output
        _conn, _progress, server_steps, sfqid = mock_server_poll.call_args.args
        assert [step.label for step in server_steps] == expected_labels
        assert sfqid == TEST_SFQID

    def test_plan_project_with_delta(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                [
                    "dcm",
                    "plan",
                    "fooBar",
                    "--delta",
                ]
            )
        assert result.exit_code == 0, result.output

        mock_dcm_manager().plan_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            delta=True,
            output_path=None,
            env_vars={},
            deployment_name=None,
        )

    def test_plan_project_with_save_output(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        mock_output_stage,
    ):
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                [
                    "dcm",
                    "plan",
                    "fooBar",
                    "--save-output",
                ]
            )
        assert result.exit_code == 0, result.output

        mock_dcm_manager().plan_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            delta=False,
            output_path=_created_output_path(mock_output_stage),
            env_vars={},
            deployment_name=None,
        )

    def test_plan_drains_the_output_stage_only_after_the_query_finishes(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        mock_output_stage,
    ):
        """The backend writes to OUTPUT_PATH while the async query runs, so the
        stage may only be drained - which is what closing output_stage does - once
        the poll has seen the query finish."""
        calls: list[str] = []

        def record_poll():
            calls.append("poll")
            return _plan_cursor(mock_cursor)

        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.side_effect = record_poll
        mock_output_stage.get_recursive.side_effect = lambda **kwargs: calls.append(
            "drain"
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "plan", "fooBar", "--save-output"])

        assert result.exit_code == 0, result.output
        assert calls == ["poll", "drain"]

    def test_plan_leaves_the_output_stage_alone_when_it_stops_tracking_the_query(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_connect,
        mock_server_poll,
        mock_output_stage,
    ):
        """Giving up on a query whose status Snowflake never reported leaves it
        running, so there is nothing to collect: draining the stage would snapshot a
        run in flight and announce it as the artifacts of a finished one."""
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.side_effect = QueryStatusUnavailableCliError(
            f"Snowflake reported no status for query {TEST_SFQID}, so its progress "
            "cannot be tracked. The operation may still be running."
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "plan", "fooBar", "--save-output"])

        assert result.exit_code != 0
        assert "may still be running" in result.output
        mock_output_stage.get_recursive.assert_not_called()
        assert "Artifacts saved to" not in result.output

    def test_plan_project_with_from_stage_fails(
        self, mock_dcm_manager, runner, project_directory
    ):
        result = runner.invoke(["dcm", "plan", "fooBar", "--from", "@my_stage"])
        assert result.exit_code == 1, result.output
        assert "Stage paths are not supported" in result.output

    def test_plan_project_with_sync(
        self,
        mock_dcm_manager,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        """Test that files are synced to project stage when from_stage is not provided."""
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = (
            "MockDatabase.MockSchema.DCM_FOOBAR_1234567890_TMP_STAGE"
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "plan", "my_project"])
            assert result.exit_code == 0, result.output

            call_args = mock_dcm_manager().plan_async.call_args
            assert "DCM_FOOBAR_" in call_args.kwargs["from_stage"]
            assert call_args.kwargs["from_stage"].endswith("_TMP_STAGE")

    def test_plan_project_with_from_local_directory(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        tmp_path,
    ):
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = (
            "MockDatabase.MockSchema.DCM_FOOBAR_1234567890_TMP_STAGE"
        )
        mock_manifest_load.return_value = _manifest_without_config()

        source_dir = tmp_path / "source_project"
        source_dir.mkdir()
        manifest_file = source_dir / "manifest.yml"
        manifest_file.write_text("type: dcm_project\n")

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "plan", "my_project", "--from", str(source_dir)]
            )
            assert result.exit_code == 0, result.output

        mock_dcm_manager().sync_local_files.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            source_directory=str(source_dir),
            progress=mock.ANY,
            assets=[],
        )

        call_args = mock_dcm_manager().plan_async.call_args
        assert call_args.kwargs["from_stage"].endswith("_TMP_STAGE")

    def test_plan_with_save_output_saves_response(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        tmp_path,
    ):
        plan_response = {"version": 2, "changeset": []}
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(
            mock_cursor, json.dumps(plan_response)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "plan", "fooBar", "--save-output"])

            assert result.exit_code == 0, result.output
            _assert_json_dumped("plan", plan_response, tmp_path)

    def test_plan_with_save_output_drops_a_previous_runs_result_file(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_connect,
        mock_server_poll,
        tmp_path,
    ):
        """A result file left by an earlier run is cleared at command entry, so a
        run that writes nothing back cannot leave last run's output behind."""
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.side_effect = CliError("plan blew up")
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            out_dir = tmp_path / "out"
            out_dir.mkdir()
            (out_dir / "plan_result.json").write_text(
                '{"from": "an earlier --save-output run"}'
            )

            result = runner.invoke(["dcm", "plan", "fooBar", "--save-output"])

            assert result.exit_code != 0
            assert not (out_dir / "plan_result.json").exists()

    def test_plan_without_save_output_leaves_previous_artifacts_alone(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        tmp_path,
    ):
        """A run that writes nothing back must not delete an earlier run's output."""
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(
            mock_cursor, json.dumps({"version": 2, "changeset": []})
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            out_dir = tmp_path / "out"
            out_dir.mkdir()
            previous = out_dir / "plan_result.json"
            previous.write_text('{"from": "an earlier --save-output run"}')

            result = runner.invoke(["dcm", "plan", "fooBar"])

            assert result.exit_code == 0, result.output
            assert json.loads(previous.read_text()) == {
                "from": "an earlier --save-output run"
            }

    def test_plan_announces_artifacts_once(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        tmp_path,
    ):
        plan_response = {"version": 2, "changeset": []}
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(
            mock_cursor, json.dumps(plan_response)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "plan", "fooBar", "--save-output"])

            assert result.exit_code == 0, result.output
            assert result.output.count("Artifacts saved to") == 1

    def test_plan_announces_artifacts_when_the_response_cannot_be_parsed(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        tmp_path,
    ):
        """The reporter writes the result file before it fails to parse the
        response, so the user must still be told where it landed."""
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(
            mock_cursor, json.dumps({"not": "a plan response"})
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "plan", "fooBar", "--save-output"])

            assert result.exit_code != 0
            assert (tmp_path / "out" / "plan_result.json").exists()
            assert "Artifacts saved to" in result.output

    def test_plan_does_not_announce_without_save_output(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        tmp_path,
    ):
        plan_response = {"version": 2, "changeset": []}
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(
            mock_cursor, json.dumps(plan_response)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "plan", "fooBar"])

            assert result.exit_code == 0, result.output
            assert "Artifacts saved to" not in result.output

    def test_plan_announces_artifacts_downloaded_on_the_failure_path(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_connect,
        mock_server_poll,
        mock_output_stage,
        tmp_path,
    ):
        """output_stage downloads best-effort when the command fails, so the
        user must still be told where those artifacts landed."""

        def download_diagnostics(*args, **kwargs):
            out_dir = Path.cwd() / "out"
            out_dir.mkdir(exist_ok=True)
            (out_dir / "plan_result.json").write_text('{"errors": ["compile failed"]}')

        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.side_effect = CliError("plan blew up")
        mock_output_stage.get_recursive.side_effect = download_diagnostics
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "plan", "fooBar", "--save-output"])

            assert result.exit_code != 0
            assert (tmp_path / "out" / "plan_result.json").exists()
            assert "Artifacts saved to" in result.output

    def test_plan_does_not_announce_when_nothing_was_produced(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_connect,
        mock_server_poll,
        tmp_path,
    ):
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.side_effect = CliError("plan blew up")
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "plan", "fooBar", "--save-output"])

            assert result.exit_code != 0
            assert "Artifacts saved to" not in result.output

    def test_plan_with_save_output_keeps_downloaded_result_file(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        mock_output_stage,
        tmp_path,
    ):
        downloaded_result = {
            "version": 2,
            "changeset": [],
            "downloaded_by_backend": True,
        }
        plan_response = {"version": 2, "changeset": []}

        def download_result_file(*args, **kwargs):
            out_dir = Path.cwd() / "out"
            out_dir.mkdir(exist_ok=True)
            (out_dir / "plan_result.json").write_text(json.dumps(downloaded_result))

        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(
            mock_cursor, json.dumps(plan_response)
        )
        mock_output_stage.get_recursive.side_effect = download_result_file
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "plan", "fooBar", "--save-output"])

            assert result.exit_code == 0, result.output
            _assert_json_dumped("plan", downloaded_result, tmp_path)

    @pytest.mark.parametrize("format_name", ["json", "json_ext"])
    def test_plan_with_json_formats_returns_response(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        project_directory,
        format_name,
    ):
        plan_response = {"version": 2, "changeset": []}
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _mock_cursor_for_format(
            mock_cursor, plan_response, format_name
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "plan", "fooBar", "--format", format_name])

        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        _assert_format_result(payload, plan_response, format_name)

    def test_plan_collects_declared_env_vars_from_shell(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        monkeypatch,
    ):
        monkeypatch.setenv("DB_HOST", "prod.analytics.internal")
        monkeypatch.setenv("AWS_SECRET_KEY", "shhh")
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "plan", "fooBar"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().plan_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            delta=False,
            output_path=None,
            env_vars={"DB_HOST": "prod.analytics.internal", "AWS_SECRET_KEY": "shhh"},
            deployment_name=None,
        )

    def test_plan_omits_declared_env_var_missing_from_shell(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        monkeypatch,
    ):
        monkeypatch.delenv("DB_HOST", raising=False)
        monkeypatch.delenv("AWS_SECRET_KEY", raising=False)
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project"):
            with mock.patch(
                "snowflake.cli._plugins.dcm.env.cli_console"
            ) as mock_console:
                result = runner.invoke(["dcm", "plan", "fooBar"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().plan_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            delta=False,
            output_path=None,
            env_vars={},
            deployment_name=None,
        )
        mock_console.warning.assert_called_once()

    def test_plan_reads_env_vars_from_env_file(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        monkeypatch,
    ):
        monkeypatch.delenv("DB_HOST", raising=False)
        monkeypatch.delenv("AWS_SECRET_KEY", raising=False)
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project") as project_dir:
            (project_dir / ".env").write_text(
                "DB_HOST=prod.analytics.internal\nAWS_SECRET_KEY=shhh\n"
            )
            result = runner.invoke(
                ["dcm", "plan", "fooBar", "--env-file", str(project_dir / ".env")]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().plan_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=[],
            delta=False,
            output_path=None,
            env_vars={"DB_HOST": "prod.analytics.internal", "AWS_SECRET_KEY": "shhh"},
            deployment_name=None,
        )


class TestDCMFromDeployment:
    @pytest.mark.parametrize(
        "command,async_attr,expected_steps",
        [
            ("deploy", "deploy_async", ["RENDER", "COMPILE", "PLAN", "DEPLOY"]),
            ("plan", "plan_async", ["RENDER", "COMPILE", "PLAN"]),
        ],
    )
    def test_uses_existing_deployment_without_uploading(
        self,
        command,
        async_attr,
        expected_steps,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        mock_multistep_progress,
    ):
        getattr(mock_dcm_manager(), async_attr).return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", command, "fooBar", "--deployment", "v1"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().sync_local_files.assert_not_called()
        call_kwargs = getattr(mock_dcm_manager(), async_attr).call_args.kwargs
        assert call_kwargs["from_stage"] is None
        assert call_kwargs["deployment_name"] == "v1"
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == expected_steps
        assert "UPLOAD" not in result.output

    @pytest.mark.parametrize("command", ["deploy", "plan"])
    @pytest.mark.parametrize("deployment_first", [True, False])
    def test_rejects_variable(
        self,
        command,
        deployment_first,
        mock_dcm_manager,
        runner,
        project_directory,
    ):
        deployment = ["--deployment", "v1"]
        variable = ["-D", "key=value"]
        extra = deployment + variable if deployment_first else variable + deployment
        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", command, "fooBar", *extra])

        assert result.exit_code == 2, result.output
        assert "--deployment" in result.output
        assert "--variable" in result.output
        assert "incompatible" in result.output
        mock_dcm_manager().deploy_async.assert_not_called()
        mock_dcm_manager().plan_async.assert_not_called()
        mock_dcm_manager().sync_local_files.assert_not_called()

    @pytest.mark.parametrize("command", ["deploy", "plan"])
    @pytest.mark.parametrize("deployment_first", [True, False])
    def test_rejects_env_file(
        self,
        command,
        deployment_first,
        mock_dcm_manager,
        runner,
        project_directory,
        tmp_path,
    ):
        env_file = tmp_path / ".env"
        env_file.write_text("FOO=bar\n")
        deployment = ["--deployment", "v1"]
        env_file_args = ["--env-file", str(env_file)]
        extra = (
            deployment + env_file_args
            if deployment_first
            else env_file_args + deployment
        )
        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", command, "fooBar", *extra])

        assert result.exit_code == 2, result.output
        assert "--deployment" in result.output
        assert "--env-file" in result.output
        assert "incompatible" in result.output
        mock_dcm_manager().deploy_async.assert_not_called()
        mock_dcm_manager().plan_async.assert_not_called()
        mock_dcm_manager().sync_local_files.assert_not_called()

    def test_plan_from_deployment_with_delta(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "plan", "fooBar", "--deployment", "v1", "--delta"]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().sync_local_files.assert_not_called()
        mock_dcm_manager().plan_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage=None,
            variables=[],
            delta=True,
            output_path=None,
            env_vars={},
            deployment_name="v1",
        )

    def test_plan_from_deployment_with_save_output(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        mock_output_stage,
    ):
        mock_dcm_manager().plan_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "plan", "fooBar", "--deployment", "v1", "--save-output"]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().sync_local_files.assert_not_called()
        mock_dcm_manager().plan_async.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage=None,
            variables=[],
            delta=False,
            output_path=_created_output_path(mock_output_stage),
            env_vars={},
            deployment_name="v1",
        )

    @pytest.mark.parametrize(
        "command", ["dcm deploy", "dcm plan", "dcm drop-deployment"]
    )
    @pytest.mark.parametrize("deployment", ["", "   "])
    def test_rejects_blank_deployment(
        self,
        command,
        deployment,
        mock_dcm_manager,
        runner,
        project_directory,
        mock_server_poll,
    ):
        with project_directory("dcm_project"):
            result = runner.invoke(
                [*command.split(), "fooBar", "--deployment", deployment]
            )

        assert result.exit_code == 2, result.output
        assert "--deployment" in result.output
        assert "cannot be blank" in result.output
        mock_dcm_manager().deploy_async.assert_not_called()
        mock_dcm_manager().plan_async.assert_not_called()
        mock_dcm_manager().drop_deployment.assert_not_called()
        mock_dcm_manager().sync_local_files.assert_not_called()

    def test_deploy_from_deployment_with_skip_plan(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
        mock_multistep_progress,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "deploy", "fooBar", "--deployment", "v1", "--skip-plan"]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().sync_local_files.assert_not_called()
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == ["RENDER", "COMPILE", "DEPLOY"]
        call_kwargs = mock_dcm_manager().deploy_async.call_args.kwargs
        assert call_kwargs["from_stage"] is None
        assert call_kwargs["deployment_name"] == "v1"
        assert call_kwargs["skip_plan"] is True


class TestDCMRawAnalyze:
    def test_raw_analyze_basic(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "raw-analyze", "fooBar"])
        assert result.exit_code == 0, result.output

        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            output_path=None,
            env_vars={},
        )

    def test_raw_analyze_wires_up_expected_progress_steps(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_multistep_progress,
    ):
        # given
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        # when
        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "raw-analyze", "fooBar"])

        # then
        assert result.exit_code == 0, result.output
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == ["UPLOAD", "ANALYZE"]

    def test_raw_analyze_collects_declared_env_vars_from_shell(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        monkeypatch,
    ):
        monkeypatch.setenv("DB_HOST", "prod.analytics.internal")
        monkeypatch.setenv("AWS_SECRET_KEY", "shhh")
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "raw-analyze", "fooBar"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            output_path=None,
            env_vars={"DB_HOST": "prod.analytics.internal", "AWS_SECRET_KEY": "shhh"},
        )

    def test_raw_analyze_omits_declared_env_var_missing_from_shell(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        monkeypatch,
    ):
        monkeypatch.delenv("DB_HOST", raising=False)
        monkeypatch.delenv("AWS_SECRET_KEY", raising=False)
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project"):
            with mock.patch(
                "snowflake.cli._plugins.dcm.env.cli_console"
            ) as mock_console:
                result = runner.invoke(["dcm", "raw-analyze", "fooBar"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            output_path=None,
            env_vars={},
        )
        mock_console.warning.assert_called_once()

    def test_raw_analyze_reads_env_vars_from_env_file(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        monkeypatch,
    ):
        monkeypatch.delenv("DB_HOST", raising=False)
        monkeypatch.delenv("AWS_SECRET_KEY", raising=False)
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project") as project_dir:
            (project_dir / ".env").write_text(
                "DB_HOST=prod.analytics.internal\nAWS_SECRET_KEY=shhh\n"
            )
            result = runner.invoke(
                [
                    "dcm",
                    "raw-analyze",
                    "fooBar",
                    "--env-file",
                    str(project_dir / ".env"),
                ]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            output_path=None,
            env_vars={"DB_HOST": "prod.analytics.internal", "AWS_SECRET_KEY": "shhh"},
        )

    def test_raw_analyze_with_issues_exits(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        issue_response = _analyze_response(
            files=[
                {
                    "source_path": "sources/definitions/bad.sql",
                    "definitions": [],
                    "issues": [{"message": "syntax error", "severity": "ERROR"}],
                }
            ]
        )
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(issue_response,)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "raw-analyze", "fooBar"])
        assert result.exit_code == 1, result.output
        assert "Static analysis of DCM Project files found 1 error." in result.output

    def test_raw_analyze_with_variables(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "raw-analyze", "fooBar", "-D", "key=value"])
        assert result.exit_code == 0, result.output

        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=["key=value"],
            output_path=None,
            env_vars={},
        )

    def test_raw_analyze_with_target(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "default_target": "dev",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "raw-analyze", "--target", "dev"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            output_path=None,
            env_vars={},
        )

    def test_raw_analyze_with_default_target(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "default_target": "dev",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "raw-analyze"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            output_path=None,
            env_vars={},
        )

    def test_raw_analyze_explicit_identifier_with_target_config(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        """When explicit identifier is provided, it overrides target's project_name
        but configuration from target should still be applied."""
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "default_target": "dev",
                "targets": {
                    "dev": {
                        "project_name": "target_project",
                        "templating_config": "dev_config",
                        **_DEFAULT_TARGET_FIELDS,
                    }
                },
                "templating": {"configurations": {"dev_config": {}}},
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "raw-analyze", "explicit_project", "--target", "dev"]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("explicit_project"),
            configuration="DEV_CONFIG",
            from_stage="TMP_STAGE",
            variables=None,
            output_path=None,
            env_vars={},
        )

    def test_raw_analyze_with_from_local_directory(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = (
            "MockDatabase.MockSchema.DCM_FOOBAR_1234567890_TMP_STAGE"
        )
        mock_manifest_load.return_value = _manifest_without_config()

        source_dir = tmp_path / "source_project"
        source_dir.mkdir()
        manifest_file = source_dir / "manifest.yml"
        manifest_file.write_text("type: dcm_project\n")

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "raw-analyze", "my_project", "--from", str(source_dir)]
            )
            assert result.exit_code == 0, result.output

        mock_dcm_manager().sync_local_files.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            source_directory=str(source_dir),
            progress=mock.ANY,
            assets=[],
        )

        call_args = mock_dcm_manager().raw_analyze.call_args
        assert call_args.kwargs["from_stage"].endswith("_TMP_STAGE")

    def test_raw_analyze_with_sync(
        self,
        mock_dcm_manager,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        """Test that files are synced to project stage when from_stage is not provided."""
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = (
            "MockDatabase.MockSchema.DCM_FOOBAR_1234567890_TMP_STAGE"
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "raw-analyze", "my_project"])
            assert result.exit_code == 0, result.output

        call_args = mock_dcm_manager().raw_analyze.call_args
        assert "DCM_FOOBAR_" in call_args.kwargs["from_stage"]
        assert call_args.kwargs["from_stage"].endswith("_TMP_STAGE")

    def test_raw_analyze_with_save_output(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_output_stage,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                [
                    "dcm",
                    "raw-analyze",
                    "fooBar",
                    "--save-output",
                ]
            )
        assert result.exit_code == 0, result.output

        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            output_path=_created_output_path(mock_output_stage),
            env_vars={},
        )

    def test_raw_analyze_clears_stale_compile_result_before_running(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_connect,
        tmp_path,
    ):
        """A compile_result.json left by a previous run must not survive as if it
        described this run."""
        mock_dcm_manager().raw_analyze.side_effect = CliError("analyze blew up")
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            out_dir = tmp_path / "out"
            out_dir.mkdir()
            (out_dir / "compile_result.json").write_text('{"stale": "previous run"}')

            result = runner.invoke(["dcm", "raw-analyze", "fooBar", "--save-output"])

            assert result.exit_code != 0
            assert not (out_dir / "compile_result.json").exists()

    def test_raw_analyze_with_save_output_writes_compile_result(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        """raw-analyze's result file is compile_result.json, matching the file the
        backend itself writes."""
        analyze_response = json.loads(_analyze_response())
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(json.dumps(analyze_response),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "raw-analyze", "fooBar", "--save-output"])

            assert result.exit_code == 0, result.output
            _assert_json_dumped("compile", analyze_response, tmp_path)
            assert not (tmp_path / "out" / "raw-analyze_result.json").exists()

    def test_raw_analyze_with_save_output_keeps_downloaded_result_file(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        downloaded_result = {"files": [], "downloaded_by_backend": True}
        analyze_response = {"files": []}

        def raw_analyze_downloading_result_file(*args, **kwargs):
            out_dir = Path.cwd() / "out"
            out_dir.mkdir(exist_ok=True)
            (out_dir / "compile_result.json").write_text(json.dumps(downloaded_result))
            return mock_cursor(
                rows=[(json.dumps(analyze_response),)], columns=("result",)
            )

        mock_dcm_manager().raw_analyze.side_effect = raw_analyze_downloading_result_file
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "raw-analyze", "fooBar", "--save-output"])

            assert result.exit_code == 0, result.output
            _assert_json_dumped("compile", downloaded_result, tmp_path)

    def test_raw_analyze_from_stage_fails(
        self, mock_dcm_manager, runner, project_directory
    ):
        result = runner.invoke(["dcm", "raw-analyze", "fooBar", "--from", "@my_stage"])
        assert result.exit_code == 1, result.output
        assert "Stage paths are not supported" in result.output

    def test_raw_analyze_hidden_from_help(self, runner):
        """Test that raw-analyze command is hidden from DCM help output."""
        result = runner.invoke(["dcm", "--help"])
        assert result.exit_code == 0
        assert "raw-analyze" not in result.output

    @pytest.mark.parametrize("format_name", ["json", "json_ext"])
    def test_raw_analyze_with_json_formats_returns_response(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        project_directory,
        format_name,
    ):
        analyze_response = _analyze_response()
        mock_dcm_manager().raw_analyze.return_value = _mock_cursor_for_format(
            mock_cursor, json.loads(analyze_response), format_name
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "raw-analyze", "fooBar", "--format", format_name]
            )

        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        _assert_format_result(payload, json.loads(analyze_response), format_name)


@pytest.mark.parametrize("command", ["compile", "dependencies"])
@pytest.mark.parametrize("save_output", [False, True])
@pytest.mark.parametrize("query_fails", [False, True])
def test_analysis_commands_respect_manager_signature_and_output_lifecycle(
    command,
    save_output,
    query_fails,
    mock_dcm_manager,
    mock_manifest_load,
    mock_output_stage,
    mock_cursor,
    mock_connect,
    runner,
    tmp_path,
):
    response = mock_cursor(rows=[(_analyze_response(),)], columns=("result",))

    def analyze(**kwargs):
        mock_output_stage.get_recursive.assert_not_called()
        if query_fails:
            raise CliError("Analysis failed")
        return response

    manager = mock_dcm_manager.return_value
    manager.raw_analyze = mock.create_autospec(
        DCMProjectManager().raw_analyze, side_effect=analyze
    )
    manager.sync_local_files.return_value = "TMP_STAGE"
    mock_manifest_load.return_value = _manifest_without_config()
    arguments = ["dcm", command, "fooBar"]
    if save_output:
        arguments.append("--save-output")

    with change_directory(tmp_path):
        result = runner.invoke(arguments)

    assert result.exit_code == (1 if query_fails else 0), result.output
    if query_fails:
        assert "Analysis failed" in result.output
    expected_output_path = (
        _created_output_path(mock_output_stage) if save_output else None
    )
    manager.raw_analyze.assert_called_once_with(
        project_identifier=FQN.from_string("fooBar"),
        configuration=None,
        from_stage="TMP_STAGE",
        variables=None,
        output_path=expected_output_path,
    )
    if save_output:
        mock_output_stage.create.assert_called_once()
        mock_output_stage.get_recursive.assert_called_once_with(
            stage_path=expected_output_path, dest_path=Path("out"), parallel=1
        )
    else:
        mock_output_stage.create.assert_not_called()
        mock_output_stage.get_recursive.assert_not_called()


class TestDCMAnalyze:
    def test_analyze_basic_no_errors(
        self,
        mock_dcm_manager,
        mock_multistep_progress,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "compile", "fooBar"])

        assert result.exit_code == 0, result.output
        assert "Static analysis of DCM Project files found no errors." in result.output

        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            output_path=None,
        )

    def test_analyze_with_errors_exits_with_formatted_output(
        self,
        mock_dcm_manager,
        mock_multistep_progress,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        error_response = _analyze_response(
            files=[
                {
                    "source_path": "sources/definitions/bad.sql",
                    "definitions": [
                        {
                            "id": {
                                "name": "MY_TABLE",
                                "schema": "PUBLIC",
                                "database": "MY_DB",
                                "domain": "TABLE",
                            },
                            "refined_domain": "table",
                            "issues": [
                                {
                                    "source_position": {"line": 3, "column": 0},
                                    "message": "column FOO not found",
                                    "code": "001632",
                                    "type": "syntax_error",
                                    "severity": "ERROR",
                                }
                            ],
                        }
                    ],
                    "issues": [
                        {
                            "source_position": {"line": 1, "column": 0},
                            "message": "file-level syntax error",
                            "code": "001597",
                            "type": "syntax_error",
                            "severity": "ERROR",
                        }
                    ],
                },
                {
                    "source_path": "sources/definitions/ok.sql",
                    "definitions": [
                        {"id": {"name": "OK", "domain": "TABLE"}, "issues": []}
                    ],
                    "issues": [],
                },
            ]
        )
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(error_response,)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "compile", "fooBar"])

        assert result.exit_code == 1, result.output
        assert "sources/definitions/bad.sql" in result.output
        assert "file-level syntax error" in result.output
        assert "MY_DB.PUBLIC.MY_TABLE (TABLE)" in result.output
        assert "column FOO not found" in result.output
        # Error codes are not rendered; line:col positions are.
        assert "[001597]" not in result.output
        assert "[001632]" not in result.output
        assert "line 1:0:" in result.output
        assert "line 3:0:" in result.output
        assert "Static analysis of DCM Project files found 2 errors." in result.output
        assert "sources/definitions/ok.sql" not in result.output

    def test_analyze_with_variables(
        self,
        mock_dcm_manager,
        mock_multistep_progress,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "compile", "fooBar", "-D", "key=value"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=["key=value"],
            output_path=None,
        )

    def test_analyze_with_target(
        self,
        mock_dcm_manager,
        mock_multistep_progress,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "default_target": "dev",
                "targets": {
                    "dev": {
                        "project_name": "my_project",
                        "templating_config": "dev_config",
                        **_DEFAULT_TARGET_FIELDS,
                    }
                },
                "templating": {"configurations": {"dev_config": {}}},
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "compile", "--target", "dev"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            configuration="DEV_CONFIG",
            from_stage="TMP_STAGE",
            variables=None,
            output_path=None,
        )

    def test_analyze_with_save_output(
        self,
        mock_dcm_manager,
        mock_output_stage,
        mock_multistep_progress,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_analyze_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "compile", "fooBar", "--save-output"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            output_path=_created_output_path(mock_output_stage),
        )

    def test_analyze_with_save_output_saves_response(
        self,
        mock_dcm_manager,
        mock_multistep_progress,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        analyze_response = {
            "files": [
                {
                    "source_path": "sources/definitions/ok.sql",
                    "definitions": [
                        {
                            "id": {"name": "OK", "domain": "TABLE"},
                            "refined_domain": "table",
                            "issues": [],
                        }
                    ],
                    "issues": [],
                }
            ]
        }
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(json.dumps(analyze_response),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "compile", "fooBar", "--save-output"])

            assert result.exit_code == 0, result.output
            _assert_json_dumped("compile", analyze_response, tmp_path)

    def test_analyze_from_stage_fails(
        self, mock_dcm_manager, runner, project_directory
    ):
        result = runner.invoke(["dcm", "compile", "fooBar", "--from", "@my_stage"])
        assert result.exit_code == 1, result.output
        assert "Stage paths are not supported" in result.output

    @pytest.mark.parametrize("format_name", ["json", "json_ext"])
    def test_analyze_with_json_formats_returns_response(
        self,
        mock_dcm_manager,
        mock_multistep_progress,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        project_directory,
        format_name,
    ):
        analyze_response = _analyze_response()
        mock_dcm_manager().raw_analyze.return_value = _mock_cursor_for_format(
            mock_cursor, json.loads(analyze_response), format_name
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "compile", "fooBar", "--format", format_name]
            )

        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        _assert_format_result(payload, json.loads(analyze_response), format_name)


def _dependencies_response():
    """Analyze response with a table feeding a dynamic table (one edge)."""
    return json.dumps(
        {
            "files": [
                {
                    "source_path": "sources/definitions/raw.sql",
                    "definitions": [
                        {
                            "id": {
                                "name": "CUSTOMER",
                                "schema": "RAW",
                                "database": "DB",
                                "domain": "TABLE",
                            },
                            "dependencies": [],
                            "refined_domain": "table",
                            "issues": [],
                        }
                    ],
                    "issues": [],
                },
                {
                    "source_path": "sources/definitions/analytics.sql",
                    "definitions": [
                        {
                            "id": {
                                "name": "ENRICHED",
                                "schema": "ANALYTICS",
                                "database": "DB",
                                "domain": "TABLE",
                            },
                            "dependencies": [
                                {
                                    "source_id": {
                                        "name": "CUSTOMER",
                                        "schema": "RAW",
                                        "database": "DB",
                                        "domain": "TABLE",
                                    }
                                }
                            ],
                            "refined_domain": "dynamic_table",
                            "properties": [{"name": "TARGET_LAG", "value": "1 day"}],
                            "issues": [],
                        }
                    ],
                    "issues": [],
                },
            ]
        }
    )


class TestDCMDependencies:
    def test_dependencies_writes_markdown_and_links_to_it(
        self,
        mock_dcm_manager,
        mock_multistep_progress,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_dependencies_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "dependencies", "fooBar"])

            assert result.exit_code == 0, result.output

            dependencies_file = tmp_path / "out" / "dependencies.md"
            assert dependencies_file.exists()
            content = dependencies_file.read_text()

        assert "# DCM Project dependencies for" in content
        assert "flowchart LR" in content
        assert "Table: CUSTOMER\\nDB.RAW" in content
        assert "Dynamic Table [lag: 1 day]\\nENRICHED\\nDB.ANALYTICS" in content
        assert "CUSTOMER --> ENRICHED" in content

        # The CLI points the user at the generated file.
        assert "dependencies.md" in result.output

        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            output_path=None,
        )

    def test_dependencies_with_variables(
        self,
        mock_dcm_manager,
        mock_multistep_progress,
        mock_manifest_load,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        mock_dcm_manager().raw_analyze.return_value = mock_cursor(
            rows=[(_dependencies_response(),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "dependencies", "fooBar", "-D", "key=value"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().raw_analyze.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=["key=value"],
            output_path=None,
        )

    def test_dependencies_shown_in_help(self, runner):
        result = runner.invoke(["dcm", "--help"])
        assert result.exit_code == 0
        assert "dependencies" in result.output

    def test_dependencies_from_stage_fails(self, mock_dcm_manager, runner, tmp_path):
        with change_directory(tmp_path):
            result = runner.invoke(
                ["dcm", "dependencies", "fooBar", "--from", "@my_stage"]
            )
        assert result.exit_code == 1, result.output
        assert "Stage paths are not supported" in result.output


class TestDCMList:
    def test_list_command_alias(self, mock_connect, runner):
        result = runner.invoke(
            [
                "object",
                "list",
                "dcm",
                "--like",
                "%PROJECT_NAME%",
                "--in",
                "database",
                "my_db",
            ]
        )

        assert result.exit_code == 0, result.output
        result = runner.invoke(
            ["dcm", "list", "--like", "%PROJECT_NAME%", "--in", "database", "my_db"],
            catch_exceptions=False,
        )
        assert result.exit_code == 0, result.output

        queries = mock_connect.mocked_ctx.get_queries()
        assert len(queries) == 2
        assert (
            queries[0]
            == queries[1]
            == "show DCM Projects like '%PROJECT_NAME%' in database my_db"
        )

    @pytest.mark.parametrize(
        "terse, limit, expected_query_suffix",
        [
            (True, None, "show terse DCM Projects like '%%'"),
            (False, 10, "show DCM Projects like '%%' limit 10"),
            (False, 5, "show DCM Projects like '%%' limit 5"),
            (True, 10, "show terse DCM Projects like '%%' limit 10"),
        ],
    )
    def test_dcm_list_with_terse_and_limit_options(
        self, mock_connect, terse, limit, expected_query_suffix, runner
    ):
        """Test DCM list command with TERSE and LIMIT options."""
        cmd = ["dcm", "list"]

        if terse:
            cmd.extend(["--terse"])
        if limit is not None:
            cmd.extend(["--limit", str(limit)])

        result = runner.invoke(cmd, catch_exceptions=False)
        assert result.exit_code == 0, result.output

        queries = mock_connect.mocked_ctx.get_queries()
        assert len(queries) == 1
        assert queries[0] == expected_query_suffix

    def test_dcm_list_with_all_options_combined(self, mock_connect, runner):
        """Test DCM list command with all options (like, scope, terse, limit) combined."""
        result = runner.invoke(
            [
                "dcm",
                "list",
                "--like",
                "test%",
                "--in",
                "database",
                "my_db",
                "--terse",
                "--limit",
                "20",
            ],
            catch_exceptions=False,
        )

        assert result.exit_code == 0, result.output

        queries = mock_connect.mocked_ctx.get_queries()
        assert len(queries) == 1
        expected_query = (
            "show terse DCM Projects like 'test%' in database my_db limit 20"
        )
        assert queries[0] == expected_query


class TestDCMListDeployments:
    def test_list_deployments(self, mock_dcm_manager, runner):
        result = runner.invoke(["dcm", "list-deployments", "fooBar"])

        assert result.exit_code == 0, result.output

        mock_dcm_manager().list_deployments.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar")
        )

    def test_list_deployments_with_target_flag(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        project_directory,
    ):
        mock_dcm_manager().list_deployments.return_value = mock_cursor(
            rows=[], columns=("name",)
        )
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "list-deployments", "--target", "dev"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().list_deployments.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )


class TestDCMDropDeployment:
    def test_drop_deployment_requires_deployment(self, mock_dcm_manager, runner):
        result = runner.invoke(["dcm", "drop-deployment", "fooBar"])

        assert result.exit_code == 2, result.output
        assert "Missing option '--deployment'" in result.output
        mock_dcm_manager().drop_deployment.assert_not_called()

    @pytest.mark.parametrize("if_exists", [True, False])
    def test_drop_deployment(self, mock_dcm_manager, runner, if_exists):
        command = ["dcm", "drop-deployment", "fooBar", "--deployment", "v1"]
        if if_exists:
            command.append("--if-exists")

        result = runner.invoke(command)

        assert result.exit_code == 0, result.output
        assert "Deployment 'v1' dropped from DCM Project 'fooBar'" in result.output

        mock_dcm_manager().drop_deployment.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            deployment_name="v1",
            if_exists=if_exists,
        )

    @pytest.mark.parametrize(
        "deployment_name,should_warn",
        [
            ("deployment", True),
            ("DEPLOYMENT", True),
            ("Deployment", True),
            ("DEPLOYMENT$1", False),
            ("v1", False),
            ("my_deployment", False),
            ("deployment1", False),
            ("actual_deployment", False),
        ],
    )
    def test_drop_deployment_shell_expansion_warning(
        self, mock_dcm_manager, runner, deployment_name, should_warn
    ):
        """Test that warning is displayed for deployment names that look like shell expansion results."""
        result = runner.invoke(
            ["dcm", "drop-deployment", "fooBar", "--deployment", deployment_name]
        )

        assert result.exit_code == 0, result.output

        if should_warn:
            assert "might be truncated due to shell expansion" in result.output
            assert "try using single quotes" in result.output
        else:
            assert "might be truncated due to shell expansion" not in result.output

        mock_dcm_manager().drop_deployment.assert_called_once_with(
            project_identifier=FQN.from_string("fooBar"),
            deployment_name=deployment_name,
            if_exists=False,
        )


class TestDCMDrop:
    def test_drop_project(self, mock_connect, runner):
        result = runner.invoke(
            [
                "object",
                "drop",
                "dcm",
                "my_project",
            ]
        )

        assert result.exit_code == 0, result.output

        result = runner.invoke(
            ["dcm", "drop", "my_project"],
            catch_exceptions=False,
        )
        assert result.exit_code == 0, result.output

        queries = mock_connect.mocked_ctx.get_queries()
        assert len(queries) == 2
        assert queries[0] == queries[1] == "drop DCM Project IDENTIFIER('my_project')"

    def test_drop_with_target_flag(
        self,
        mock_object_manager,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        project_directory,
    ):
        mock_object_manager().drop.return_value = mock_cursor(
            rows=[], columns=("status",)
        )
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "drop", "--target", "dev"])

        assert result.exit_code == 0, result.output
        mock_object_manager().drop.assert_called_once_with(
            object_type="dcm",
            fqn=FQN.from_string("my_project"),
            if_exists=False,
        )


class TestDCMDescribe:
    def test_describe_command_alias(self, mock_connect, runner):
        result = runner.invoke(
            [
                "object",
                "describe",
                "dcm",
                "PROJECT_NAME",
            ]
        )

        assert result.exit_code == 0, result.output
        result = runner.invoke(
            ["dcm", "describe", "PROJECT_NAME"],
            catch_exceptions=False,
        )
        assert result.exit_code == 0, result.output

        queries = mock_connect.mocked_ctx.get_queries()
        assert len(queries) == 2
        assert (
            queries[0]
            == queries[1]
            == "describe DCM Project IDENTIFIER('PROJECT_NAME')"
        )

    def test_describe_with_target_flag(
        self,
        mock_object_manager,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        project_directory,
    ):
        mock_object_manager().describe.return_value = mock_cursor(
            rows=[], columns=("name",)
        )
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "describe", "--target", "dev"])

        assert result.exit_code == 0, result.output
        mock_object_manager().describe.assert_called_once_with(
            object_type="dcm",
            fqn=FQN.from_string("my_project"),
        )


class TestDCMPreview:
    def test_preview_basic(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        mock_dcm_manager().preview.return_value = mock_cursor(
            rows=[(1, "Alice", "alice@example.com"), (2, "Bob", "bob@example.com")],
            columns=("id", "name", "email"),
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "preview", "my_project", "--object", "my_table"]
            )

        assert result.exit_code == 0, result.output

        mock_dcm_manager().preview.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            object_identifier=FQN.from_string("my_table"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            limit=None,
            env_vars={},
        )

    def test_preview_wires_up_expected_progress_steps(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_multistep_progress,
    ):
        # given
        mock_dcm_manager().preview.return_value = mock_cursor(
            rows=[(1, "Alice", "alice@example.com")],
            columns=("id", "name", "email"),
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        # when
        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "preview", "my_project", "--object", "my_table"]
            )

        # then
        assert result.exit_code == 0, result.output
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == ["UPLOAD", "PREVIEW"]

    def test_preview_with_from_stage_fails(
        self, mock_dcm_manager, runner, project_directory
    ):
        result = runner.invoke(
            [
                "dcm",
                "preview",
                "my_project",
                "--object",
                "my_table",
                "--from",
                "@my_stage",
            ]
        )
        assert result.exit_code == 1, result.output
        assert "Stage paths are not supported" in result.output

    @pytest.mark.parametrize(
        "extra_args,expected_vars,expected_limit",
        [
            (
                ["-D", "key=value", "--limit", "10"],
                ["key=value"],
                10,
            ),
            (
                ["-D", "var1=val1", "-D", "var2=val2", "--limit", "5"],
                ["var1=val1", "var2=val2"],
                5,
            ),
            (
                ["--limit", "100"],
                None,
                100,
            ),
        ],
    )
    def test_preview_with_various_options(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        extra_args,
        expected_vars,
        expected_limit,
    ):
        mock_dcm_manager().preview.return_value = mock_cursor(
            rows=[(1, "Alice", "alice@example.com")],
            columns=("id", "name", "email"),
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                [
                    "dcm",
                    "preview",
                    "my_project",
                    "--object",
                    "my_table",
                ]
                + extra_args
            )
        assert result.exit_code == 0, result.output

        mock_dcm_manager().preview.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            object_identifier=FQN.from_string("my_table"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=expected_vars,
            limit=expected_limit,
            env_vars={},
        )

    def test_preview_without_object_fails(self, runner, project_directory):
        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "preview", "my_project"])

        assert result.exit_code == 2
        assert "Missing option '--object'" in result.output

    def test_preview_collects_declared_env_vars_from_shell(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        monkeypatch,
    ):
        monkeypatch.setenv("DB_HOST", "prod.analytics.internal")
        monkeypatch.setenv("AWS_SECRET_KEY", "shhh")
        mock_dcm_manager().preview.return_value = mock_cursor(
            rows=[(1, "Alice", "alice@example.com")],
            columns=("id", "name", "email"),
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "preview", "my_project", "--object", "my_table"]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().preview.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            object_identifier=FQN.from_string("my_table"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            limit=None,
            env_vars={"DB_HOST": "prod.analytics.internal", "AWS_SECRET_KEY": "shhh"},
        )

    def test_preview_omits_declared_env_var_missing_from_shell(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        monkeypatch,
    ):
        monkeypatch.delenv("DB_HOST", raising=False)
        monkeypatch.delenv("AWS_SECRET_KEY", raising=False)
        mock_dcm_manager().preview.return_value = mock_cursor(
            rows=[(1, "Alice", "alice@example.com")],
            columns=("id", "name", "email"),
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project"):
            with mock.patch(
                "snowflake.cli._plugins.dcm.env.cli_console"
            ) as mock_console:
                result = runner.invoke(
                    ["dcm", "preview", "my_project", "--object", "my_table"]
                )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().preview.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            object_identifier=FQN.from_string("my_table"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            limit=None,
            env_vars={},
        )
        mock_console.warning.assert_called_once()

    def test_preview_reads_env_vars_from_env_file(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        monkeypatch,
    ):
        monkeypatch.delenv("DB_HOST", raising=False)
        monkeypatch.delenv("AWS_SECRET_KEY", raising=False)
        mock_dcm_manager().preview.return_value = mock_cursor(
            rows=[(1, "Alice", "alice@example.com")],
            columns=("id", "name", "email"),
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_with_env_vars()

        with project_directory("dcm_project") as project_dir:
            (project_dir / ".env").write_text(
                "DB_HOST=prod.analytics.internal\nAWS_SECRET_KEY=shhh\n"
            )
            result = runner.invoke(
                [
                    "dcm",
                    "preview",
                    "my_project",
                    "--object",
                    "my_table",
                    "--env-file",
                    str(project_dir / ".env"),
                ]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().preview.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            object_identifier=FQN.from_string("my_table"),
            configuration=None,
            from_stage="TMP_STAGE",
            variables=None,
            limit=None,
            env_vars={"DB_HOST": "prod.analytics.internal", "AWS_SECRET_KEY": "shhh"},
        )


class TestDCMRefresh:
    def test_refresh_with_outdated_tables(
        self, mock_dcm_manager, runner, mock_cursor, snapshot
    ):
        refresh_result = {
            "dts_refresh_result": {
                "refreshed_tables": [
                    {
                        "table_name": "JW_DCM_TESTALL.ANALYTICS.DYNAMIC_EMPLOYEES",
                        "data_timestamp": "1760357032.175",
                        "statistics": {
                            "inserted_rows": 12345,
                            "deleted_rows": 999999999995,
                        },
                    }
                ]
            }
        }
        mock_dcm_manager().refresh.return_value = mock_cursor(
            rows=[(json.dumps(refresh_result),)], columns=("result",)
        )

        result = runner.invoke(["dcm", "refresh", "my_project"])

        assert result.exit_code == 0, result.output
        assert result.output == snapshot
        mock_dcm_manager().refresh.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )

    def test_refresh_with_fresh_tables(
        self, mock_dcm_manager, runner, mock_cursor, snapshot
    ):
        refresh_result = {
            "dts_refresh_result": {
                "refreshed_tables": [
                    {
                        "table_name": "JW_DCM_TESTALL.ANALYTICS.DYNAMIC_EMPLOYEES",
                        "data_timestamp": "1760356974.543",
                        "statistics": {"inserted_rows": 0, "deleted_rows": 0},
                    }
                ]
            }
        }
        mock_dcm_manager().refresh.return_value = mock_cursor(
            rows=[(json.dumps(refresh_result),)], columns=("result",)
        )

        result = runner.invoke(["dcm", "refresh", "my_project"])

        assert result.exit_code == 0, result.output
        assert result.output == snapshot
        mock_dcm_manager().refresh.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )

    def test_refresh_with_no_dynamic_tables(
        self, mock_dcm_manager, runner, mock_cursor, snapshot
    ):
        refresh_result = {"dts_refresh_result": {"refreshed_tables": []}}
        mock_dcm_manager().refresh.return_value = mock_cursor(
            rows=[(json.dumps(refresh_result),)], columns=("result",)
        )

        result = runner.invoke(["dcm", "refresh", "my_project"])

        assert result.exit_code == 0, result.output
        assert result.output == snapshot
        mock_dcm_manager().refresh.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )

    def test_refresh_with_target_flag(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        project_directory,
    ):
        refresh_result = {"dts_refresh_result": {"refreshed_tables": []}}
        mock_dcm_manager().refresh.return_value = mock_cursor(
            rows=[(json.dumps(refresh_result),)], columns=("result",)
        )
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "refresh", "--target", "dev"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().refresh.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )

    def test_refresh_with_save_output(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        tmp_path,
    ):
        refresh_result = {
            "dts_refresh_result": {
                "refreshed_tables": [
                    {
                        "table_name": "DB.SCHEMA.DYNAMIC_TABLE",
                        "statistics": {"inserted_rows": 0, "deleted_rows": 0},
                    }
                ]
            }
        }
        mock_dcm_manager().refresh.return_value = mock_cursor(
            rows=[(json.dumps(refresh_result),)], columns=("result",)
        )

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "refresh", "my_project", "--save-output"])

            assert result.exit_code == 0, result.output
            _assert_json_dumped("refresh", refresh_result, tmp_path)

    @pytest.mark.parametrize("format_name", ["json", "json_ext"])
    def test_refresh_with_json_formats_returns_response(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        format_name,
    ):
        refresh_result = {
            "dts_refresh_result": {
                "refreshed_tables": [
                    {
                        "table_name": "DB.SCHEMA.DYNAMIC_TABLE",
                        "statistics": {"inserted_rows": 0, "deleted_rows": 0},
                    }
                ]
            }
        }
        mock_dcm_manager().refresh.return_value = _mock_cursor_for_format(
            mock_cursor, refresh_result, format_name
        )

        result = runner.invoke(
            ["dcm", "refresh", "my_project", "--format", format_name]
        )

        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        _assert_format_result(payload, refresh_result, format_name)


class TestDCMTest:
    """Covers `dcm test`: the default/--expectations legacy check, the
    --script/--all-scripts script-based check, and their combination."""

    def test_test_all_passing(self, mock_dcm_manager, runner, mock_cursor, snapshot):
        test_result = {
            "expectations": [
                {
                    "table_name": "DB.SCHEMA.EMPLOYEES",
                    "expectation_name": "ROW_COUNT_CHECK",
                    "expectation_violated": False,
                },
                {
                    "table_name": "DB.SCHEMA.ORDERS",
                    "expectation_name": "NULL_CHECK",
                    "expectation_violated": False,
                },
            ]
        }
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps(test_result),)], columns=("result",)
        )

        result = runner.invoke(["dcm", "test", "my_project"])

        assert result.exit_code == 0, result.output
        assert result.output == snapshot
        mock_dcm_manager().test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )

    def test_test_with_failures(self, mock_dcm_manager, runner, mock_cursor, snapshot):
        test_result = {
            "expectations": [
                {
                    "table_name": "DB.SCHEMA.EMPLOYEES",
                    "expectation_name": "ROW_COUNT_CHECK",
                    "expectation_violated": False,
                },
                {
                    "table_name": "DB.SCHEMA.ORDERS",
                    "expectation_name": "NULL_CHECK",
                    "expectation_violated": True,
                    "expectation_expression": "= 0",
                    "metric_name": "null_count",
                    "value": 15,
                },
            ]
        }
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps(test_result),)], columns=("result",)
        )

        result = runner.invoke(["dcm", "test", "my_project"])

        assert result.exit_code == 1, result.output
        assert result.output == snapshot
        mock_dcm_manager().test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )

    def test_test_no_expectations(
        self, mock_dcm_manager, runner, mock_cursor, snapshot
    ):
        test_result = {"expectations": []}
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps(test_result),)], columns=("result",)
        )

        result = runner.invoke(["dcm", "test", "my_project"])

        assert result.exit_code == 0, result.output
        assert result.output == snapshot
        mock_dcm_manager().test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )

    def test_test_with_target_flag(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        mock_cursor,
        project_directory,
    ):
        test_result = {"expectations": []}
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps(test_result),)], columns=("result",)
        )
        mock_manifest_load.return_value = DCMManifest.from_dict(
            {
                "manifest_version": 2,
                "type": "dcm_project",
                "targets": {
                    "dev": {"project_name": "my_project", **_DEFAULT_TARGET_FIELDS}
                },
            }
        )

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "test", "--target", "dev"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )

    def test_test_with_save_output(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        tmp_path,
    ):
        test_result = {
            "expectations": [
                {
                    "table_name": "DB.SCHEMA.EMPLOYEES",
                    "expectation_name": "ROW_COUNT_CHECK",
                    "expectation_violated": False,
                }
            ]
        }
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps(test_result),)], columns=("result",)
        )

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "test", "my_project", "--save-output"])

            assert result.exit_code == 0, result.output
            _assert_json_dumped("test", test_result, tmp_path)

    @pytest.mark.parametrize("format_name", ["json", "json_ext"])
    def test_test_with_json_formats_returns_response(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        format_name,
    ):
        test_result = {
            "expectations": [
                {
                    "table_name": "DB.SCHEMA.EMPLOYEES",
                    "expectation_name": "ROW_COUNT_CHECK",
                    "expectation_violated": False,
                }
            ]
        }
        mock_dcm_manager().test.return_value = _mock_cursor_for_format(
            mock_cursor, test_result, format_name
        )

        result = runner.invoke(["dcm", "test", "my_project", "--format", format_name])

        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        _assert_format_result(payload, test_result, format_name)

    def test_test_with_expectations_flag_behaves_like_default(
        self, mock_dcm_manager, runner, mock_cursor
    ):
        test_result = {"expectations": []}
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps(test_result),)], columns=("result",)
        )

        result = runner.invoke(["dcm", "test", "my_project", "--expectations"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )
        mock_dcm_manager().unit_test.assert_not_called()

    def test_all_scripts_basic(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        unit_test_result = {
            "status": "SUCCESSFUL",
            "scripts": [{"script_name": "check_customers", "passed": True}],
        }
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps(unit_test_result),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "test", "my_project", "--all-scripts"])

        assert result.exit_code == 0, result.output
        mock_dcm_manager().unit_test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            from_stage="TMP_STAGE",
            configuration=None,
            variables=None,
            scripts=None,
            env_vars={},
            output_path=None,
        )
        mock_dcm_manager().test.assert_not_called()

    def test_all_scripts_wires_up_expected_progress_steps(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_multistep_progress,
    ):
        unit_test_result = {"status": "SUCCESSFUL", "scripts": []}
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps(unit_test_result),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "test", "my_project", "--all-scripts"])

        assert result.exit_code == 0, result.output
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == ["UPLOAD", "TEST"]

    @pytest.mark.parametrize(
        "cli_args,expected_scripts",
        [
            (["--all-scripts"], None),
            (["--script", "check_customers"], ["check_customers"]),
            (
                # Repeating the flag is the only way to pass multiple scripts;
                # order is preserved exactly as given, all the way to the SQL
                # sent to the backend (see test_get_scripts_query).
                [
                    "--script",
                    "check_orders",
                    "--script",
                    "check_customers",
                    "--script",
                    "check_products",
                ],
                ["check_orders", "check_customers", "check_products"],
            ),
            (
                # A comma is a literal character in a script name, never a
                # separator - the CLI never splits on it.
                ["--script", "check_customers,check_orders"],
                ["check_customers,check_orders"],
            ),
            (
                # Script names are identifiers: never folded to upper/lower
                # case by the CLI. Exact casing is preserved end-to-end so it
                # can be matched against the (typically lowercase) on-disk
                # filename once double-quoted in the SQL sent to the backend.
                ["--script", "CheckCustomers"],
                ["CheckCustomers"],
            ),
        ],
    )
    def test_script_option_parsing(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        cli_args,
        expected_scripts,
    ):
        unit_test_result = {"status": "SUCCESSFUL", "scripts": []}
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps(unit_test_result),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "test", "my_project"] + cli_args)

        assert result.exit_code == 0, result.output
        mock_dcm_manager().unit_test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            from_stage="TMP_STAGE",
            configuration=None,
            variables=None,
            scripts=expected_scripts,
            env_vars={},
            output_path=None,
        )

    def test_whitespace_only_script_name_is_not_silently_dropped(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        """A blank/whitespace --script value must not be silently filtered
        down to an empty list - that would flip use_scripts to False and
        silently run the old expectations-only check instead of the script
        test the user asked for. It reaches the server as a literal (if odd)
        script name and fails loudly there, the same way any other
        nonexistent script does."""
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_dcm_manager().unit_test.side_effect = CliError(
            "SQL compilation error: Script file not found"
        )
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "test", "my_project", "--script", " "])

        assert result.exit_code != 0, result.output
        mock_dcm_manager().unit_test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            from_stage="TMP_STAGE",
            configuration=None,
            variables=None,
            scripts=[" "],
            env_vars={},
            output_path=None,
        )
        mock_dcm_manager().test.assert_not_called()

    def test_all_scripts_with_failures(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        unit_test_result = {
            "status": "FAILED",
            "scripts": [
                {
                    "script_name": "check_orders",
                    "passed": False,
                    "error_message": "expected 10 rows, got 3",
                }
            ],
        }
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps(unit_test_result),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "test", "my_project", "--all-scripts"])

        assert result.exit_code == 1, result.output
        assert "check_orders" in result.output
        assert "expected 10 rows, got 3" in result.output

    def test_all_scripts_with_save_output(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        unit_test_result = {
            "status": "SUCCESSFUL",
            "scripts": [{"script_name": "check_customers", "passed": True}],
        }
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps(unit_test_result),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project") as project_dir:
            result = runner.invoke(
                ["dcm", "test", "my_project", "--all-scripts", "--save-output"]
            )

            assert result.exit_code == 0, result.output
            _assert_json_dumped("unit_test", unit_test_result, project_dir)

    def test_all_scripts_with_save_output_passes_scoped_output_path(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_output_stage,
    ):
        unit_test_result = {"status": "SUCCESSFUL", "scripts": []}
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps(unit_test_result),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "test", "my_project", "--all-scripts", "--save-output"]
            )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().unit_test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project"),
            from_stage="TMP_STAGE",
            configuration=None,
            variables=None,
            scripts=None,
            env_vars={},
            output_path=f"{_created_output_path(mock_output_stage)}/test",
        )
        mock_output_stage.get_recursive.assert_called_once()

    def test_all_scripts_without_save_output_creates_no_output_stage(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_output_stage,
    ):
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps({"status": "SUCCESSFUL", "scripts": []}),)],
            columns=("result",),
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "test", "my_project", "--all-scripts"])

        assert result.exit_code == 0, result.output
        assert mock_dcm_manager().unit_test.call_args.kwargs["output_path"] is None
        mock_output_stage.create.assert_not_called()
        mock_output_stage.get_recursive.assert_not_called()

    def test_scripts_and_expectations_with_save_output_keep_both_results(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_output_stage,
    ):
        """The backend's scripts file is test_result.json, same as the expectations
        reporter's own file - it must land under out/test/ so both survive."""
        backend_file = {"version": 2, "status": "SUCCESSFUL", "from_backend": True}
        unit_test_result = {"status": "SUCCESSFUL", "scripts": []}
        expectations_result = {"status": "SUCCESSFUL", "expectations": []}

        def download_backend_file(stage_path, dest_path, **kwargs):
            (dest_path / "test").mkdir(parents=True, exist_ok=True)
            (dest_path / "test" / "test_result.json").write_text(
                json.dumps(backend_file)
            )

        mock_output_stage.get_recursive.side_effect = download_backend_file
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps(unit_test_result),)], columns=("result",)
        )
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps(expectations_result),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project") as project_dir:
            result = runner.invoke(
                [
                    "dcm",
                    "test",
                    "my_project",
                    "--all-scripts",
                    "--expectations",
                    "--save-output",
                ]
            )

            assert result.exit_code == 0, result.output
            out_dir = project_dir / "out"
            assert (
                json.loads((out_dir / "test" / "test_result.json").read_text())
                == backend_file
            )
            _assert_json_dumped("test", expectations_result, project_dir)
            _assert_json_dumped("unit_test", unit_test_result, project_dir)

    @pytest.mark.parametrize("format_name", ["json", "json_ext"])
    def test_all_scripts_with_json_formats_returns_response(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        format_name,
    ):
        unit_test_result = {
            "status": "SUCCESSFUL",
            "scripts": [{"script_name": "check_customers", "passed": True}],
        }
        mock_dcm_manager().unit_test.return_value = _mock_cursor_for_format(
            mock_cursor, unit_test_result, format_name
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "test", "my_project", "--all-scripts", "--format", format_name]
            )

        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        _assert_format_result(payload, unit_test_result, format_name)

    def test_script_and_all_scripts_together_is_error(self, mock_dcm_manager, runner):
        result = runner.invoke(
            ["dcm", "test", "my_project", "--script", "foo", "--all-scripts"]
        )

        assert result.exit_code == 1, result.output
        assert "--script and --all-scripts cannot be used together." in result.output
        mock_dcm_manager().unit_test.assert_not_called()
        mock_dcm_manager().test.assert_not_called()

    @pytest.mark.parametrize(
        "extra_args", [["--all-scripts"], ["--script", "check_customers"]]
    )
    def test_scripts_without_manifest_raises_clear_error(
        self, mock_dcm_manager, runner, tmp_path, extra_args
    ):
        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "test", "my_project"] + extra_args)

        assert result.exit_code == 1, result.output
        assert "--script and --all-scripts" in result.output
        assert "manifest.yml" in result.output
        mock_dcm_manager().unit_test.assert_not_called()

    def test_combined_runs_scripts_then_expectations(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_multistep_progress,
    ):
        unit_test_result = {"status": "SUCCESSFUL", "scripts": []}
        test_result = {"expectations": []}
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps(unit_test_result),)], columns=("result",)
        )
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps(test_result),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "test", "my_project", "--all-scripts", "--expectations"]
            )

        assert result.exit_code == 0, result.output
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == ["UPLOAD", "TEST", "EXPECTATIONS"]

        called_names = [call[0] for call in mock_dcm_manager.return_value.method_calls]
        assert called_names.index("unit_test") < called_names.index("test")

    def test_combined_failure_in_scripts_still_runs_expectations_and_surfaces_both(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        unit_test_result = {
            "status": "FAILED",
            "scripts": [
                {
                    "script_name": "check_orders",
                    "passed": False,
                    "error_message": "expected 10 rows, got 3",
                }
            ],
        }
        test_result = {
            "expectations": [
                {
                    "table_name": "DB.SCHEMA.ORDERS",
                    "expectation_name": "NULL_CHECK",
                    "expectation_violated": True,
                    "expectation_expression": "= 0",
                    "metric_name": "null_count",
                    "value": 15,
                }
            ]
        }
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps(unit_test_result),)], columns=("result",)
        )
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps(test_result),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "test", "my_project", "--all-scripts", "--expectations"]
            )

        assert result.exit_code == 1, result.output
        assert "check_orders" in result.output
        assert "expected 10 rows, got 3" in result.output
        assert "DB.SCHEMA.ORDERS" in result.output
        mock_dcm_manager().test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )

    def test_combined_hard_exception_in_scripts_still_runs_expectations(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        """A raw exception from the script-based half (e.g. a failed upload)
        must not prevent the expectations half from running, and the overall
        command must still fail since one of the two requested checks never
        completed."""
        test_result = {"expectations": []}
        mock_dcm_manager().sync_local_files.side_effect = Exception(
            "stage upload timed out"
        )
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps(test_result),)], columns=("result",)
        )
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "test", "my_project", "--all-scripts", "--expectations"]
            )

        assert result.exit_code != 0, result.output
        assert "stage upload timed out" in result.output
        mock_dcm_manager().test.assert_called_once_with(
            project_identifier=FQN.from_string("my_project")
        )

    def test_combined_hard_exception_in_expectations_still_reports_scripts_outcome(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        """Regression test for a bug found via manual testing: a raw exception
        (e.g. a SQL compilation error) from the expectations half used to
        propagate straight out of the whole command, bypassing
        _process_test_outcomes entirely and silently discarding the
        already-completed script-based half's result instead of reporting
        both."""
        unit_test_result = {
            "status": "SUCCESSFUL",
            "scripts": [{"script_name": "check_customers", "passed": True}],
        }
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps(unit_test_result),)], columns=("result",)
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_dcm_manager().test.side_effect = Exception(
            "SQL compilation error: Object does not exist"
        )
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "test", "my_project", "--all-scripts", "--expectations"]
            )

        assert result.exit_code != 0, result.output
        assert "check_customers" in result.output
        assert "SQL compilation error: Object does not exist" in result.output

    def test_combined_hard_exception_in_both_scripts_and_expectations_surfaces_both(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_connect,
    ):
        """When BOTH halves of a combined run hard-crash - not just one -
        both exception messages must appear together in the final error.
        Neither should be silently dropped just because the other also
        failed."""
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_dcm_manager().unit_test.side_effect = Exception(
            "SQL compilation error: Script file not found"
        )
        mock_dcm_manager().test.side_effect = Exception(
            "SQL compilation error: Object does not exist"
        )
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                ["dcm", "test", "my_project", "--all-scripts", "--expectations"]
            )

        assert result.exit_code != 0, result.output
        assert "SQL compilation error: Script file not found" in result.output
        assert "SQL compilation error: Object does not exist" in result.output
        mock_dcm_manager().unit_test.assert_called_once()
        mock_dcm_manager().test.assert_called_once()

    def test_solo_scripts_hard_exception_does_not_run_expectations(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_connect,
    ):
        """Solo --all-scripts has no other half to defer to, so a hard
        exception must propagate exactly as before -- and must not spuriously
        run the expectations check, which was never requested."""
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_dcm_manager().unit_test.side_effect = CliError(
            "SQL compilation error: Script file not found"
        )
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "test", "my_project", "--all-scripts"])

        assert result.exit_code != 0, result.output
        assert "SQL compilation error: Script file not found" in result.output
        mock_dcm_manager().test.assert_not_called()

    def test_solo_expectations_hard_exception_propagates_unchanged(
        self, mock_dcm_manager, runner
    ):
        """Bare `test` (expectations only) has no other half either -- confirms
        the combined-mode deferral introduced above does not change this
        path."""
        mock_dcm_manager().test.side_effect = CliError(
            "SQL compilation error: Object does not exist"
        )

        result = runner.invoke(["dcm", "test", "my_project"])

        assert result.exit_code != 0, result.output
        assert "SQL compilation error: Object does not exist" in result.output

    @pytest.mark.parametrize("format_name", ["json", "json_ext"])
    def test_combined_json_format_returns_both_payloads(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        format_name,
    ):
        unit_test_result = {
            "status": "SUCCESSFUL",
            "scripts": [{"script_name": "check_customers", "passed": True}],
        }
        test_result = {"expectations": []}
        mock_dcm_manager().unit_test.return_value = _mock_cursor_for_format(
            mock_cursor, unit_test_result, format_name
        )
        mock_dcm_manager().test.return_value = _mock_cursor_for_format(
            mock_cursor, test_result, format_name
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(
                [
                    "dcm",
                    "test",
                    "my_project",
                    "--all-scripts",
                    "--expectations",
                    "--format",
                    format_name,
                ]
            )

        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        if format_name == "json":
            assert payload == [
                {
                    "unit_test": json.dumps(unit_test_result),
                    "test": json.dumps(test_result),
                }
            ]
        else:
            assert payload == [
                {
                    "unit_test": unit_test_result,
                    "test": test_result,
                }
            ]

    def test_obsolescence_warning_shown_when_flag_enabled(
        self, mock_dcm_manager, runner, mock_cursor
    ):
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps({"expectations": []}),)], columns=("result",)
        )

        with with_feature_flags({FeatureFlag.ENABLE_DCM_UNIT_TEST_FEATURES: True}):
            result = runner.invoke(["dcm", "test", "my_project"])

        assert result.exit_code == 0, result.output
        assert "newer --script/--all-scripts option" in result.output

    def test_obsolescence_warning_absent_when_flag_disabled(
        self, mock_dcm_manager, runner, mock_cursor
    ):
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps({"expectations": []}),)], columns=("result",)
        )

        result = runner.invoke(["dcm", "test", "my_project"])

        assert result.exit_code == 0, result.output
        assert "newer --script/--all-scripts option" not in result.output

    def test_obsolescence_warning_absent_when_only_scripts_runs(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
    ):
        mock_dcm_manager().unit_test.return_value = mock_cursor(
            rows=[(json.dumps({"status": "SUCCESSFUL", "scripts": []}),)],
            columns=("result",),
        )
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with with_feature_flags({FeatureFlag.ENABLE_DCM_UNIT_TEST_FEATURES: True}):
            with project_directory("dcm_project"):
                result = runner.invoke(["dcm", "test", "my_project", "--all-scripts"])

        assert result.exit_code == 0, result.output
        assert "newer --script/--all-scripts option" not in result.output

    def test_bare_invocation_keeps_test_label_when_flag_disabled(
        self, mock_dcm_manager, runner, mock_cursor, mock_multistep_progress
    ):
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps({"expectations": []}),)], columns=("result",)
        )

        result = runner.invoke(["dcm", "test", "my_project"])

        assert result.exit_code == 0, result.output
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == ["TEST"]

    def test_bare_invocation_relabels_to_expectations_when_flag_enabled(
        self, mock_dcm_manager, runner, mock_cursor, mock_multistep_progress
    ):
        mock_dcm_manager().test.return_value = mock_cursor(
            rows=[(json.dumps({"expectations": []}),)], columns=("result",)
        )

        with with_feature_flags({FeatureFlag.ENABLE_DCM_UNIT_TEST_FEATURES: True}):
            result = runner.invoke(["dcm", "test", "my_project"])

        assert result.exit_code == 0, result.output
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == ["EXPECTATIONS"]


class TestAccountIdentifierValidationForCommands:
    def test_create_calls_check_account_identifier(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_check_account_identifier,
        runner,
        project_directory,
    ):
        mock_object_manager().object_exists.return_value = False
        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "create", "my_project"])

        assert result.exit_code == 0, result.output
        mock_check_account_identifier.assert_called_once()

    def test_deploy_calls_check_account_identifier(
        self,
        mock_dcm_manager,
        mock_manifest_load,
        mock_check_account_identifier,
        runner,
        project_directory,
        mock_cursor,
        mock_connect,
        mock_server_poll,
    ):
        mock_dcm_manager().deploy_async.return_value = TEST_SFQID
        mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor)
        mock_dcm_manager().sync_local_files.return_value = "TMP_STAGE"
        mock_manifest_load.return_value = _manifest_without_config()

        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "deploy", "fooBar"])

        assert result.exit_code == 0, result.output
        mock_check_account_identifier.assert_called_once()

    def test_no_validation_without_manifest(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_check_account_identifier,
        runner,
    ):
        mock_object_manager().object_exists.return_value = False
        result = runner.invoke(["dcm", "create", "my_project"])

        assert result.exit_code == 0, result.output
        mock_check_account_identifier.assert_not_called()


class TestOwnershipValidationForCommands:
    """Tests for commands that require project owner validation."""

    def test_create_validates_ownership(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_check_project_owner,
        runner,
        project_directory,
    ):
        mock_object_manager().object_exists.return_value = False
        with project_directory("dcm_project"):
            result = runner.invoke(["dcm", "create", "my_project"])

        assert result.exit_code == 0, result.output
        mock_check_project_owner.assert_called_once()

    def test_describe_no_ownership_validated(
        self,
        mock_check_project_owner,
        mock_connect,
        runner,
    ):
        runner.invoke(["dcm", "describe", "my_project"])

        mock_check_project_owner.assert_not_called()


@pytest.mark.parametrize(
    "manifest_account_identifier,session_account,should_warn",
    [
        (
            "MY_ORG-MY_ACCOUNT",
            AccountIdentifier("MY_ORG", "MY_ACCOUNT"),
            False,
        ),
        (
            "MY_ORG-MY_ACCOUNT",
            AccountIdentifier("OTHER_ORG", "OTHER_ACCOUNT"),
            True,
        ),
        (
            "MY_ORG.MY_ACCOUNT",
            AccountIdentifier("MY_ORG", "MY_ACCOUNT"),
            False,
        ),
        (
            "MY_ORG.MY_ACCOUNT",
            AccountIdentifier("OTHER_ORG", "OTHER_ACCOUNT"),
            True,
        ),
        (
            "my_org-my_account",
            AccountIdentifier("MY_ORG", "MY_ACCOUNT"),
            False,
        ),
        (
            "NO_SEPARATOR",
            AccountIdentifier("MY_ORG", "MY_ACCOUNT"),
            True,
        ),
    ],
    ids=[
        "hyphen_match",
        "hyphen_mismatch",
        "dot_match",
        "dot_mismatch",
        "case_insensitive_match",
        "no_separator",
    ],
)
@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
@mock.patch("snowflake.cli._plugins.dcm.commands.get_account_identifier")
@mock.patch("snowflake.cli._plugins.dcm.commands.get_cli_context")
def test_check_account_identifier(
    mock_ctx,
    mock_get_id,
    mock_console,
    manifest_account_identifier,
    session_account,
    should_warn,
):
    mock_get_id.return_value = session_account
    target = DCMTarget(
        name="DEV",
        project_name="P1",
        account_identifier=manifest_account_identifier,
        project_owner="MY_ROLE",
    )
    _check_account_identifier(target)
    if should_warn:
        mock_console.warning.assert_called_once()
        assert "Account mismatch" in mock_console.warning.call_args[0][0]
    else:
        mock_console.warning.assert_not_called()


@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
@mock.patch("snowflake.cli._plugins.dcm.commands.get_account_identifier")
@mock.patch("snowflake.cli._plugins.dcm.commands.get_cli_context")
def test_check_account_identifier_warns_on_get_account_identifier_error(
    mock_ctx, mock_get_id, mock_console
):
    mock_get_id.side_effect = Exception("Connection timeout")
    target = DCMTarget(
        name="DEV",
        project_name="P1",
        account_identifier="MY_ORG-MY_ACCOUNT",
        project_owner="MY_ROLE",
    )

    _check_account_identifier(target)

    mock_console.warning.assert_called_once()
    warning_message = mock_console.warning.call_args[0][0]
    assert "Cannot validate target's account identifier" in warning_message
    assert "Connection timeout" in warning_message
    assert "The current session account is required to match" in warning_message


@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
@mock.patch("snowflake.cli._plugins.dcm.commands.get_account_identifier")
@mock.patch("snowflake.cli._plugins.dcm.commands.get_cli_context")
def test_check_account_identifier_warns_when_target_account_identifier_is_empty(
    mock_ctx, mock_get_id, mock_console
):
    target = DCMTarget(
        name="DEV",
        project_name="P1",
        account_identifier="",
        project_owner="MY_ROLE",
    )

    _check_account_identifier(target)

    mock_get_id.assert_not_called()
    mock_console.warning.assert_called_once()
    warning_message = mock_console.warning.call_args[0][0]
    assert "account_identifier is not specified" in warning_message
    assert "The current session account is required to match" in warning_message


@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
def test_cannot_validate_warning_encodes_as_cp1252(mock_console):
    # given
    target = DCMTarget(
        name="DEV",
        project_name="P1",
        account_identifier="",
        project_owner="MY_ROLE",
    )
    console = encoded_console("cp1252")

    # when
    with mock.patch(
        "snowflake.cli._plugins.dcm.glyphs.get_console", return_value=console
    ):
        _check_account_identifier(target)

    # then
    text = mock_console.warning.call_args[0][0]
    assert text.startswith("!  Cannot validate")
    assert "⚠" not in text


@pytest.mark.parametrize(
    "manifest_project_owner,session_role,should_warn",
    [
        ("MY_ROLE", "MY_ROLE", False),
        ("MY_ROLE", "my_role", False),
        ("FINANCE_ROLE", "ADMIN_ROLE", True),
        ('"my role"', '"my role"', False),
        ('"My Role"', '"my role"', True),
    ],
    ids=[
        "simple_match",
        "case_insensitive_match",
        "mismatch",
        "quoted_match",
        "quoted_mismatch",
    ],
)
@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
@mock.patch("snowflake.cli._plugins.dcm.commands.SqlExecutor")
def test_check_project_owner(
    mock_executor_cls,
    mock_console,
    manifest_project_owner,
    session_role,
    should_warn,
):
    mock_executor_cls().current_role.return_value = session_role
    target = DCMTarget(
        name="DEV",
        project_name="P1",
        account_identifier="MY_ORG-MY_ACCOUNT",
        project_owner=manifest_project_owner,
    )
    _check_project_owner(target)
    if should_warn:
        mock_console.warning.assert_called_once()
        assert "Role mismatch" in mock_console.warning.call_args[0][0]
    else:
        mock_console.warning.assert_not_called()


@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
@mock.patch("snowflake.cli._plugins.dcm.commands.SqlExecutor")
def test_check_project_owner_warns_when_current_role_is_none(
    mock_executor_cls, mock_console
):
    mock_executor_cls().current_role.return_value = None
    target = DCMTarget(name="DEV", project_name="P1", **_DEFAULT_TARGET_FIELDS)
    _check_project_owner(target)
    mock_console.warning.assert_called_once()
    warning_message = mock_console.warning.call_args[0][0]
    assert "Cannot validate target's project owner" in warning_message
    assert "The current session role is required to match" in warning_message


@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
@mock.patch("snowflake.cli._plugins.dcm.commands.SqlExecutor")
def test_check_project_owner_warns_on_current_role_error(
    mock_executor_cls, mock_console
):
    mock_executor_cls().current_role.side_effect = Exception("Connection timeout")
    target = DCMTarget(name="DEV", project_name="P1", **_DEFAULT_TARGET_FIELDS)

    _check_project_owner(target)

    mock_console.warning.assert_called_once()
    warning_message = mock_console.warning.call_args[0][0]
    assert "Cannot validate target's project owner" in warning_message
    assert "Connection timeout" in warning_message
    assert "The current session role is required to match" in warning_message


@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
@mock.patch("snowflake.cli._plugins.dcm.commands.SqlExecutor")
def test_check_project_owner_no_warning_when_target_value_gets_quoted_via_from_dict(
    mock_executor_cls, mock_console
):
    mock_executor_cls().current_role.return_value = '"my role"'
    target = DCMTarget.from_dict(
        {
            "name": "dev",
            "project_name": "P1",
            "account_identifier": "MY_ORG-MY_ACCOUNT",
            "project_owner": "my role",
        }
    )
    _check_project_owner(target)
    mock_console.warning.assert_not_called()


@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
@mock.patch("snowflake.cli._plugins.dcm.commands.SqlExecutor")
def test_check_project_owner_warns_when_target_project_owner_is_empty(
    mock_executor_cls, mock_console
):
    target = DCMTarget(
        name="DEV",
        project_name="P1",
        account_identifier="MY_ORG-MY_ACCOUNT",
        project_owner="",
    )

    _check_project_owner(target)

    mock_executor_cls().current_role.assert_not_called()
    mock_console.warning.assert_called_once()
    warning_message = mock_console.warning.call_args[0][0]
    assert "project_owner is not specified" in warning_message
    assert "The current session role is required to match" in warning_message


@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
@mock.patch("snowflake.cli._plugins.dcm.commands.get_account_identifier")
@mock.patch("snowflake.cli._plugins.dcm.commands.get_cli_context")
def test_check_account_identifier_mismatch_warning_sanitizes_manifest_value(
    mock_ctx, mock_get_id, mock_console
):
    mock_get_id.return_value = AccountIdentifier("MY_ORG", "MY_ACCOUNT")
    target = DCMTarget(
        name="DEV",
        project_name="P1",
        account_identifier="WRONG_ORG-WRONG_ACCOUNT\x1b[31m injected",
        project_owner="MY_ROLE",
    )

    _check_account_identifier(target)

    mock_console.warning.assert_called_once()
    warning_message = mock_console.warning.call_args[0][0]
    assert "\x1b" not in warning_message
    assert "WRONG_ORG-WRONG_ACCOUNT injected" in warning_message


@mock.patch("snowflake.cli._plugins.dcm.commands.cli_console")
@mock.patch("snowflake.cli._plugins.dcm.commands.SqlExecutor")
def test_check_project_owner_mismatch_warning_sanitizes_manifest_value(
    mock_executor_cls, mock_console
):
    mock_executor_cls().current_role.return_value = "ADMIN_ROLE"
    target = DCMTarget(
        name="DEV",
        project_name="P1",
        account_identifier="MY_ORG-MY_ACCOUNT",
        project_owner="FINANCE_ROLE\x1b[31m injected",
    )

    _check_project_owner(target)

    mock_console.warning.assert_called_once()
    warning_message = mock_console.warning.call_args[0][0]
    assert "\x1b" not in warning_message
    assert "FINANCE_ROLE injected" in warning_message


@pytest.fixture
def mock_manifest_account_owner():
    with mock.patch(
        "snowflake.cli._plugins.dcm.commands._resolve_account_context_for_manifest",
        return_value=("MY_ORG-MY_LOCATOR", "dev"),
    ), mock.patch(
        "snowflake.cli._plugins.dcm.commands._resolve_project_owner_for_manifest",
        return_value="MY_ROLE",
    ):
        yield


@pytest.fixture
def mock_no_connection_warehouse():
    with mock.patch("snowflake.cli._plugins.dcm.commands.get_cli_context") as _fixture:
        conn = _fixture.return_value.connection
        conn.warehouse = None
        conn.database = "MockDatabase"
        conn.schema = "MockSchema"
        yield _fixture


class TestDCMInit:
    def test_init_creates_new_project_with_force(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--force",
                ]
            )
            assert result.exit_code == 0, result.output

            project_dir = tmp_path / "myproj"
            manifest = DCMManifest.load(SecurePath(project_dir))

        # Files land inside the new project subfolder.
        assert (project_dir / "manifest.yml").exists()
        assert (project_dir / "sources" / "definitions" / "raw.sql").exists()
        assert manifest.manifest_version == 2
        assert manifest.default_target == "DEV"
        target = manifest.get_effective_target()
        # The DCM Project object name defaults to the target name.
        assert target.project_name == "MockDatabase.MockSchema.dev"
        assert target.account_identifier == "MY_ORG-MY_LOCATOR"
        assert target.project_owner == "MY_ROLE"
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MockDatabase.MockSchema.dev")
        )

    def test_init_new_project_with_explicit_qualified_identifier(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "prod",
                    "--project-identifier",
                    "MY_DB.MY_SC.MYPROJ",
                    "--force",
                ]
            )
            assert result.exit_code == 0, result.output
            manifest = DCMManifest.load(SecurePath(tmp_path / "myproj"))

        assert manifest.default_target == "PROD"
        assert manifest.get_effective_target().project_name == "MY_DB.MY_SC.MYPROJ"
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MY_DB.MY_SC.MYPROJ")
        )

    def test_init_new_project_auto_quotes_special_characters(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--project-identifier",
                    "my project",
                    "--force",
                ]
            )
            assert result.exit_code == 0, result.output
            # The manifest is still valid YAML despite the quoted identifier.
            manifest = DCMManifest.load(SecurePath(tmp_path / "myproj"))

        assert (
            manifest.get_effective_target().project_name
            == 'MockDatabase.MockSchema."my project"'
        )
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string('MockDatabase.MockSchema."my project"')
        )

    def test_init_new_project_folder_exists_errors(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        (tmp_path / "myproj").mkdir()

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--force",
                ]
            )

        assert result.exit_code == 1, result.output
        assert "already exists" in result.output
        mock_dcm_manager().create.assert_not_called()

    def test_init_requires_target_in_non_interactive(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with change_directory(tmp_path):
            result = runner.invoke(
                ["dcm", "init", "--project-name", "myproj", "--no-interactive"]
            )

        assert result.exit_code == 1, result.output
        assert "--target is required" in result.output
        mock_dcm_manager().create.assert_not_called()

    def test_init_errors_without_manifest_or_project_name_non_interactive(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        with change_directory(tmp_path):
            result = runner.invoke(
                ["dcm", "init", "--target", "dev", "--no-interactive"]
            )

        assert result.exit_code == 1, result.output
        assert "--project-name" in result.output
        mock_dcm_manager().create.assert_not_called()

    def test_init_interactive_new_project_no_manifest(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with change_directory(tmp_path):
            # project name, target (default), object name (default), use db, use
            # schema, proceed.
            result = runner.invoke(
                ["dcm", "init", "--interactive"],
                input="myproj\n\n\ny\ny\ny\n",
            )
            assert result.exit_code == 0, result.output
            manifest = DCMManifest.load(SecurePath(tmp_path / "myproj"))

        assert manifest.default_target == "DEV"
        assert (
            manifest.get_effective_target().project_name
            == "MockDatabase.MockSchema.dev"
        )
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MockDatabase.MockSchema.dev")
        )

    def test_init_interactive_overrides_object_name(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with change_directory(tmp_path):
            # project name, target (default dev), object name override, use db,
            # use schema, proceed.
            result = runner.invoke(
                ["dcm", "init", "--interactive"],
                input="myproj\n\nCUSTOM_OBJ\ny\ny\ny\n",
            )
            assert result.exit_code == 0, result.output
            manifest = DCMManifest.load(SecurePath(tmp_path / "myproj"))

        assert (
            manifest.get_effective_target().project_name
            == "MockDatabase.MockSchema.CUSTOM_OBJ"
        )

    def test_init_interactive_enter_custom_database(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with change_directory(tmp_path):
            # project name, target default, object default, decline default db +
            # enter one, accept default schema, proceed.
            result = runner.invoke(
                ["dcm", "init", "--interactive"],
                input="myproj\n\n\nn\nCUSTOM_DB\ny\ny\n",
            )
            assert result.exit_code == 0, result.output
            manifest = DCMManifest.load(SecurePath(tmp_path / "myproj"))

        assert (
            manifest.get_effective_target().project_name == "CUSTOM_DB.MockSchema.dev"
        )

    @staticmethod
    def _existing_manifest(default_target: str = "prod") -> str:
        return (
            "manifest_version: 2\n"
            'type: "dcm_project"\n'
            "\n"
            f'default_target: "{default_target}"\n'
            "\n"
            "targets:\n"
            f'  "{default_target}":\n'
            '    project_name: "OTHER_DB.OTHER_SCHEMA.EXISTING"\n'
            '    account_identifier: "SOME_ORG-SOME_LOC"\n'
            '    project_owner: "SOME_ROLE"\n'
        )

    def test_init_appends_target_to_existing_manifest_with_force(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        (tmp_path / "manifest.yml").write_text(self._existing_manifest())

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "init", "--target", "staging", "--force"])
            assert result.exit_code == 0, result.output
            manifest = DCMManifest.load(SecurePath(tmp_path))

        # The existing default target is preserved and the new target is appended.
        assert manifest.default_target == "PROD"
        assert "PROD" in manifest.targets
        assert "STAGING" in manifest.targets
        assert (
            manifest.targets["STAGING"].project_name
            == "MockDatabase.MockSchema.staging"
        )
        # No placeholder is scaffolded when adding to an existing manifest.
        assert not (tmp_path / "sources" / "definitions" / "raw.sql").exists()
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MockDatabase.MockSchema.staging")
        )

    def test_init_interactive_appends_target_to_existing_manifest(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        (tmp_path / "manifest.yml").write_text(self._existing_manifest())

        with change_directory(tmp_path):
            # add target?, target name, object name (default), use db, use schema.
            # No final "Proceed?" for an existing manifest.
            result = runner.invoke(
                ["dcm", "init", "--interactive"],
                input="y\nstaging\n\ny\ny\n",
            )
            assert result.exit_code == 0, result.output
            manifest = DCMManifest.load(SecurePath(tmp_path))

        # The user is shown the existing targets before choosing to add one.
        assert "prod" in result.output
        assert "add a new target" in result.output.lower()
        assert manifest.default_target == "PROD"
        assert "PROD" in manifest.targets
        assert "STAGING" in manifest.targets
        assert (
            manifest.targets["STAGING"].project_name
            == "MockDatabase.MockSchema.staging"
        )
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MockDatabase.MockSchema.staging")
        )

    def test_init_interactive_declines_existing_manifest_errors(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        existing = self._existing_manifest()
        (tmp_path / "manifest.yml").write_text(existing)

        with change_directory(tmp_path):
            # Decline adding a target to the existing manifest.
            result = runner.invoke(
                ["dcm", "init", "--interactive"],
                input="n\n",
            )

        # Declining errors out instead of scaffolding a new project, and the
        # existing manifest is left untouched.
        assert result.exit_code == 1, result.output
        assert "To create a new project" in result.output
        assert (tmp_path / "manifest.yml").read_text() == existing
        assert not (tmp_path / "myproj").exists()

    def test_init_interactive_reprompts_on_folder_exists(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        (tmp_path / "taken").mkdir()

        with change_directory(tmp_path):
            # A taken folder name is rejected and re-prompted.
            result = runner.invoke(
                ["dcm", "init", "--interactive"],
                input="taken\nmyproj\n\n\ny\ny\ny\n",
            )
            assert result.exit_code == 0, result.output

        assert "already exists" in result.output
        assert (tmp_path / "myproj" / "manifest.yml").exists()

    def test_init_interactive_reprompts_on_colliding_target(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        # The account alias resolved by the fixture is "dev"; a matching target
        # already exists, so the default name collides and the user is re-prompted.
        existing = self._existing_manifest(default_target="dev")
        (tmp_path / "manifest.yml").write_text(existing)

        with change_directory(tmp_path):
            # add target?, colliding default (re-prompted), unique name, object
            # default, use db, use schema.
            result = runner.invoke(
                ["dcm", "init", "--interactive"],
                input="y\n\nstaging\n\ny\ny\n",
            )
            assert result.exit_code == 0, result.output
            manifest = DCMManifest.load(SecurePath(tmp_path))

        assert "already exists" in result.output
        assert "DEV" in manifest.targets
        assert "STAGING" in manifest.targets
        assert (
            manifest.targets["STAGING"].project_name
            == "MockDatabase.MockSchema.staging"
        )
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MockDatabase.MockSchema.staging")
        )

    def test_init_interactive_reprompts_on_invalid_target_name(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        (tmp_path / "manifest.yml").write_text(self._existing_manifest())

        with change_directory(tmp_path):
            # add target?, invalid name (re-prompted), valid name, object default,
            # use db, use schema.
            result = runner.invoke(
                ["dcm", "init", "--interactive"],
                input='y\nbad"name\nstaging\n\ny\ny\n',
            )
            assert result.exit_code == 0, result.output
            manifest = DCMManifest.load(SecurePath(tmp_path))

        assert "cannot contain" in result.output
        assert "STAGING" in manifest.targets
        assert 'bad"name' not in (tmp_path / "manifest.yml").read_text()

    def test_init_reuses_existing_target_with_force(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        # The requested target name already exists; with --force the existing
        # target is reused instead of failing, so the manifest is left untouched.
        existing = self._existing_manifest(default_target="dev")
        (tmp_path / "manifest.yml").write_text(existing)

        with change_directory(tmp_path):
            result = runner.invoke(["dcm", "init", "--target", "dev", "--force"])
            assert result.exit_code == 0, result.output

        assert "Reusing existing target" in result.output
        assert (tmp_path / "manifest.yml").read_text() == existing
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MockDatabase.MockSchema.dev")
        )

    def test_init_fails_when_project_exists(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = True

        with change_directory(tmp_path):
            result = runner.invoke(
                ["dcm", "init", "--project-name", "myproj", "--target", "dev"]
            )

        assert result.exit_code == 1, result.output
        assert "already exists" in result.output
        assert not (tmp_path / "myproj").exists()
        mock_dcm_manager().create.assert_not_called()

    def test_init_project_exists_with_if_not_exists(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = True

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--if-not-exists",
                    "--force",
                ]
            )
            assert result.exit_code == 0, result.output

        assert (tmp_path / "myproj" / "manifest.yml").exists()
        mock_dcm_manager().create.assert_not_called()
        mock_dcm_manager().create_database.assert_not_called()
        mock_dcm_manager().create_schema.assert_not_called()

    def test_init_creates_missing_database_and_schema(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        # project does not exist yet
        mock_object_manager().object_exists.return_value = False
        # database and schema do not exist yet
        mock_dcm_manager().database_exists.return_value = False
        mock_dcm_manager().schema_exists.return_value = False

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--force",
                ]
            )
            assert result.exit_code == 0, result.output

        mock_dcm_manager().create_database.assert_called_once_with("MockDatabase")
        mock_dcm_manager().create_schema.assert_called_once_with(
            "MockDatabase", "MockSchema"
        )
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MockDatabase.MockSchema.dev")
        )

    def test_init_aborts_when_plan_declined(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        mock_dcm_manager().database_exists.return_value = False

        with change_directory(tmp_path):
            # A fully qualified identifier avoids namespace prompts, so the only
            # prompt is the final confirmation, which is declined.
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--project-identifier",
                    "MockDatabase.MockSchema.dev",
                    "--interactive",
                ],
                input="n\n",
            )

        assert result.exit_code == 1, result.output
        assert not (tmp_path / "myproj").exists()
        mock_dcm_manager().create_database.assert_not_called()
        mock_dcm_manager().create.assert_not_called()

    def test_init_errors_on_missing_namespace_non_interactive(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with mock.patch("snowflake.cli._plugins.dcm.commands.get_cli_context") as ctx:
            conn = ctx.return_value.connection
            conn.warehouse = "MockWarehouse"
            conn.database = None
            conn.schema = None
            with change_directory(tmp_path):
                result = runner.invoke(
                    [
                        "dcm",
                        "init",
                        "--project-name",
                        "myproj",
                        "--target",
                        "dev",
                        "--no-interactive",
                    ]
                )

        assert result.exit_code == 1, result.output
        assert "database" in result.output.lower()
        mock_dcm_manager().create.assert_not_called()

    def test_init_force_flag_provisions_non_interactively(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        mock_no_connection_warehouse,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        mock_dcm_manager().database_exists.return_value = False
        mock_dcm_manager().schema_exists.return_value = False
        mock_dcm_manager().warehouse_exists.return_value = False

        with change_directory(tmp_path):
            # --force approves creating the warehouse, database, and schema.
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--force",
                ]
            )
            assert result.exit_code == 0, result.output

        mock_dcm_manager().create_warehouse.assert_called_once_with("DCM_WH")
        mock_dcm_manager().create_database.assert_called_once_with("MockDatabase")
        mock_dcm_manager().create_schema.assert_called_once_with(
            "MockDatabase", "MockSchema"
        )
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MockDatabase.MockSchema.dev")
        )

    def test_init_prompts_for_namespace_when_unqualified(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with mock.patch("snowflake.cli._plugins.dcm.commands.get_cli_context") as ctx:
            conn = ctx.return_value.connection
            conn.warehouse = "MockWarehouse"
            conn.database = None
            conn.schema = None
            with change_directory(tmp_path):
                # project name, target default, object default, enter db, enter
                # schema, proceed.
                result = runner.invoke(
                    ["dcm", "init", "--interactive"],
                    input="myproj\n\n\nMY_DB\nMY_SCHEMA\ny\n",
                )
                assert result.exit_code == 0, result.output
                manifest = DCMManifest.load(SecurePath(tmp_path / "myproj"))

        target = manifest.get_effective_target()
        assert target.project_name == "MY_DB.MY_SCHEMA.dev"
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MY_DB.MY_SCHEMA.dev")
        )

    def test_init_uses_existing_database_and_schema(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        mock_dcm_manager().database_exists.return_value = True
        mock_dcm_manager().schema_exists.return_value = True

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--force",
                ]
            )
            assert result.exit_code == 0, result.output

        mock_dcm_manager().create_database.assert_not_called()
        mock_dcm_manager().create_schema.assert_not_called()
        mock_dcm_manager().create.assert_called_once_with(
            project_identifier=FQN.from_string("MockDatabase.MockSchema.dev")
        )

    def test_init_uses_connection_warehouse(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--force",
                ]
            )
            assert result.exit_code == 0, result.output

        mock_dcm_manager().warehouse_exists.assert_not_called()
        mock_dcm_manager().create_warehouse.assert_not_called()

    def test_init_creates_default_warehouse_when_missing(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        mock_no_connection_warehouse,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        mock_dcm_manager().warehouse_exists.return_value = False

        with change_directory(tmp_path):
            # Non-interactive provisioning requires --force.
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--force",
                ]
            )
            assert result.exit_code == 0, result.output

        mock_dcm_manager().create_warehouse.assert_called_once_with("DCM_WH")

    def test_init_prompts_for_warehouse_when_missing(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        mock_no_connection_warehouse,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        mock_dcm_manager().warehouse_exists.return_value = True

        with change_directory(tmp_path):
            # project name, target default, object default, use db, use schema,
            # warehouse name, proceed.
            result = runner.invoke(
                ["dcm", "init", "--interactive"],
                input="myproj\n\n\ny\ny\nMY_WH\ny\n",
            )
            assert result.exit_code == 0, result.output

        mock_dcm_manager().warehouse_exists.assert_called_once_with("MY_WH")
        mock_dcm_manager().create_warehouse.assert_not_called()

    def test_init_confirms_empty_scaffold_and_aborts_when_declined(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False
        # Namespace and warehouse already exist, so scaffolding is the only change.
        mock_dcm_manager().database_exists.return_value = True
        mock_dcm_manager().schema_exists.return_value = True

        with change_directory(tmp_path):
            # A fully qualified identifier avoids namespace prompts; decline the
            # final confirmation of creating the empty project structure.
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--project-identifier",
                    "MockDatabase.MockSchema.dev",
                    "--interactive",
                ],
                input="n\n",
            )

        assert result.exit_code == 1, result.output
        # The summary states where the structure is created and who owns the project.
        assert "myproj" in result.output
        assert "owned by role 'MY_ROLE'" in result.output
        assert not (tmp_path / "myproj").exists()
        mock_dcm_manager().create.assert_not_called()

    def test_init_prints_next_steps(
        self,
        mock_dcm_manager,
        mock_object_manager,
        mock_manifest_account_owner,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "dcm",
                    "init",
                    "--project-name",
                    "myproj",
                    "--target",
                    "dev",
                    "--force",
                ]
            )
            assert result.exit_code == 0, result.output

        assert "Next steps" in result.output
        # New projects are created in a subfolder, so guidance says to cd into it.
        assert "cd myproj" in result.output
        assert "sources/definitions" in result.output
        # The plan/deploy guidance references the user's target explicitly.
        assert "snow dcm plan" in result.output
        assert "--target dev" in result.output

    def test_init_prompts_for_role_when_current_role_unknown(
        self,
        mock_dcm_manager,
        mock_object_manager,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with mock.patch(
            "snowflake.cli._plugins.dcm.commands._resolve_account_context_for_manifest",
            return_value=("MY_ORG-MY_LOCATOR", "dev"),
        ), mock.patch(
            "snowflake.cli._plugins.dcm.commands.SqlExecutor"
        ) as mock_executor_cls:
            mock_executor_cls().current_role.return_value = None
            with change_directory(tmp_path):
                # project name, target default, object default, use db, use schema,
                # enter role, proceed.
                result = runner.invoke(
                    ["dcm", "init", "--interactive"],
                    input="myproj\n\n\ny\ny\nMY_ENTERED_ROLE\ny\n",
                )
                assert result.exit_code == 0, result.output
                manifest = DCMManifest.load(SecurePath(tmp_path / "myproj"))

        assert manifest.get_effective_target().project_owner == "MY_ENTERED_ROLE"

    def test_init_errors_when_role_unknown_non_interactive(
        self,
        mock_dcm_manager,
        mock_object_manager,
        runner,
        tmp_path,
        mock_connect,
    ):
        mock_object_manager().object_exists.return_value = False

        with mock.patch(
            "snowflake.cli._plugins.dcm.commands._resolve_account_context_for_manifest",
            return_value=("MY_ORG-MY_LOCATOR", "dev"),
        ), mock.patch(
            "snowflake.cli._plugins.dcm.commands.SqlExecutor"
        ) as mock_executor_cls:
            mock_executor_cls().current_role.return_value = None
            with change_directory(tmp_path):
                result = runner.invoke(
                    [
                        "dcm",
                        "init",
                        "--project-name",
                        "myproj",
                        "--target",
                        "dev",
                        "--force",
                    ]
                )

        assert result.exit_code == 1, result.output
        assert "Could not determine the current role" in result.output
        assert not (tmp_path / "myproj").exists()
        mock_dcm_manager().create.assert_not_called()


def _import_response(imported_only: bool = False):
    objects = [
        {
            "type": "SCHEMA",
            "name": "MY_DB.PUBLIC",
            "status": "SUCCESS",
            "definition": "DEFINE SCHEMA MY_DB.PUBLIC;",
        },
        {
            "type": "TABLE",
            "name": "MY_DB.PUBLIC.CUSTOMERS",
            "status": "SUCCESS",
            "definition": "DEFINE TABLE MY_DB.PUBLIC.CUSTOMERS (\n\tID NUMBER(38,0)\n);",
        },
    ]
    if not imported_only:
        objects.append(
            {
                "type": "VIEW",
                "name": "MY_DB.PUBLIC.TEMP_VIEW",
                "status": "NOT_SUPPORTED",
                "message": "MY_DB.PUBLIC.TEMP_VIEW is a temporary view, which isn't supported.",
            }
        )
    failed = 0 if imported_only else 1
    return {
        "format_version": 1,
        "summary": {"migrated": 2, "failed": failed},
        "objects": objects,
    }


def _import_cursor(mock_cursor, response):
    return mock_cursor(rows=[(json.dumps(response),)], columns=("result",))


def _sent_selection(mock_dcm_manager):
    """The selection passed to SYSTEM$DDL_TO_DCM_DEFINITIONS, as sent."""
    return mock_dcm_manager().import_definitions.call_args.kwargs["selection"].to_json()


class TestDCMImport:
    def test_import_scope_mode_writes_local_file(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "sources" / "definitions" / "imported.sql"
        mock_dcm_manager().import_definitions.return_value = mock_cursor(
            rows=[(json.dumps(_import_response()),)],
            columns=("result",),
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--scope",
                "MY_DB.PUBLIC",
                "--scope",
                "MY_DB.ANALYTICS",
                "--output-file",
                str(output_file),
            ]
        )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().import_definitions.assert_called_once()
        assert _sent_selection(mock_dcm_manager) == {
            "scopes": [
                {"database": "MY_DB", "schemas": ["PUBLIC"]},
                {"database": "MY_DB", "schemas": ["ANALYTICS"]},
            ]
        }
        assert output_file.exists()
        assert output_file.read_text(encoding="utf-8") == (
            "DEFINE SCHEMA MY_DB.PUBLIC;\n"
            "DEFINE TABLE MY_DB.PUBLIC.CUSTOMERS (\n\tID NUMBER(38,0)\n);\n"
        )
        assert "2 imported, 1 not supported out of 3 total." in result.output
        assert "Definitions written to" in result.output
        assert "imported.sql" in result.output

    def test_import_objects_mode(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        response = _import_response(imported_only=True)
        response["objects"].append(
            {
                "type": "PROCEDURE",
                "name": "MY_DB.PUBLIC.PROC(NUMBER, VARCHAR)",
                "status": "SUCCESS",
                "definition": "DEFINE PROCEDURE MY_DB.PUBLIC.PROC(X NUMBER, Y VARCHAR);",
            }
        )
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor, response
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--object",
                "TABLE:MY_DB.PUBLIC.CUSTOMERS",
                "--object",
                "PROCEDURE:MY_DB.PUBLIC.PROC(NUMBER, VARCHAR)",
                "-o",
                str(output_file),
            ]
        )

        assert result.exit_code == 0, result.output
        mock_dcm_manager().import_definitions.assert_called_once()
        assert _sent_selection(mock_dcm_manager) == {
            "objects": [
                {"type": "TABLE", "name": "MY_DB.PUBLIC.CUSTOMERS"},
                {
                    "type": "PROCEDURE",
                    "name": "MY_DB.PUBLIC.PROC(NUMBER, VARCHAR)",
                },
            ]
        }
        assert output_file.exists()

    def test_import_objects_mode_fails_when_an_object_is_not_imported(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor, _import_response()
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--object",
                "TABLE:MY_DB.PUBLIC.CUSTOMERS",
                "--object",
                "VIEW:MY_DB.PUBLIC.TEMP_VIEW",
                "-o",
                str(output_file),
            ]
        )

        assert result.exit_code == 1, result.output
        assert "2 imported, 1 not supported out of 3 total." in result.output
        assert "DEFINE TABLE MY_DB.PUBLIC.CUSTOMERS" in output_file.read_text(
            encoding="utf-8"
        )

    def test_import_scopes_and_objects_in_one_call(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor, _import_response()
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--scope",
                "MY_DB.PUBLIC",
                "--object",
                "TABLE:MY_DB.PUBLIC.CUSTOMERS",
                "--object",
                "VIEW:OTHER_DB.PUBLIC.V1",
                "-o",
                str(output_file),
            ]
        )

        # VIEW:OTHER_DB.PUBLIC.V1 was listed but not returned, so it fails.
        assert result.exit_code == 1, result.output
        mock_dcm_manager().import_definitions.assert_called_once()
        assert _sent_selection(mock_dcm_manager) == {
            "scopes": [{"database": "MY_DB", "schemas": ["PUBLIC"]}],
            "objects": [
                {"type": "TABLE", "name": "MY_DB.PUBLIC.CUSTOMERS"},
                {"type": "VIEW", "name": "OTHER_DB.PUBLIC.V1"},
            ],
        }
        assert "DEFINE TABLE MY_DB.PUBLIC.CUSTOMERS" in output_file.read_text(
            encoding="utf-8"
        )

    def test_import_runs_one_import_step(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        mock_multistep_progress,
        tmp_path,
    ):
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor, _import_response(imported_only=True)
        )

        result = runner.invoke(
            ["dcm", "import", "--scope", "MY_DB", "-o", str(tmp_path / "out.sql")]
        )

        assert result.exit_code == 0, result.output
        steps = mock_multistep_progress.call_args.args[0]
        assert [step.label for step in steps] == ["IMPORT"]

    @pytest.mark.parametrize(
        "content", ["DEFINE TABLE EXISTING (ID INT);\n", ""], ids=["full", "empty"]
    )
    def test_import_refuses_to_overwrite_existing_file_without_force(
        self,
        content,
        mock_dcm_manager,
        runner,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        output_file.write_text(content, encoding="utf-8")

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--scope",
                "MY_DB",
                "--output-file",
                str(output_file),
                "--no-interactive",
            ]
        )

        assert result.exit_code == 1, result.output
        assert "already exists. Use --force to overwrite it." in " ".join(
            result.output.replace("|", " ").split()
        )
        mock_dcm_manager().import_definitions.assert_not_called()
        assert output_file.read_text(encoding="utf-8") == content

    @mock.patch(
        "snowflake.cli.api.commands.flags.is_tty_interactive", return_value=False
    )
    def test_import_default_non_tty_without_force_fails(
        self,
        mock_is_tty,
        mock_dcm_manager,
        runner,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        output_file.write_text("DEFINE TABLE EXISTING (ID INT);\n", encoding="utf-8")

        result = runner.invoke(
            ["dcm", "import", "--scope", "MY_DB", "--output-file", str(output_file)]
        )

        assert result.exit_code == 1, result.output
        assert "already exists. Use --force to overwrite it." in " ".join(
            result.output.replace("|", " ").split()
        )
        mock_dcm_manager().import_definitions.assert_not_called()

    def test_import_overwrites_existing_file_with_force(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        output_file.write_text("DEFINE TABLE EXISTING (ID INT);\n", encoding="utf-8")
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor, _import_response()
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--scope",
                "MY_DB",
                "--output-file",
                str(output_file),
                "--force",
            ]
        )

        assert result.exit_code == 0, result.output
        assert "DEFINE TABLE MY_DB.PUBLIC.CUSTOMERS" in output_file.read_text(
            encoding="utf-8"
        )
        assert "EXISTING" not in output_file.read_text(encoding="utf-8")

    @mock.patch(
        "snowflake.cli.api.commands.flags.is_tty_interactive", return_value=True
    )
    @mock.patch("snowflake.cli._plugins.dcm.commands.typer.confirm", return_value=True)
    def test_import_asks_before_overwriting_in_a_terminal(
        self,
        mock_confirm,
        mock_is_tty,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        output_file.write_text("DEFINE TABLE EXISTING (ID INT);\n", encoding="utf-8")
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor, _import_response()
        )

        result = runner.invoke(
            ["dcm", "import", "--scope", "MY_DB", "--output-file", str(output_file)]
        )

        assert result.exit_code == 0, result.output
        mock_confirm.assert_called_once()
        assert "already exists. Overwrite it?" in mock_confirm.call_args.args[0]
        assert "EXISTING" not in output_file.read_text(encoding="utf-8")

    @mock.patch(
        "snowflake.cli.api.commands.flags.is_tty_interactive", return_value=True
    )
    @mock.patch("snowflake.cli._plugins.dcm.commands.typer.confirm", return_value=False)
    def test_import_declined_overwrite_changes_nothing(
        self,
        mock_confirm,
        mock_is_tty,
        mock_dcm_manager,
        runner,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        output_file.write_text("DEFINE TABLE EXISTING (ID INT);\n", encoding="utf-8")

        result = runner.invoke(
            ["dcm", "import", "--scope", "MY_DB", "--output-file", str(output_file)]
        )

        assert result.exit_code == 1, result.output
        assert result.output.strip() == "Aborted."
        mock_dcm_manager().import_definitions.assert_not_called()
        assert output_file.read_text(encoding="utf-8") == (
            "DEFINE TABLE EXISTING (ID INT);\n"
        )

    def test_import_fails_when_nothing_is_imported(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor,
            {
                "format_version": 1,
                "summary": {"migrated": 0, "failed": 1},
                "objects": [
                    {
                        "type": "TABLE",
                        "name": "MY_DB.PUBLIC.TYPO",
                        "status": "NOT_VISIBLE",
                    }
                ],
            },
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--object",
                "TABLE:MY_DB.PUBLIC.TYPO",
                "-o",
                str(output_file),
            ]
        )

        assert result.exit_code == 1, result.output
        assert "0 imported, 1 not visible out of 1 total." in result.output
        assert "Nothing was written to" in result.output
        assert not output_file.exists()

    def test_import_fails_when_a_scope_database_is_not_visible(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor,
            {
                "format_version": 1,
                "summary": {"migrated": 1, "failed": 1},
                "objects": [
                    {
                        "type": "DATABASE",
                        "name": "IMPORT_DEMI",
                        "status": "NOT_VISIBLE",
                        "message": "IMPORT_DEMI doesn't exist or isn't visible to"
                        " the caller.",
                    },
                    {
                        "type": "VIEW",
                        "name": "IMPORT_DEMO.RAW.ORDERS_V",
                        "status": "SUCCESS",
                        "definition": "DEFINE VIEW IMPORT_DEMO.RAW.ORDERS_V AS SELECT 1;",
                    },
                ],
            },
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--scope",
                "IMPORT_DEMO,type=VIEW",
                "--scope",
                "IMPORT_DEMI",
                "-o",
                str(output_file),
            ]
        )

        assert result.exit_code == 1, result.output
        assert "1 imported, 1 not visible out of 2 total." in result.output
        assert output_file.read_text(encoding="utf-8") == (
            "DEFINE VIEW IMPORT_DEMO.RAW.ORDERS_V AS SELECT 1;\n"
        )

    def test_import_succeeds_when_a_scope_has_nothing_to_import(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor,
            {
                "format_version": 1,
                "summary": {"migrated": 0, "failed": 0},
                "objects": [],
            },
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--scope",
                "IMPORT_DEMO.EMPTY,type=TABLE",
                "-o",
                str(output_file),
            ]
        )

        assert result.exit_code == 0, result.output
        assert "No objects found matching the selection." in result.output
        assert "Nothing was written to" in result.output
        assert not output_file.exists()

    def test_import_with_a_scope_succeeds_when_every_listed_object_is_imported(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor, _import_response()
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--scope",
                "MY_DB.PUBLIC",
                "--object",
                "TABLE:my_db.public.customers",
                "-o",
                str(output_file),
            ]
        )

        # The scope's NOT_SUPPORTED view does not fail the import: only the
        # listed objects have to be imported.
        assert result.exit_code == 0, result.output
        assert "2 imported, 1 not supported out of 3 total." in result.output

    def test_import_with_a_scope_fails_when_a_listed_object_is_not_imported(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        response = _import_response()
        response["objects"].append(
            {
                "type": "TABLE",
                "name": "MY_DB.PUBLIC.TYPO",
                "status": "NOT_VISIBLE",
                "message": "MY_DB.PUBLIC.TYPO doesn't exist or isn't visible to the caller.",
            }
        )
        mock_dcm_manager().import_definitions.return_value = _import_cursor(
            mock_cursor, response
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--scope",
                "MY_DB.PUBLIC",
                "--object",
                "TABLE:MY_DB.PUBLIC.TYPO",
                "-o",
                str(output_file),
            ]
        )

        assert result.exit_code == 1, result.output
        assert "2 imported, 1 not supported, 1 not visible out of 4 total." in (
            result.output
        )
        assert "DEFINE TABLE MY_DB.PUBLIC.CUSTOMERS" in output_file.read_text(
            encoding="utf-8"
        )

    @pytest.mark.parametrize(
        "scopes,error,expected_message",
        [
            (
                ["MY_DB"],
                ProgrammingError(
                    msg="The SYSTEM$DDL_TO_DCM_DEFINITIONS result is larger than "
                    "16 MB. Select fewer objects.",
                    errno=1766,
                ),
                "result is larger than 16 MB. Select fewer objects.",
            ),
            (
                ["MY_DB"],
                ProgrammingError(
                    msg="Invalid selection for SYSTEM$DDL_TO_DCM_DEFINITIONS: "
                    "unsupported type: TABLES.",
                    errno=1765,
                ),
                "unsupported type: TABLES.",
            ),
        ],
        ids=["too_large", "other_server_error"],
    )
    def test_import_shows_server_errors(
        self,
        scopes,
        error,
        expected_message,
        mock_dcm_manager,
        runner,
        mock_connect,
        tmp_path,
    ):
        output_file = tmp_path / "imported.sql"
        mock_dcm_manager().import_definitions.side_effect = error
        scope_args = [arg for scope in scopes for arg in ("--scope", scope)]

        result = runner.invoke(["dcm", "import", *scope_args, "-o", str(output_file)])

        assert result.exit_code == 1, result.output
        assert expected_message in " ".join(result.output.replace("|", " ").split())
        assert not output_file.exists()

    def test_import_needs_a_scope_or_an_object_even_with_a_database(
        self, mock_dcm_manager, runner, mock_connect, tmp_path
    ):
        output_file = tmp_path / "imported.sql"
        result = runner.invoke(
            ["dcm", "import", "--output-file", str(output_file), "--database", "MY_DB"]
        )

        assert result.exit_code == 1, result.output
        assert "At least one --scope or --object must be provided" in result.output
        mock_dcm_manager().import_definitions.assert_not_called()

    @pytest.mark.parametrize("format_name", ["json", "json_ext"])
    def test_import_respects_json_output_formats(
        self,
        mock_dcm_manager,
        runner,
        mock_cursor,
        mock_connect,
        tmp_path,
        format_name,
    ):
        output_file = tmp_path / "imported.sql"
        response_data = _import_response()
        mock_dcm_manager().import_definitions.return_value = _mock_cursor_for_format(
            mock_cursor, response_data, format_name
        )

        result = runner.invoke(
            [
                "dcm",
                "import",
                "--scope",
                "MY_DB",
                "--output-file",
                str(output_file),
                "--format",
                format_name,
            ]
        )

        assert result.exit_code == 0, result.output
        payload = json.loads(result.output)
        _assert_format_result(payload, response_data, format_name)
        assert output_file.exists()

    def test_import_shown_in_help(self, runner):
        result = runner.invoke(["dcm", "--help"])
        assert result.exit_code == 0
        assert "import" in result.output
