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
from unittest import mock

import pytest
from snowflake.cli._plugins.dcm.exceptions import InvalidManifestError
from snowflake.cli._plugins.dcm.models import DCMManifest
from snowflake.cli.api.cli_global_context import get_cli_context_manager
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.cli.api.metrics import CLIMetrics
from snowflake.cli.api.utils.path_utils import change_directory
from snowflake.connector import ProgrammingError

from tests_common.feature_flag_utils import with_feature_flags
from tests_common.span_assert import CompletedSpans, span

CANARY = "canary_secret_xyz123"
TEST_SFQID = "af72f4cc-107c-4f1b-b8a9-7a9811203bc5"
PLAN_JSON = json.dumps({"version": 2, "changeset": []})
COMMANDS = ("plan", "deploy")
_DEFAULT_TARGET_FIELDS = {
    "account_identifier": "MY_ORG-MY_ACCOUNT",
    "project_owner": "MY_ROLE",
}


def _privileges_error() -> ProgrammingError:
    return ProgrammingError(msg="Insufficient privileges", errno=3001)


def _phase(command: str, name: str) -> str:
    return f"cmd.dcm.{command}.{name}"


def _prefix(command: str) -> str:
    return f"cmd.dcm.{command}."


def _full_tree(command: str):
    return (
        span(_phase(command, "resolve")),
        span(_phase(command, "upload")),
        span(_phase(command, "process")),
        span(_phase(command, "wait")),
        span(_phase(command, "fetch")),
    )


def _from_deployment_tree(command: str):
    return (
        span(_phase(command, "resolve")),
        span(_phase(command, "process")),
        span(_phase(command, "wait")),
        span(_phase(command, "fetch")),
    )


def _manifest_without_config():
    return DCMManifest.from_dict(
        {
            "manifest_version": 2,
            "type": "dcm_project",
            "default_target": "dev",
            "targets": {"dev": {"project_name": "ignored", **_DEFAULT_TARGET_FIELDS}},
        }
    )


def _manifest_with_post_hooks():
    return DCMManifest.from_dict(
        {
            "manifest_version": 2,
            "type": "dcm_project",
            "default_target": "dev",
            "run_post_hooks": True,
            "targets": {"dev": {"project_name": "ignored", **_DEFAULT_TARGET_FIELDS}},
        }
    )


def _plan_cursor(mock_cursor, row: str = PLAN_JSON):
    return mock_cursor(rows=[(row,)], columns=("result",))


def _async_method(manager, command: str):
    return getattr(manager(), f"{command}_async")


def _messages(mocked_ctx) -> list[dict]:
    batch = mocked_ctx._telemetry.try_add_log_to_batch  # noqa: SLF001
    return [call.args[0].to_dict()["message"] for call in batch.call_args_list]


def _invoke(runner, command: str, *args: str, name: str = "fooBar"):
    return runner.invoke(["dcm", command, name, *args])


@pytest.fixture(autouse=True)
def _fresh_metrics():
    get_cli_context_manager().metrics = CLIMetrics()
    yield


@pytest.fixture
def mock_dcm_manager():
    with mock.patch(
        "snowflake.cli._plugins.dcm.commands.DCMProjectManager"
    ) as manager_cls:
        instance = manager_cls.return_value
        instance.sync_local_files.return_value = "TMP_STAGE"
        instance.plan_async.return_value = TEST_SFQID
        instance.deploy_async.return_value = TEST_SFQID
        yield manager_cls


@pytest.fixture
def mock_manifest_load():
    with mock.patch("snowflake.cli._plugins.dcm.commands.DCMManifest.load") as loader:
        loader.return_value = _manifest_without_config()
        yield loader


@pytest.fixture
def mock_server_poll(mock_cursor):
    with mock.patch("snowflake.cli._plugins.dcm.commands.ServerPoll") as poll_cls:
        poll_cls.return_value.run.return_value = _plan_cursor(mock_cursor)
        yield poll_cls


@pytest.fixture
def mock_output_stage():
    with mock.patch(
        "snowflake.cli._plugins.dcm.utils.StageManager"
    ) as stage_manager_cls:
        yield stage_manager_cls.return_value


@pytest.fixture
def dcm_project(project_directory):
    with project_directory("dcm_project"):
        yield


# ── Success paths ─────────────────────────────────────────────────────


@pytest.mark.parametrize("command", COMMANDS)
def test_default_emits_every_phase(
    command,
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_connect,
    runner,
    dcm_project,
):
    result = _invoke(runner, command)
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(_prefix(command))
    spans.assert_exactly(*_full_tree(command))
    spans.assert_clean()
    mock_dcm_manager().sync_local_files.assert_called_once()


@pytest.mark.parametrize("command", COMMANDS)
def test_from_deployment_skips_upload(
    command,
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_connect,
    runner,
    dcm_project,
):
    result = _invoke(runner, command, "--deployment", "v1")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(_prefix(command))
    spans.assert_exactly(*_from_deployment_tree(command))
    spans.assert_clean()
    mock_dcm_manager().sync_local_files.assert_not_called()
    assert (
        _async_method(mock_dcm_manager, command).call_args.kwargs["deployment_name"]
        == "v1"
    )


def test_plan_delta_keeps_the_same_tree(
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_connect,
    runner,
    dcm_project,
):
    result = _invoke(runner, "plan", "--delta")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(_prefix("plan"))
    spans.assert_exactly(*_full_tree("plan"))
    spans.assert_clean()
    assert mock_dcm_manager().plan_async.call_args.kwargs["delta"] is True


def test_deploy_skip_plan_keeps_the_same_tree(
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_connect,
    runner,
    dcm_project,
):
    result = _invoke(runner, "deploy", "--skip-plan")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(
        _prefix("deploy")
    )
    spans.assert_exactly(*_full_tree("deploy"))
    spans.assert_clean()
    assert mock_dcm_manager().deploy_async.call_args.kwargs["skip_plan"] is True


def test_deploy_save_output_keeps_the_same_tree(
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_connect,
    runner,
    tmp_path,
):
    with change_directory(tmp_path):
        result = _invoke(runner, "deploy", "--save-output")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(
        _prefix("deploy")
    )
    spans.assert_exactly(*_full_tree("deploy"))
    spans.assert_clean()


def test_plan_save_output_keeps_the_same_tree(
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_output_stage,
    mock_connect,
    runner,
    tmp_path,
):
    with change_directory(tmp_path):
        result = _invoke(runner, "plan", "--save-output")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(_prefix("plan"))
    spans.assert_exactly(*_full_tree("plan"))
    spans.assert_clean()
    mock_output_stage.create.assert_called()


def test_deploy_post_hooks_keep_the_same_tree(
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_connect,
    runner,
    dcm_project,
):
    mock_manifest_load.return_value = _manifest_with_post_hooks()

    with with_feature_flags({FeatureFlag.ENABLE_DCM_POST_HOOKS: True}):
        result = _invoke(runner, "deploy")
    assert result.exit_code == 0, result.output

    spans = CompletedSpans.from_result(mock_connect.mocked_ctx).prefix(
        _prefix("deploy")
    )
    spans.assert_exactly(*_full_tree("deploy"))
    spans.assert_clean()
    server_steps = mock_server_poll.call_args.args[2]
    assert [step.label for step in server_steps] == [
        "RENDER",
        "COMPILE",
        "PLAN",
        "DEPLOY",
        "POST HOOK",
    ]


# ── Failure paths ─────────────────────────────────────────────────────


@pytest.mark.parametrize("command", COMMANDS)
def test_invalid_manifest_fails_resolve(
    command,
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_connect,
    runner,
    dcm_project,
):
    mock_manifest_load.side_effect = InvalidManifestError("Manifest file is empty.")

    result = _invoke(runner, command)
    assert result.exit_code == 1, result.output

    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(_prefix(command))
    spans.assert_exactly(span(_phase(command, "resolve")))
    spans.assert_error(_phase(command, "resolve"), "CliError")
    mock_dcm_manager().sync_local_files.assert_not_called()


@pytest.mark.parametrize("command", COMMANDS)
def test_failed_upload_fails_upload(
    command,
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_connect,
    runner,
    dcm_project,
):
    mock_dcm_manager().sync_local_files.side_effect = _privileges_error()

    result = _invoke(runner, command)
    assert result.exit_code == 1, result.output

    resolve = _phase(command, "resolve")
    upload = _phase(command, "upload")
    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(_prefix(command))
    spans.assert_exactly(span(resolve), span(upload))
    spans.assert_error(upload, "ProgrammingError", code=3001)
    spans.assert_clean(resolve)
    _async_method(mock_dcm_manager, command).assert_not_called()


@pytest.mark.parametrize("command", COMMANDS)
def test_failed_submit_fails_process(
    command,
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_connect,
    runner,
    dcm_project,
):
    _async_method(mock_dcm_manager, command).side_effect = _privileges_error()

    result = _invoke(runner, command)
    assert result.exit_code == 1, result.output

    resolve = _phase(command, "resolve")
    upload = _phase(command, "upload")
    process = _phase(command, "process")
    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(_prefix(command))
    spans.assert_exactly(span(resolve), span(upload), span(process))
    spans.assert_error(process, "ProgrammingError", code=3001)
    spans.assert_clean(resolve, upload)
    mock_server_poll.return_value.run.assert_not_called()


@pytest.mark.parametrize("command", COMMANDS)
def test_failed_poll_fails_wait(
    command,
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_connect,
    runner,
    dcm_project,
):
    mock_server_poll.return_value.run.side_effect = _privileges_error()

    result = _invoke(runner, command)
    assert result.exit_code == 1, result.output

    resolve = _phase(command, "resolve")
    upload = _phase(command, "upload")
    process = _phase(command, "process")
    wait = _phase(command, "wait")
    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(_prefix(command))
    spans.assert_exactly(span(resolve), span(upload), span(process), span(wait))
    spans.assert_error(wait, "ProgrammingError", code=3001)
    spans.assert_clean(resolve, upload, process)


@pytest.mark.parametrize("command", COMMANDS)
def test_bad_payload_fails_fetch(
    command,
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_cursor,
    mock_connect,
    runner,
    dcm_project,
):
    mock_server_poll.return_value.run.return_value = _plan_cursor(
        mock_cursor, "not-json"
    )

    result = _invoke(runner, command)
    assert result.exit_code == 1, result.output

    resolve = _phase(command, "resolve")
    upload = _phase(command, "upload")
    process = _phase(command, "process")
    wait = _phase(command, "wait")
    fetch = _phase(command, "fetch")
    spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix(_prefix(command))
    spans.assert_exactly(
        span(resolve), span(upload), span(process), span(wait), span(fetch)
    )
    spans.assert_error(fetch, "CliError")
    spans.assert_clean(resolve, upload, process, wait)


# ── Canary ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("command", COMMANDS)
@pytest.mark.parametrize(
    "fail_at",
    [None, "resolve", "upload", "process", "wait", "fetch"],
)
def test_canary_values_are_not_in_events(
    command,
    fail_at,
    mock_dcm_manager,
    mock_manifest_load,
    mock_server_poll,
    mock_cursor,
    mock_connect,
    runner,
    dcm_project,
):
    name = CANARY.upper()
    payload = json.dumps(
        {
            "version": 2,
            "changeset": [
                {
                    "type": "CREATE",
                    "object_id": {"domain": "TABLE", "fqn": CANARY},
                    "changes": [],
                }
            ],
        }
    )
    mock_server_poll.return_value.run.return_value = _plan_cursor(mock_cursor, payload)

    if fail_at == "resolve":
        mock_manifest_load.side_effect = InvalidManifestError(
            f"Manifest for {CANARY} is empty."
        )
    elif fail_at == "upload":
        mock_dcm_manager().sync_local_files.side_effect = _privileges_error()
    elif fail_at == "process":
        _async_method(mock_dcm_manager, command).side_effect = _privileges_error()
    elif fail_at == "wait":
        mock_server_poll.return_value.run.side_effect = _privileges_error()
    elif fail_at == "fetch":
        mock_server_poll.return_value.run.return_value = _plan_cursor(
            mock_cursor, CANARY
        )

    result = _invoke(runner, command, name=name)
    if fail_at == "resolve":
        assert CANARY in result.output
    elif fail_at is None:
        assert CANARY.upper() in result.output or CANARY in result.output
    assert (result.exit_code == 0) == (fail_at is None), result.output

    dumped = json.dumps(_messages(mock_connect.mocked_ctx))
    assert _prefix(command) in dumped
    assert CANARY.lower() not in dumped.lower()
