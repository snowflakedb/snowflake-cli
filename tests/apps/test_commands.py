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

import json
import os
import re
import sys
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call, patch

import pytest
from snowflake.cli._plugins.apps.commands import (
    FILES_UPLOADED_COUNTER,
    _app_yml_code_storage,
    _CodeStorage,
    _ensure_cng_url_cert_ready,
    _ensure_utf8_output,
    _entity_code_storage,
    _is_cng_compute_resource,
    _log_service_logs,
    _make_build_log_streamer,
    _utf8_output,
    _warn_if_cng_url_cert_missing,
    snowflake_app_events,
)
from snowflake.cli._plugins.apps.events import parse_lifecycle_records
from snowflake.cli._plugins.apps.generate import _generate_app_yml, _yaml_str
from snowflake.cli._plugins.apps.manager import (
    CERT_PROBE_LABEL,
    CERT_PROBE_TIMEOUT_SECONDS,
    MAX_UPLOAD_ATTEMPTS,
    PER_ACCOUNT_CERT_ISSUE_FUNCTION,
    SNOWFLAKE_APP_ENTITY_TYPE,
    UPLOAD_RETRY_BASE_DELAY_SECONDS,
    UPLOAD_RETRY_MAX_DELAY_SECONDS,
    PerAccountCertStatus,
    SnowflakeAppManager,
    _get_entity,
    _get_snowflake_app_entities,
    _poll_until,
    _resolve_entity_id,
    _ts,
    _upload_retry_delay,
    app_fqn,
    is_personal_database,
    perform_bundle,
)
from snowflake.cli._plugins.apps.upload_errors import UploadError
from snowflake.cli._plugins.connection.util import UIParameter
from snowflake.cli.api.cli_global_context import get_cli_context_manager
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.identifiers import FQN
from snowflake.cli.api.metrics import CLIMetrics, CLIMetricsSpan
from snowflake.cli.api.project.schemas.entities.common import PathMapping
from snowflake.connector.cursor import DictCursor
from snowflake.connector.errors import OperationalError, ProgrammingError

from tests_common import change_directory, simulated_ansi_locale

EXECUTE_QUERY = "snowflake.cli._plugins.apps.manager.SnowflakeAppManager.execute_query"
EXECUTE_QUERY_WITH_PARAMS = (
    "snowflake.cli._plugins.apps.manager.SnowflakeAppManager.execute_query_with_params"
)
GET_CLI_CONTEXT = "snowflake.cli._plugins.apps.manager.get_cli_context"
GET_ENV_USERNAME = "snowflake.cli._plugins.apps.commands.get_env_username"
FETCH_APP_SERVICE_DEFAULTS = (
    "snowflake.cli._plugins.apps.manager.SnowflakeAppManager"
    ".fetch_app_service_defaults"
)
MANAGER_CLI_CONSOLE = "snowflake.cli._plugins.apps.manager.cli_console"


_SNOWFLAKE_APP_YML = """definition_version: '2'
entities:
  my_app:
    type: snowflake-app
    identifier: my_app
    artifacts:
      - src: "*"
        dest: ./
"""


def _write_snowflake_app_yml(path):
    """Write a minimal ``snowflake.yml`` containing a single ``snowflake-app``
    entity so that ``@with_app_flow_routing()`` can detect the Snowflake App Runtime
    flow when the CLI is invoked from ``path``.
    """
    (path / "snowflake.yml").write_text(_SNOWFLAKE_APP_YML)


def _reset_command_metrics():
    get_cli_context_manager().metrics = CLIMetrics()


def _get_completed_span(span_name: str) -> dict:
    spans = get_cli_context_manager().metrics.completed_spans
    for span in spans:
        if span[CLIMetricsSpan.NAME_KEY] == span_name:
            return span
    raise AssertionError(
        f"Span {span_name!r} not found. Recorded spans: "
        f"{[span[CLIMetricsSpan.NAME_KEY] for span in spans]}"
    )


_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_PANEL_BORDER = re.compile(r"[|\u2502\u2503\u250c-\u257f]")


def _unwrapped(output: str) -> str:
    """Flatten Rich's error panel so assertions can span its line wrapping.

    Where Rich wraps a message, and whether it colours it, depends on the
    terminal it thinks it is writing to. Dropping the colour codes and the
    panel border characters leaves the text itself, so an assertion does not
    have to guess the width.
    """
    plain = _ANSI_ESCAPE.sub("", output)
    return " ".join(_PANEL_BORDER.sub(" ", plain).split())


def _stage_backed_entity() -> Mock:
    """A deployable ``snowflake.yml`` entity that stores code in a stage."""
    entity = Mock()
    fqn = Mock()
    fqn.name = "MY_APP"
    fqn.database = "TEST_DB"
    fqn.schema = "TEST_SCHEMA"
    entity.fqn = fqn
    entity.code_stage = Mock(
        encryption_type="SNOWFLAKE_SSE",
        database=None,
        schema_=None,
    )
    entity.code_stage.name = "MY_STAGE"
    entity.code_workspace = None
    entity.artifacts = []
    entity.meta = None
    entity.runtime_image = "runtime:latest"
    entity.query_warehouse = "WH"
    entity.artifact_repository = None
    entity.build_compute_pool = None
    entity.service_compute_pool = None
    entity.build_eai = None
    return entity


def _uploads_then_raises(results: list, error: BaseException):
    """Build an ``upload_to_*`` stand-in that yields *results*, then fails."""

    def upload(*args, **kwargs):
        yield from results
        raise error

    return upload


# ── Helper function tests ─────────────────────────────────────────────


class TestGetSnowflakeAppEntities:
    @patch(GET_CLI_CONTEXT)
    def test_raises_when_no_project_def(self, mock_ctx):
        mock_ctx().project_definition = None
        with pytest.raises(CliError, match="No snowflake.yml found"):
            _get_snowflake_app_entities()

    @patch(GET_CLI_CONTEXT)
    def test_returns_empty_dict_when_no_entities(self, mock_ctx):
        mock_project_def = Mock()
        mock_project_def.entities = {}
        mock_ctx().project_definition = mock_project_def
        result = _get_snowflake_app_entities()
        assert result == {}

    @patch(GET_CLI_CONTEXT)
    def test_returns_snowflake_app_entities_only(self, mock_ctx):
        app_entity = Mock()
        app_entity.type = SNOWFLAKE_APP_ENTITY_TYPE

        other_entity = Mock()
        other_entity.type = "streamlit"

        mock_project_def = Mock()
        mock_project_def.entities = {
            "my_app": app_entity,
            "my_streamlit": other_entity,
        }
        mock_ctx().project_definition = mock_project_def

        result = _get_snowflake_app_entities()
        assert "my_app" in result
        assert "my_streamlit" not in result


class TestResolveEntityId:
    def test_returns_provided_id(self):
        result = _resolve_entity_id("my_app")
        assert result == "my_app"

    @patch(
        "snowflake.cli._plugins.apps.manager._get_snowflake_app_entities",
        return_value={},
    )
    def test_raises_when_no_entities(self, _):
        with pytest.raises(CliError, match="No snowflake-app entities found"):
            _resolve_entity_id(None)

    @patch(
        "snowflake.cli._plugins.apps.manager._get_snowflake_app_entities",
        return_value={"my_app": Mock()},
    )
    def test_auto_resolves_single_entity(self, _):
        result = _resolve_entity_id(None)
        assert result == "my_app"

    @patch(
        "snowflake.cli._plugins.apps.manager._get_snowflake_app_entities",
        return_value={"app_1": Mock(), "app_2": Mock()},
    )
    def test_raises_when_multiple_entities(self, _):
        with pytest.raises(CliError, match="Multiple snowflake-app entities found"):
            _resolve_entity_id(None)


class TestGetEntity:
    @patch(
        "snowflake.cli._plugins.apps.manager._get_snowflake_app_entities",
    )
    def test_returns_entity(self, mock_get):
        from snowflake.cli._plugins.apps.snowflake_app_entity_model import (
            SnowflakeAppEntityModel,
        )

        entity = Mock(spec=SnowflakeAppEntityModel)
        mock_get.return_value = {"my_app": entity}
        result = _get_entity("my_app")
        assert result is entity

    @patch(
        "snowflake.cli._plugins.apps.manager._get_snowflake_app_entities",
        return_value={},
    )
    def test_raises_when_not_found(self, _):
        with pytest.raises(CliError, match="Entity 'my_app' not found"):
            _get_entity("my_app")


# ── _ts tests ─────────────────────────────────────────────────────────


class TestTs:
    """Tests for the _ts() timestamp helper used in polling messages."""

    @patch("snowflake.cli._plugins.apps.manager.time.strftime", return_value="12:34:56")
    def test_returns_formatted_time(self, mock_strftime):
        assert _ts() == "12:34:56"
        mock_strftime.assert_called_once_with("%H:%M:%S")

    @patch("snowflake.cli._plugins.apps.manager.time.strftime", return_value="00:00:00")
    def test_midnight_format(self, mock_strftime):
        assert _ts() == "00:00:00"


# ── _poll_until tests ─────────────────────────────────────────────────


class TestPollUntilPredicateMode:
    """Tests for the predicate-based (is_done / is_error) mode of _poll_until."""

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_is_done_predicate_returns_value(self, mock_sleep):
        result = _poll_until(
            poll_fn=lambda: "https://my-app.snowflakecomputing.app",
            is_done=lambda url: url is not None
            and "provisioning in progress" not in url.lower(),
            timeout_message="timed out",
        )
        assert result == "https://my-app.snowflakecomputing.app"

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_is_done_with_none_then_provisioning_then_ready(self, mock_sleep):
        values = iter(
            [
                None,
                "Provisioning in progress",
                "https://my-app.snowflakecomputing.app",
            ]
        )
        result = _poll_until(
            poll_fn=lambda: next(values),
            is_done=lambda url: url is not None
            and "provisioning in progress" not in url.lower(),
            format_status=lambda url: url or "not yet available",
            timeout_message="timed out",
        )
        assert result == "https://my-app.snowflakecomputing.app"
        assert mock_sleep.call_count == 3

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_is_error_predicate_raises_cli_error(self, mock_sleep):
        with pytest.raises(CliError, match="something failed"):
            _poll_until(
                poll_fn=lambda: "ERROR_STATE",
                is_done=lambda v: v == "READY",
                is_error=lambda v: v.startswith("ERROR"),
                timeout_message="something failed",
            )

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_is_error_predicate_rewrites_timeout_wording(self, mock_sleep):
        with pytest.raises(CliError, match="Upgrade failed"):
            _poll_until(
                poll_fn=lambda: "FAILED",
                is_done=lambda v: v == "READY",
                is_error=lambda v: v == "FAILED",
                timeout_message="Upgrade timed out. Check logs:",
            )

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_predicate_mode_timeout(self, mock_sleep):
        with pytest.raises(CliError, match="timed out"):
            _poll_until(
                poll_fn=lambda: None,
                is_done=lambda v: v is not None,
                max_attempts=3,
                interval_seconds=1,
                timeout_message="timed out",
            )
        assert mock_sleep.call_count == 3

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_format_status_used_in_predicate_mode(self, mock_sleep, capsys):
        values = iter([None, "https://ready.app"])
        _poll_until(
            poll_fn=lambda: next(values),
            is_done=lambda url: url is not None and url.startswith("https://"),
            format_status=lambda url: url or "waiting...",
            max_attempts=5,
            timeout_message="timed out",
        )
        # Just verify it completes without error; the format_status lambda
        # is exercised by the cli_console.step call inside _poll_until.
        assert mock_sleep.call_count == 2


class TestPollUntilStateSetMode:
    """Verify the original state-set mode still works after refactoring."""

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_done_state_returns(self, mock_sleep):
        result = _poll_until(
            poll_fn=lambda: "DONE",
            done_states={"DONE"},
            error_states={"FAILED"},
            known_pending_states={"PENDING"},
            timeout_message="timed out",
        )
        assert result == "DONE"

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_error_state_raises(self, mock_sleep):
        with pytest.raises(CliError, match="failed"):
            _poll_until(
                poll_fn=lambda: "FAILED",
                done_states={"DONE"},
                error_states={"FAILED"},
                known_pending_states={"PENDING"},
                timeout_message="timed out",
            )

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_unknown_state_raises(self, mock_sleep):
        with pytest.raises(CliError, match="unexpected status=UNKNOWN"):
            _poll_until(
                poll_fn=lambda: "UNKNOWN",
                done_states={"DONE"},
                error_states={"FAILED"},
                known_pending_states={"PENDING"},
                timeout_message="timed out",
            )

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_pending_then_done(self, mock_sleep):
        values = iter(["PENDING", "PENDING", "DONE"])
        result = _poll_until(
            poll_fn=lambda: next(values),
            done_states={"DONE"},
            error_states={"FAILED"},
            known_pending_states={"PENDING"},
            timeout_message="timed out",
        )
        assert result == "DONE"
        assert mock_sleep.call_count == 3

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_state_set_timeout(self, mock_sleep):
        with pytest.raises(CliError, match="timed out"):
            _poll_until(
                poll_fn=lambda: "PENDING",
                done_states={"DONE"},
                error_states={"FAILED"},
                known_pending_states={"PENDING"},
                max_attempts=2,
                timeout_message="timed out",
            )
        assert mock_sleep.call_count == 2


class TestPollUntilOnPoll:
    """Tests for the ``on_poll`` callback used to stream log lines."""

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_on_poll_invoked_each_second(self, mock_sleep):
        """``on_poll`` runs once per second within each ``interval_seconds``."""
        on_poll = Mock()
        values = iter(["PENDING", "DONE"])
        _poll_until(
            poll_fn=lambda: next(values),
            done_states={"DONE"},
            error_states={"FAILED"},
            known_pending_states={"PENDING"},
            interval_seconds=3,
            timeout_message="timed out",
            on_poll=on_poll,
        )
        # 2 polling iterations × 3 seconds = 6 calls
        assert on_poll.call_count == 6
        assert mock_sleep.call_count == 6

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_on_poll_exception_swallowed(self, mock_sleep):
        """Exceptions raised by ``on_poll`` must not interrupt polling."""
        on_poll = Mock(side_effect=RuntimeError("transient"))
        values = iter(["PENDING", "DONE"])
        result = _poll_until(
            poll_fn=lambda: next(values),
            done_states={"DONE"},
            error_states={"FAILED"},
            known_pending_states={"PENDING"},
            interval_seconds=2,
            timeout_message="timed out",
            on_poll=on_poll,
        )
        assert result == "DONE"
        assert on_poll.call_count == 4

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    def test_on_poll_omitted_uses_single_sleep(self, mock_sleep):
        """Without ``on_poll``, ``_poll_until`` sleeps once per iteration."""
        values = iter(["PENDING", "DONE"])
        _poll_until(
            poll_fn=lambda: next(values),
            done_states={"DONE"},
            error_states={"FAILED"},
            known_pending_states={"PENDING"},
            interval_seconds=3,
            timeout_message="timed out",
        )
        assert mock_sleep.call_count == 2
        mock_sleep.assert_called_with(3)


class TestPollUntilStatusMessage:
    """Verify the per-iteration status step includes a ``[HH:MM:SS]`` prefix."""

    @patch("snowflake.cli._plugins.apps.manager.cli_console")
    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    @patch("snowflake.cli._plugins.apps.manager.time.strftime", return_value="10:00:00")
    def test_status_step_includes_timestamp(self, _mock_strftime, _mock_sleep, mock_cc):
        _poll_until(
            poll_fn=lambda: "DONE",
            done_states={"DONE"},
            error_states={"FAILED"},
            known_pending_states={"PENDING"},
            timeout_message="timed out",
        )
        mock_cc.step.assert_called_once_with("[10:00:00] Status: DONE")

    @patch("snowflake.cli._plugins.apps.manager.cli_console")
    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    @patch("snowflake.cli._plugins.apps.manager.time.strftime", return_value="23:59:59")
    def test_status_step_timestamp_format(self, _mock_strftime, _mock_sleep, mock_cc):
        """Status line uses [HH:MM:SS] bracket format."""
        _poll_until(
            poll_fn=lambda: "DONE",
            done_states={"DONE"},
            error_states={"FAILED"},
            known_pending_states={"PENDING"},
            timeout_message="timed out",
        )
        step_arg = mock_cc.step.call_args[0][0]
        assert step_arg.startswith("[23:59:59] Status: ")


# ── Build log streamer tests ──────────────────────────────────────────


class TestMakeBuildLogStreamer:
    """Tests for ``_make_build_log_streamer`` incremental log diffing.

    The streamer is wired into ``snow app deploy`` as a ``_poll_until``
    ``on_poll`` callback so build logs stream to the user when they
    pass ``--verbose``.
    """

    def test_first_call_prints_all_lines(self):
        manager = Mock()
        manager.get_build_job_logs.return_value = ["line1", "line2", "line3"]
        fqn = FQN.from_string("DB.SCHEMA.BUILD_JOB")

        streamer = _make_build_log_streamer(manager, fqn)
        with patch("snowflake.cli._plugins.apps.commands.log") as mock_log:
            streamer()

        assert mock_log.info.call_count == 3
        mock_log.info.assert_any_call("line1")
        mock_log.info.assert_any_call("line2")
        mock_log.info.assert_any_call("line3")

    def test_subsequent_call_prints_only_new_lines(self):
        manager = Mock()
        fqn = FQN.from_string("DB.SCHEMA.BUILD_JOB")
        streamer = _make_build_log_streamer(manager, fqn)

        with patch("snowflake.cli._plugins.apps.commands.log") as mock_log:
            manager.get_build_job_logs.return_value = ["line1", "line2"]
            streamer()
            assert mock_log.info.call_count == 2

            mock_log.info.reset_mock()
            manager.get_build_job_logs.return_value = [
                "line1",
                "line2",
                "line3",
                "line4",
            ]
            streamer()
            assert mock_log.info.call_count == 2
            mock_log.info.assert_any_call("line3")
            mock_log.info.assert_any_call("line4")

    def test_no_new_lines_prints_nothing(self):
        manager = Mock()
        fqn = FQN.from_string("DB.SCHEMA.BUILD_JOB")
        streamer = _make_build_log_streamer(manager, fqn)

        with patch("snowflake.cli._plugins.apps.commands.log") as mock_log:
            manager.get_build_job_logs.return_value = ["line1"]
            streamer()
            mock_log.info.reset_mock()

            manager.get_build_job_logs.return_value = ["line1"]
            streamer()
            mock_log.info.assert_not_called()

    def test_empty_logs_prints_nothing(self):
        manager = Mock()
        manager.get_build_job_logs.return_value = []
        fqn = FQN.from_string("DB.SCHEMA.BUILD_JOB")
        streamer = _make_build_log_streamer(manager, fqn)

        with patch("snowflake.cli._plugins.apps.commands.log") as mock_log:
            streamer()
            mock_log.info.assert_not_called()

    def test_exception_is_swallowed(self):
        manager = Mock()
        manager.get_build_job_logs.side_effect = RuntimeError("connection lost")
        fqn = FQN.from_string("DB.SCHEMA.BUILD_JOB")
        streamer = _make_build_log_streamer(manager, fqn)

        streamer()  # should not raise

    def test_exception_does_not_reset_seen_count(self):
        manager = Mock()
        fqn = FQN.from_string("DB.SCHEMA.BUILD_JOB")
        streamer = _make_build_log_streamer(manager, fqn)

        with patch("snowflake.cli._plugins.apps.commands.log") as mock_log:
            manager.get_build_job_logs.return_value = ["line1", "line2"]
            streamer()
            assert mock_log.info.call_count == 2

            mock_log.info.reset_mock()
            manager.get_build_job_logs.side_effect = RuntimeError("transient")
            streamer()
            mock_log.info.assert_not_called()

            manager.get_build_job_logs.side_effect = None
            manager.get_build_job_logs.return_value = ["line1", "line2", "line3"]
            streamer()
            assert mock_log.info.call_count == 1
            mock_log.info.assert_called_with("line3")


class TestIsCngComputeResource:
    """Tests for the CNG (serverless) compute-resource predicate."""

    @pytest.mark.parametrize(
        "value, expected",
        [
            ("SERVERLESS", True),
            ("serverless", True),  # case-insensitive
            ("Serverless", True),
            ("COMPUTE_POOL", False),
            ("", False),
            (None, False),
        ],
    )
    def test_predicate(self, value, expected):
        assert _is_cng_compute_resource(value) is expected


class TestServerlessAccountParameters:
    """SERVERLESS is allowed only when the UI feature parameter is ENABLED."""

    def _manager(self):
        mgr = SnowflakeAppManager.__new__(SnowflakeAppManager)
        object.__setattr__(mgr, "_connection", Mock())
        return mgr

    @pytest.mark.parametrize("value", ["ENABLED", "ENABLED_PUBLIC_PREVIEW"])
    @patch("snowflake.cli._plugins.apps.manager.get_ui_parameter")
    def test_enabled_when_feature_parameter_is_enabled(self, mock_get, value):
        from snowflake.cli._plugins.connection.util import UIParameter

        mock_get.return_value = value
        mgr = self._manager()
        assert mgr.serverless_account_parameters_enabled() is True
        mock_get.assert_called_once_with(
            mgr.connection,
            UIParameter.FEATURE_APPLICATION_SERVICE_COMPUTE_RESOURCE_SERVERLESS,
            None,
        )

    @pytest.mark.parametrize("value", ["DISABLED", "DISABLED_PRIVATE_PREVIEW"])
    @patch("snowflake.cli._plugins.apps.manager.get_ui_parameter")
    def test_disabled_when_feature_parameter_is_not_enabled(self, mock_get, value):
        mock_get.return_value = value
        mgr = self._manager()
        assert mgr.serverless_account_parameters_enabled() is False

    @patch("snowflake.cli._plugins.apps.manager.get_ui_parameter", return_value=None)
    def test_disabled_when_feature_parameter_is_missing(self, mock_get):
        mgr = self._manager()
        assert mgr.serverless_account_parameters_enabled() is False

    @patch(
        "snowflake.cli._plugins.apps.manager.get_ui_parameter",
        side_effect=ProgrammingError("denied"),
    )
    def test_disabled_when_a_parameter_cannot_be_read(self, mock_get):
        mgr = self._manager()
        assert mgr.serverless_account_parameters_enabled() is False


class TestPythonRuntimeParameters:
    """The Python runtime is allowed per compute resource by a UI parameter."""

    _GET_UI_PARAMETER = "snowflake.cli._plugins.apps.manager.get_ui_parameter"

    def _manager(self):
        mgr = SnowflakeAppManager.__new__(SnowflakeAppManager)
        mgr._connection = Mock()  # noqa: SLF001
        return mgr

    @pytest.mark.parametrize(
        "compute_resource, parameter",
        [
            ("SERVERLESS", UIParameter.APP_PYTHON_RUNTIME_SERVERLESS),
            (
                "MANAGED_COMPUTE_POOL",
                UIParameter.APP_PYTHON_RUNTIME_MANAGED_COMPUTE_POOL,
            ),
        ],
    )
    def test_reads_parameter_for_compute_resource(self, compute_resource, parameter):
        connection = Mock()
        mgr = SnowflakeAppManager.__new__(SnowflakeAppManager)
        mgr._connection = connection  # noqa: SLF001
        with patch(self._GET_UI_PARAMETER, return_value=True) as mock_get:
            assert mgr.python_runtime_enabled(compute_resource) is True
        mock_get.assert_called_once_with(connection, parameter, False)

    @pytest.mark.parametrize(
        "value, expected",
        [(True, True), ("true", True), (False, False), ("false", False)],
    )
    def test_value(self, value, expected):
        with patch(self._GET_UI_PARAMETER, return_value=value):
            assert self._manager().python_runtime_enabled("SERVERLESS") is expected

    def test_disabled_when_parameter_cannot_be_read(self):
        with patch(self._GET_UI_PARAMETER, side_effect=ProgrammingError("denied")):
            assert self._manager().python_runtime_enabled("SERVERLESS") is False


class TestEnsureCngUrlCertReady:
    """Tests for the CNG per-account URL certificate deploy pre-check."""

    _PROBE_HOST = (
        f"{CERT_PROBE_LABEL}.sfengineering-gbloom.qa6.us-west-2.aws.snowflake.app"
    )

    def _manager(self, status):
        manager = Mock()
        manager.per_account_cert_probe_host.return_value = self._PROBE_HOST
        manager.per_account_cert_status_for_host.return_value = status
        return manager

    def test_provisioned_proceeds_without_error(self):
        manager = self._manager(PerAccountCertStatus.PROVISIONED)
        _ensure_cng_url_cert_ready(manager, skip=False, required=True)  # no raise
        manager.per_account_cert_status_for_host.assert_called_once_with(
            self._PROBE_HOST
        )
        manager.issue_per_account_url_cert.assert_not_called()

    def test_skip_does_not_probe_or_issue(self):
        manager = self._manager(PerAccountCertStatus.NOT_PROVISIONED)
        with patch("snowflake.cli._plugins.apps.commands.cli_console") as mock_cc:
            _ensure_cng_url_cert_ready(manager, skip=True, required=True)  # no raise
        manager.per_account_cert_probe_host.assert_not_called()
        manager.issue_per_account_url_cert.assert_not_called()
        mock_cc.warning.assert_not_called()
        mock_cc.step.assert_not_called()

    def test_undeterminable_host_skips_silently(self):
        # No app host could be derived → no evidence about the cert, so skip
        # without warning (the common default-connection case must stay quiet).
        manager = Mock()
        manager.per_account_cert_probe_host.return_value = None
        with patch("snowflake.cli._plugins.apps.commands.cli_console") as mock_cc:
            _ensure_cng_url_cert_ready(manager, skip=False, required=True)
        manager.per_account_cert_status_for_host.assert_not_called()
        mock_cc.warning.assert_not_called()
        manager.issue_per_account_url_cert.assert_not_called()

    def test_unknown_warns_and_proceeds(self):
        manager = self._manager(PerAccountCertStatus.UNKNOWN)
        with patch("snowflake.cli._plugins.apps.commands.cli_console") as mock_cc:
            _ensure_cng_url_cert_ready(manager, skip=False, required=True)
        mock_cc.warning.assert_called_once()
        manager.issue_per_account_url_cert.assert_not_called()

    def test_not_provisioned_starts_issuance_then_raises_when_required(self):
        manager = self._manager(PerAccountCertStatus.NOT_PROVISIONED)
        with patch("snowflake.cli._plugins.apps.commands.cli_console"):
            with pytest.raises(CliError) as exc:
                _ensure_cng_url_cert_ready(manager, skip=False, required=True)
        manager.issue_per_account_url_cert.assert_called_once()
        assert PER_ACCOUNT_CERT_ISSUE_FUNCTION in str(exc.value)
        assert "Provisioning has been started" in str(exc.value)

    def test_not_provisioned_starts_issuance_then_warns_when_not_required(self):
        # --upload-only / --build-only create no service, so a missing
        # certificate starts issuance and warns rather than aborting the phase.
        manager = self._manager(PerAccountCertStatus.NOT_PROVISIONED)
        with patch("snowflake.cli._plugins.apps.commands.cli_console") as mock_cc:
            _ensure_cng_url_cert_ready(manager, skip=False, required=False)  # no raise
        manager.issue_per_account_url_cert.assert_called_once()
        mock_cc.warning.assert_called_once()
        assert "Provisioning has been started" in mock_cc.warning.call_args.args[0]


class TestWarnIfCngUrlCertMissing:
    """Tests for the CNG per-account URL certificate ``open`` advisory."""

    _URL = "https://myapp.sfengineering-gbloom.qa6.us-west-2.aws.snowflake.app"

    def test_warns_when_not_provisioned(self):
        manager = Mock()
        manager.per_account_cert_status_for_url.return_value = (
            PerAccountCertStatus.NOT_PROVISIONED
        )
        with patch("snowflake.cli._plugins.apps.commands.cli_console") as mock_cc:
            _warn_if_cng_url_cert_missing(manager, self._URL)
        manager.per_account_cert_status_for_url.assert_called_once_with(self._URL)
        mock_cc.warning.assert_called_once()

    @pytest.mark.parametrize(
        "status", [PerAccountCertStatus.PROVISIONED, PerAccountCertStatus.UNKNOWN]
    )
    def test_quiet_when_provisioned_or_unknown(self, status):
        manager = Mock()
        manager.per_account_cert_status_for_url.return_value = status
        with patch("snowflake.cli._plugins.apps.commands.cli_console") as mock_cc:
            _warn_if_cng_url_cert_missing(manager, self._URL)
        mock_cc.warning.assert_not_called()

    def test_probe_error_swallowed(self):
        manager = Mock()
        manager.per_account_cert_status_for_url.side_effect = RuntimeError("boom")
        _warn_if_cng_url_cert_missing(manager, self._URL)  # should not raise


class TestPerAccountAppHostname:
    """Tests for deriving the per-account app URL host from session + connection."""

    def _manager(self):
        return SnowflakeAppManager.__new__(SnowflakeAppManager)

    @pytest.mark.parametrize(
        "sql_host, expected_infra",
        [
            # Regioned connection host (qa6): infra is region + cloud.
            ("gbloom.qa6.us-west-2.aws.snowflakecomputing.com", "qa6.us-west-2.aws"),
            # PrivateLink: the trailing label is preserved (matches the cert SAN).
            (
                "gbloom.qa6.us-west-2.aws.privatelink.snowflakecomputing.com",
                "qa6.us-west-2.aws.privatelink",
            ),
            # Prod regioned host: region + cloud.
            ("xy12345.us-east-1.aws.snowflakecomputing.com", "us-east-1.aws"),
            # Region-less alias / us-west-2 legacy host carry no infra.
            ("myorg-myacct.snowflakecomputing.com", None),
            ("xy12345.snowflakecomputing.com", None),
            (None, None),
        ],
    )
    def test_infra_from_sql_host(self, sql_host, expected_infra):
        assert (
            SnowflakeAppManager._infra_from_sql_host(sql_host)  # noqa: SLF001
            == expected_infra
        )

    @pytest.mark.parametrize(
        "sql_host, expected_infra",
        [
            ("xy12345.us-east-1.aws.custom.tld", "us-east-1.aws"),
            (
                "gbloom.qa6.us-west-2.aws.privatelink.custom.tld",
                "qa6.us-west-2.aws.privatelink",
            ),
        ],
    )
    def test_infra_from_sql_host_custom_dns_when_air_gapped(
        self, sql_host, expected_infra, monkeypatch
    ):
        monkeypatch.setenv("SNOWFLAKE_CLI_AIR_GAPPED", "true")
        assert (
            SnowflakeAppManager._infra_from_sql_host(sql_host)  # noqa: SLF001
            == expected_infra
        )

    def test_infra_from_sql_host_custom_dns_ignored_when_not_air_gapped(self):
        assert (
            SnowflakeAppManager._infra_from_sql_host(  # noqa: SLF001
                "xy12345.us-east-1.aws.custom.tld"
            )
            is None
        )

    def _deployment_info_conn(self, host, payload=None, *, raises=False):
        conn = Mock(host=host)
        if raises:
            conn.execute_string.side_effect = RuntimeError("function disabled")
            return conn
        cursor = Mock()
        cursor.fetchone.return_value = {"INFO": payload}
        conn.execute_string.return_value = (cursor,)
        return conn

    def test_account_infra_uses_dns_region_id_not_sql_host(self):
        # The SQL host names one deployment; the shared DNS zone names another.
        mgr = self._manager()
        conn = self._deployment_info_conn(
            "acct.shard2.us-west-2.aws.snowflakecomputing.com",
            json.dumps({"dnsRegionId": "us-west-2.aws"}),
        )
        with patch(
            "snowflake.cli._plugins.apps.manager.get_cli_context"
        ) as mock_ctx, patch(
            "snowflake.cli._plugins.apps.manager.guess_regioned_host_from_allowlist"
        ) as mock_allowlist:
            mock_ctx.return_value.connection = conn
            assert mgr._account_infra() == "us-west-2.aws"  # noqa: SLF001
        mock_allowlist.assert_not_called()

    def test_account_infra_lowercases_dns_region_id(self):
        mgr = self._manager()
        conn = self._deployment_info_conn(
            "acct.shard1.us-west-2.aws.snowflakecomputing.com",
            json.dumps({"dnsRegionId": "US-WEST-2.AWS"}),
        )
        with patch("snowflake.cli._plugins.apps.manager.get_cli_context") as mock_ctx:
            mock_ctx.return_value.connection = conn
            assert mgr._account_infra() == "us-west-2.aws"  # noqa: SLF001

    def test_account_infra_appends_privatelink_to_dns_region_id(self):
        mgr = self._manager()
        conn = self._deployment_info_conn(
            "acct.shard2.us-west-2.aws.privatelink.snowflakecomputing.com",
            json.dumps({"dnsRegionId": "us-west-2.aws"}),
        )
        with patch("snowflake.cli._plugins.apps.manager.get_cli_context") as mock_ctx:
            mock_ctx.return_value.connection = conn
            assert mgr._account_infra() == "us-west-2.aws.privatelink"  # noqa: SLF001

    @pytest.mark.parametrize(
        "payload",
        [
            None,
            "",
            "not-json",
            json.dumps({"region": "us-west-2"}),
            json.dumps({"dnsRegionId": "unknownregion.unknowncsp"}),
            json.dumps({"dnsRegionId": "us-west-2.aws/extra"}),
            json.dumps({"dnsRegionId": ".us-west-2.aws"}),
        ],
    )
    def test_account_infra_falls_back_to_sql_host_without_dns_region_id(self, payload):
        mgr = self._manager()
        conn = self._deployment_info_conn(
            "acct.shard2.us-west-2.aws.snowflakecomputing.com",
            payload,
        )
        with patch("snowflake.cli._plugins.apps.manager.get_cli_context") as mock_ctx:
            mock_ctx.return_value.connection = conn
            assert mgr._account_infra() == "shard2.us-west-2.aws"  # noqa: SLF001

    def test_account_infra_falls_back_when_deployment_info_unavailable(self):
        mgr = self._manager()
        conn = self._deployment_info_conn(
            "acct.qa6.us-west-2.aws.snowflakecomputing.com",
            raises=True,
        )
        with patch("snowflake.cli._plugins.apps.manager.get_cli_context") as mock_ctx:
            mock_ctx.return_value.connection = conn
            assert mgr._account_infra() == "qa6.us-west-2.aws"  # noqa: SLF001

    def test_account_infra_falls_back_to_allowlist_for_regionless_host(self):
        # Regionless host and no DNS region: recover infra from the allowlist.
        mgr = self._manager()
        conn = self._deployment_info_conn(
            "myorg-myacct.snowflakecomputing.com",
            raises=True,
        )
        with patch(
            "snowflake.cli._plugins.apps.manager.get_cli_context"
        ) as mock_ctx, patch(
            "snowflake.cli._plugins.apps.manager.guess_regioned_host_from_allowlist",
            return_value="xy12345.us-east-1.aws.snowflakecomputing.com",
        ):
            mock_ctx.return_value.connection = conn
            assert mgr._account_infra() == "us-east-1.aws"  # noqa: SLF001

    def test_org_account_slug_lowercases_and_hyphenates_underscores(self):
        # Account names may contain underscores; per-account URLs render them as
        # hyphens (underscores are illegal in DNS labels).
        mgr = self._manager()
        identifier = SimpleNamespace(organization_name="MyOrg", account_name="MY_ACCT")
        with patch("snowflake.cli._plugins.apps.manager.get_cli_context"), patch(
            "snowflake.cli._plugins.apps.manager.get_account_identifier",
            return_value=identifier,
        ):
            assert mgr._org_account_slug() == "myorg-my-acct"  # noqa: SLF001

    def test_org_account_slug_none_when_identifier_unavailable(self):
        mgr = self._manager()
        with patch("snowflake.cli._plugins.apps.manager.get_cli_context"), patch(
            "snowflake.cli._plugins.apps.manager.get_account_identifier",
            side_effect=RuntimeError("no row"),
        ):
            assert mgr._org_account_slug() is None  # noqa: SLF001

    def test_builds_org_account_app_host(self):
        mgr = self._manager()
        with patch.object(
            SnowflakeAppManager,
            "_account_infra",
            return_value="qa6.us-west-2.aws",
        ), patch.object(
            SnowflakeAppManager,
            "_org_account_slug",
            return_value="sfengineering-gbloom",
        ):
            assert (
                mgr._per_account_app_hostname()  # noqa: SLF001
                == "sfengineering-gbloom.qa6.us-west-2.aws.snowflake.app"
            )

    def test_unknown_host_skips_commercial_app_domain_when_air_gapped(
        self, monkeypatch
    ):
        monkeypatch.setenv("SNOWFLAKE_CLI_AIR_GAPPED", "true")
        monkeypatch.delenv("SNOWFLAKE_CLI_PER_ACCOUNT_APP_DOMAIN", raising=False)
        mgr = self._manager()
        conn = Mock(host=None)
        with patch(
            "snowflake.cli._plugins.apps.manager.get_cli_context"
        ) as mock_ctx, patch.object(
            SnowflakeAppManager,
            "_account_infra",
            return_value="us-east-1.aws",
        ), patch.object(
            SnowflakeAppManager,
            "_org_account_slug",
            return_value="myorg-myacct",
        ):
            mock_ctx.return_value.connection = conn
            assert mgr._per_account_app_hostname() is None  # noqa: SLF001

    def test_commercial_host_keeps_snowflake_app_when_air_gapped(self, monkeypatch):
        monkeypatch.setenv("SNOWFLAKE_CLI_AIR_GAPPED", "true")
        monkeypatch.delenv("SNOWFLAKE_CLI_PER_ACCOUNT_APP_DOMAIN", raising=False)
        mgr = self._manager()
        conn = Mock(host="xy12345.us-east-1.aws.snowflakecomputing.com")
        with patch(
            "snowflake.cli._plugins.apps.manager.get_cli_context"
        ) as mock_ctx, patch.object(
            SnowflakeAppManager,
            "_account_infra",
            return_value="us-east-1.aws",
        ), patch.object(
            SnowflakeAppManager,
            "_org_account_slug",
            return_value="myorg-myacct",
        ):
            mock_ctx.return_value.connection = conn
            assert (
                mgr._per_account_app_hostname()  # noqa: SLF001
                == "myorg-myacct.us-east-1.aws.snowflake.app"
            )

    def test_custom_dns_host_skips_commercial_app_domain(self, monkeypatch):
        monkeypatch.setenv("SNOWFLAKE_CLI_AIR_GAPPED", "true")
        monkeypatch.delenv("SNOWFLAKE_CLI_PER_ACCOUNT_APP_DOMAIN", raising=False)
        mgr = self._manager()
        conn = Mock(host="xy12345.us-east-1.aws.custom.tld")
        with patch(
            "snowflake.cli._plugins.apps.manager.get_cli_context"
        ) as mock_ctx, patch.object(
            SnowflakeAppManager,
            "_account_infra",
            return_value="us-east-1.aws",
        ), patch.object(
            SnowflakeAppManager,
            "_org_account_slug",
            return_value="myorg-myacct",
        ):
            mock_ctx.return_value.connection = conn
            assert mgr._per_account_app_hostname() is None  # noqa: SLF001

    def test_per_account_app_domain_from_env(self, monkeypatch):
        monkeypatch.setenv("SNOWFLAKE_CLI_PER_ACCOUNT_APP_DOMAIN", "apps.custom.tld")
        mgr = self._manager()
        with patch.object(
            SnowflakeAppManager,
            "_account_infra",
            return_value="us-east-1.aws",
        ), patch.object(
            SnowflakeAppManager,
            "_org_account_slug",
            return_value="myorg-myacct",
        ):
            assert (
                mgr._per_account_app_hostname()  # noqa: SLF001
                == "myorg-myacct.us-east-1.aws.apps.custom.tld"
            )

    def test_none_when_infra_cannot_be_derived(self):
        mgr = self._manager()
        with patch.object(SnowflakeAppManager, "_account_infra", return_value=None):
            assert mgr._per_account_app_hostname() is None  # noqa: SLF001

    def test_none_when_org_account_unavailable(self):
        mgr = self._manager()
        with patch.object(
            SnowflakeAppManager,
            "_account_infra",
            return_value="qa6.us-west-2.aws",
        ), patch.object(SnowflakeAppManager, "_org_account_slug", return_value=None):
            assert mgr._per_account_app_hostname() is None  # noqa: SLF001


class TestPerAccountCertStatusProbe:
    """Tests for the manager's client-side TLS probe status mapping."""

    _BASE = "sfengineering-gbloom.qa6.us-west-2.aws.snowflake.app"

    def _manager(self):
        return SnowflakeAppManager.__new__(SnowflakeAppManager)

    def test_probe_host_none_when_app_host_cannot_be_derived(self):
        mgr = self._manager()
        with patch.object(
            SnowflakeAppManager, "_per_account_app_hostname", return_value=None
        ):
            assert mgr.per_account_cert_probe_host() is None

    def test_probe_host_is_synthetic_label_under_app_host(self):
        mgr = self._manager()
        with patch.object(
            SnowflakeAppManager, "_per_account_app_hostname", return_value=self._BASE
        ):
            assert (
                mgr.per_account_cert_probe_host() == f"{CERT_PROBE_LABEL}.{self._BASE}"
            )

    def test_provisioned_on_successful_handshake_sets_sni_and_timeout(self):
        # Bare mocks would pass even for a stubbed-out probe; assert the two
        # things that make the probe correct — SNI set to the probe host and the
        # bounded timeout — actually reach the socket/TLS calls.
        mgr = self._manager()
        ctx = MagicMock()
        captured = {}

        def _fake_create_connection(addr, timeout=None):
            captured["addr"] = addr
            captured["timeout"] = timeout
            return MagicMock()

        with patch(
            "snowflake.cli._plugins.apps.manager.socket.create_connection",
            side_effect=_fake_create_connection,
        ), patch(
            "snowflake.cli._plugins.apps.manager.ssl.create_default_context",
            return_value=ctx,
        ):
            status = mgr.per_account_cert_status_for_host(self._BASE)
        assert status is PerAccountCertStatus.PROVISIONED
        assert captured["addr"] == (self._BASE, 443)
        assert captured["timeout"] == CERT_PROBE_TIMEOUT_SECONDS
        assert ctx.wrap_socket.call_args.kwargs["server_hostname"] == self._BASE
        import ssl as _ssl

        assert ctx.minimum_version == _ssl.TLSVersion.TLSv1_3

    @pytest.mark.parametrize("verify_code", [62, 10])
    def test_not_provisioned_on_hostname_or_expired_verify_codes(self, verify_code):
        import ssl as _ssl

        mgr = self._manager()
        ctx = Mock()
        err = _ssl.SSLCertVerificationError("verification failed")
        err.verify_code = verify_code
        ctx.wrap_socket.side_effect = err
        with patch(
            "snowflake.cli._plugins.apps.manager.socket.create_connection"
        ), patch(
            "snowflake.cli._plugins.apps.manager.ssl.create_default_context",
            return_value=ctx,
        ):
            assert (
                mgr.per_account_cert_status_for_host(self._BASE)
                is PerAccountCertStatus.NOT_PROVISIONED
            )

    @pytest.mark.parametrize("verify_code", [18, 19, 20, 21])
    def test_unknown_on_trust_chain_verify_codes(self, verify_code):
        # A trust-chain failure (self-signed, custom CA, TLS-intercepting proxy)
        # says nothing about the per-account cert — it must not block the deploy.
        import ssl as _ssl

        mgr = self._manager()
        ctx = Mock()
        err = _ssl.SSLCertVerificationError("untrusted issuer")
        err.verify_code = verify_code
        ctx.wrap_socket.side_effect = err
        with patch(
            "snowflake.cli._plugins.apps.manager.socket.create_connection"
        ), patch(
            "snowflake.cli._plugins.apps.manager.ssl.create_default_context",
            return_value=ctx,
        ):
            assert (
                mgr.per_account_cert_status_for_host(self._BASE)
                is PerAccountCertStatus.UNKNOWN
            )

    def test_unknown_on_network_error(self):
        mgr = self._manager()
        with patch(
            "snowflake.cli._plugins.apps.manager.socket.create_connection",
            side_effect=OSError("dns failure"),
        ):
            assert (
                mgr.per_account_cert_status_for_host(self._BASE)
                is PerAccountCertStatus.UNKNOWN
            )

    def test_status_for_host_unknown_for_non_per_account_host(self):
        # An SPCS app on snowflakecomputing.app is not a per-account host; the
        # probe must never attribute its TLS state to a per-account cert.
        mgr = self._manager()
        with patch(
            "snowflake.cli._plugins.apps.manager.socket.create_connection"
        ) as mock_conn:
            status = mgr.per_account_cert_status_for_host(
                "myapp.snowflakecomputing.app"
            )
        assert status is PerAccountCertStatus.UNKNOWN
        mock_conn.assert_not_called()

    def test_status_for_url_probes_url_host_directly(self):
        mgr = self._manager()
        captured = {}

        def _fake_create_connection(addr, timeout=None):
            captured["host"] = addr[0]
            return MagicMock()

        with patch(
            "snowflake.cli._plugins.apps.manager.socket.create_connection",
            side_effect=_fake_create_connection,
        ), patch("snowflake.cli._plugins.apps.manager.ssl.create_default_context"):
            status = mgr.per_account_cert_status_for_url(f"https://myapp.{self._BASE}")
        assert status is PerAccountCertStatus.PROVISIONED
        assert captured["host"] == f"myapp.{self._BASE}"

    def test_status_for_url_unknown_when_no_host(self):
        mgr = self._manager()
        assert mgr.per_account_cert_status_for_url("") is PerAccountCertStatus.UNKNOWN


class TestLogServiceLogs:
    """Tests for ``_log_service_logs`` line-by-line emission."""

    def test_logs_all_lines(self):
        manager = Mock()
        manager.get_service_logs.return_value = "line1\nline2\nline3"
        fqn = FQN.from_string("DB.SCHEMA.MY_APP")

        with patch("snowflake.cli._plugins.apps.commands.log") as mock_log:
            _log_service_logs(manager, fqn)

        assert mock_log.info.call_count == 3
        mock_log.info.assert_any_call("line1")
        mock_log.info.assert_any_call("line2")
        mock_log.info.assert_any_call("line3")

    def test_empty_logs_print_nothing(self):
        manager = Mock()
        manager.get_service_logs.return_value = ""
        fqn = FQN.from_string("DB.SCHEMA.MY_APP")

        with patch("snowflake.cli._plugins.apps.commands.log") as mock_log:
            _log_service_logs(manager, fqn)
            mock_log.info.assert_not_called()

    def test_exception_is_swallowed(self):
        manager = Mock()
        manager.get_service_logs.side_effect = RuntimeError("connection lost")
        fqn = FQN.from_string("DB.SCHEMA.MY_APP")

        _log_service_logs(manager, fqn)  # should not raise


# ── _generate_app_yml tests ───────────────────────────────────────────


class TestGenerateAppYml:
    _BASE_RESOLVED = {
        "database": "TEST_DB",
        "schema": "SNOW_APPS",
        "warehouse": "TEST_WH",
        "build_eai": "MY_EAI",
    }

    def _parse(self, raw_yml):
        import yaml
        from snowflake.cli._plugins.apps.app_yml import AppYmlDefinition

        return AppYmlDefinition(**yaml.safe_load(raw_yml))

    def test_generates_v2_manifest_with_required_values(self):
        result = _generate_app_yml("my_app", self._BASE_RESOLVED, use_workspace=True)
        assert "version: 2" in result
        assert "name: MY_APP" in result
        assert "database: TEST_DB" in result
        assert "schema: SNOW_APPS" in result
        assert "query_warehouse: TEST_WH" in result
        assert "build_eai: MY_EAI" in result
        # No snowflake.yml scaffolding leaks into the flat app.yml manifest.
        assert "definition_version" not in result
        assert "entities:" not in result
        assert "type: snowflake-app" not in result

    def test_omits_code_storage(self):
        # Code storage is not baked into the manifest; the backend is chosen at
        # deploy time. The generated app.yml carries neither key, regardless of
        # the (now unused) use_workspace hint.
        for use_workspace in (True, False):
            result = _generate_app_yml(
                "my_app", self._BASE_RESOLVED, use_workspace=use_workspace
            )
            assert "code_workspace" not in result
            assert "code_stage" not in result

    def test_build_eai_omitted_when_missing(self):
        resolved = {**self._BASE_RESOLVED, "build_eai": None}
        result = _generate_app_yml("my_app", resolved, use_workspace=False)
        assert "build_eai" not in result
        assert "None" not in result

    def test_no_null_values_in_output(self):
        result = _generate_app_yml("my_app", self._BASE_RESOLVED, use_workspace=True)
        assert "null" not in result

    def test_omits_builder_phases(self):
        # The generated manifest is minimal: install/build/run are omitted and
        # default to Node conventions at deploy time.
        result = _generate_app_yml("my_app", self._BASE_RESOLVED, use_workspace=True)
        assert "install:" not in result
        assert "build:" not in result
        assert "run:" not in result

    def test_generated_manifest_parses_as_v2_definition_workspace(self):
        model = self._parse(
            _generate_app_yml("my_app", self._BASE_RESOLVED, use_workspace=True)
        )
        assert model.version == 2
        assert model.name == "MY_APP"
        assert model.database == "TEST_DB"
        assert model.schema_ == "SNOW_APPS"
        assert model.query_warehouse == "TEST_WH"
        assert model.build_eai == "MY_EAI"
        # Code storage is resolved at deploy time, not baked into the manifest.
        assert model.code_workspace is None
        assert model.code_stage is None
        assert not model.targets
        assert "node_modules" in model.ignore
        # install/build/run are omitted and fall back to the model defaults.
        assert model.run.command == ["npm", "start"]

    def test_generated_manifest_omits_code_storage_regardless_of_hint(self):
        model = self._parse(
            _generate_app_yml("my_app", self._BASE_RESOLVED, use_workspace=False)
        )
        assert model.code_stage is None
        assert model.code_workspace is None

    def test_quoted_identifiers_survive_parse(self):
        resolved = {
            "database": '"lower_db"',
            "schema": '"lower_schema"',
            "warehouse": '"lower_wh"',
            "build_eai": '"lower_eai"',
        }
        model = self._parse(_generate_app_yml("my_app", resolved, use_workspace=True))
        assert model.database == '"lower_db"'
        assert model.schema_ == '"lower_schema"'
        assert model.query_warehouse == '"lower_wh"'
        assert model.build_eai == '"lower_eai"'


# ── _yaml_str unit tests ──────────────────────────────────────────────


class TestYamlStr:
    def test_plain_value_unchanged(self):
        assert _yaml_str("MY_DB") == "MY_DB"

    def test_wraps_quoted_identifier_in_single_quotes(self):
        assert _yaml_str('"lower_db"') == "'\"lower_db\"'"

    def test_escapes_embedded_single_quote(self):
        # Snowflake double-quoted identifiers can contain single quotes.
        # YAML single-quoted strings escape ' by doubling it.
        assert _yaml_str('"lower\'s_db"') == "'\"lower''s_db\"'"

    def test_escaped_value_round_trips_through_yaml(self):
        import yaml

        v = '"lower\'s_db"'
        fragment = "key: " + _yaml_str(v)
        assert yaml.safe_load(fragment) == {"key": v}


# ── SnowflakeAppManager tests ─────────────────────────────────────────


class TestSnowflakeAppManagerQuerySpinner:
    def test_execute_query_wraps_query_with_spinner_when_interactive(self):
        manager = SnowflakeAppManager(interactive=True)
        with patch(
            "snowflake.cli._plugins.apps.manager.cli_console.spinner"
        ) as mock_spinner, patch(
            "snowflake.cli.api.sql_execution.BaseSqlExecutor.execute_query"
        ) as mock_super_execute:
            cursor = Mock()
            spinner = Mock()
            mock_super_execute.return_value = cursor
            mock_spinner.return_value.__enter__.return_value = spinner

            result = manager.execute_query("SELECT 1", cursor_class=DictCursor)

            assert result is cursor
            mock_spinner.assert_called_once_with()
            spinner.add_task.assert_called_once_with(
                description="",
                total=None,
            )
            mock_super_execute.assert_called_once_with(
                "SELECT 1", cursor_class=DictCursor
            )

    def test_execute_query_skips_spinner_when_non_interactive(self):
        manager = SnowflakeAppManager(interactive=False)
        with patch(
            "snowflake.cli._plugins.apps.manager.cli_console.spinner"
        ) as mock_spinner, patch(
            "snowflake.cli.api.sql_execution.BaseSqlExecutor.execute_query"
        ) as mock_super_execute:
            cursor = Mock()
            mock_super_execute.return_value = cursor

            result = manager.execute_query("SELECT 1", cursor_class=DictCursor)

            assert result is cursor
            mock_spinner.assert_not_called()
            mock_super_execute.assert_called_once_with(
                "SELECT 1", cursor_class=DictCursor
            )

    def test_execute_query_falls_back_to_tty_detection_when_unset(self):
        manager = SnowflakeAppManager()
        with patch(
            "snowflake.cli._plugins.apps.manager.is_tty_interactive",
            return_value=False,
        ), patch(
            "snowflake.cli._plugins.apps.manager.cli_console.spinner"
        ) as mock_spinner, patch(
            "snowflake.cli.api.sql_execution.BaseSqlExecutor.execute_query"
        ) as mock_super_execute:
            cursor = Mock()
            mock_super_execute.return_value = cursor

            result = manager.execute_query("SELECT 1", cursor_class=DictCursor)

            assert result is cursor
            mock_spinner.assert_not_called()
            mock_super_execute.assert_called_once_with(
                "SELECT 1", cursor_class=DictCursor
            )


class TestDatabaseExists:
    @patch(EXECUTE_QUERY)
    def test_returns_true_when_database_found(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {"name": "MY_DB"}
        mock_execute.return_value = cursor

        assert SnowflakeAppManager().database_exists("MY_DB") is True
        query = mock_execute.call_args[0][0]
        assert query == "SHOW DATABASES LIKE 'MY\\\\_DB'"

    @patch(EXECUTE_QUERY)
    def test_returns_false_when_database_not_found(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        assert SnowflakeAppManager().database_exists("NO_SUCH_DB") is False

    @patch(EXECUTE_QUERY)
    def test_escapes_database_name(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        SnowflakeAppManager().database_exists("BAD'DB")
        query = mock_execute.call_args[0][0]
        # Single quotes are escaped by doubling them (''), not by backslash prefix.
        assert "'BAD''DB'" in query
        assert "BAD\\'DB" not in query

    @patch(EXECUTE_QUERY)
    def test_escapes_like_wildcards_in_database_name(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        SnowflakeAppManager().database_exists("my_db")
        query = mock_execute.call_args[0][0]
        # ``_`` must not act as a single-character wildcard.
        assert query == "SHOW DATABASES LIKE 'MY\\\\_DB'"

    @patch(EXECUTE_QUERY)
    def test_matches_name_that_needs_quoting(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {"name": "my-db"}
        mock_execute.return_value = cursor

        assert SnowflakeAppManager().database_exists("my-db") is True
        assert mock_execute.call_args[0][0] == "SHOW DATABASES LIKE 'my-db'"

    @patch(EXECUTE_QUERY)
    def test_wraps_programming_error_in_cli_error(self, mock_execute):
        mock_execute.side_effect = ProgrammingError(
            msg="SQL compilation error", errno=2003
        )

        with pytest.raises(CliError, match="Could not check whether database 'MY_DB'"):
            SnowflakeAppManager().database_exists("MY_DB")

    @patch(EXECUTE_QUERY)
    def test_does_not_double_period_after_snowflake_message(self, mock_execute):
        mock_execute.side_effect = ProgrammingError(
            msg="Object does not exist, or operation cannot be performed.",
            errno=2043,
            sqlstate="02000",
        )

        with pytest.raises(CliError) as exc_info:
            SnowflakeAppManager().database_exists("MY_DB")
        assert "cannot be performed. Check the database name" in exc_info.value.message


class TestSchemaExists:
    @patch(EXECUTE_QUERY)
    def test_returns_true_when_schema_found(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {"name": "MY_SCHEMA"}
        mock_execute.return_value = cursor

        assert SnowflakeAppManager().schema_exists("MY_DB", "MY_SCHEMA") is True
        query = mock_execute.call_args[0][0]
        assert query == "SHOW SCHEMAS LIKE 'MY\\\\_SCHEMA' IN DATABASE MY_DB"

    @patch(EXECUTE_QUERY)
    def test_returns_false_when_schema_not_found(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        assert SnowflakeAppManager().schema_exists("MY_DB", "NO_SUCH") is False

    @patch(EXECUTE_QUERY)
    def test_quotes_database_name_that_needs_quoting(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {"name": "PUBLIC"}
        mock_execute.return_value = cursor

        assert SnowflakeAppManager().schema_exists("my-db", "PUBLIC") is True
        query = mock_execute.call_args[0][0]
        # ``IDENTIFIER('my-db')`` fails with 904 invalid identifier; the name
        # must be passed as a quoted identifier instead.
        assert query == "SHOW SCHEMAS LIKE 'PUBLIC' IN DATABASE \"my-db\""
        assert "IDENTIFIER(" not in query

    @patch(EXECUTE_QUERY)
    def test_keeps_valid_database_identifier_unquoted(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        SnowflakeAppManager().schema_exists("MY_DB", "MY_SCHEMA")
        assert (
            mock_execute.call_args[0][0]
            == "SHOW SCHEMAS LIKE 'MY\\\\_SCHEMA' IN DATABASE MY_DB"
        )

    @patch(EXECUTE_QUERY)
    def test_escapes_quotes_in_schema_and_database(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        SnowflakeAppManager().schema_exists('my"db', "BAD'SCHEMA")
        query = mock_execute.call_args[0][0]
        assert query == ("SHOW SCHEMAS LIKE 'BAD''SCHEMA' IN DATABASE \"my\"\"db\"")

    @patch(EXECUTE_QUERY)
    def test_wraps_programming_error_in_cli_error(self, mock_execute):
        mock_execute.side_effect = ProgrammingError(
            msg="invalid identifier", errno=904, sqlstate="42000"
        )

        with pytest.raises(CliError) as exc_info:
            SnowflakeAppManager().schema_exists("my-db", "PUBLIC")
        message = exc_info.value.message
        assert "my-db.PUBLIC" in message
        assert "invalid identifier" in message

    @patch(EXECUTE_QUERY)
    def test_does_not_double_period_after_snowflake_message(self, mock_execute):
        mock_execute.side_effect = ProgrammingError(
            msg="Object does not exist, or operation cannot be performed.",
            errno=2043,
            sqlstate="02000",
        )

        with pytest.raises(CliError) as exc_info:
            SnowflakeAppManager().schema_exists("MY-DB", "PUBLIC")
        assert (
            "cannot be performed. Check the database and schema names"
            in exc_info.value.message
        )


class TestCreateSchemaIfNotExists:
    @patch(EXECUTE_QUERY)
    def test_creates_schema(self, mock_execute):
        SnowflakeAppManager().create_schema_if_not_exists("MY_DB", "MY_SCHEMA")

        mock_execute.assert_called_once_with(
            "CREATE SCHEMA IF NOT EXISTS IDENTIFIER('MY_DB.MY_SCHEMA')"
        )

    @pytest.mark.parametrize(
        "database, expected_identifier",
        [
            ("my-db", "IDENTIFIER('\"my-db\".MY_APP')"),
            (
                "USER$first.last@domain.com",
                "IDENTIFIER('\"USER$first.last@domain.com\".MY_APP')",
            ),
        ],
    )
    @patch(EXECUTE_QUERY)
    def test_quotes_database_name_that_needs_quoting(
        self, mock_execute, database, expected_identifier
    ):
        SnowflakeAppManager().create_schema_if_not_exists(database, "MY_APP")

        mock_execute.assert_called_once_with(
            f"CREATE SCHEMA IF NOT EXISTS {expected_identifier}"
        )

    def test_continues_when_schema_exists_without_create_privilege(self):
        manager = SnowflakeAppManager()
        create_error = ProgrammingError("insufficient privileges")
        with patch.object(
            manager, "execute_query", side_effect=create_error
        ), patch.object(manager, "schema_exists", return_value=True):
            manager.create_schema_if_not_exists("MY_DB", "MY_SCHEMA")

    def test_raises_create_error_when_schema_is_missing(self):
        manager = SnowflakeAppManager()
        create_error = ProgrammingError("insufficient privileges")
        with patch.object(
            manager, "execute_query", side_effect=create_error
        ), patch.object(manager, "schema_exists", return_value=False), pytest.raises(
            ProgrammingError, match="insufficient privileges"
        ):
            manager.create_schema_if_not_exists("MY_DB", "MY_SCHEMA")

    def test_raises_create_error_when_schema_check_fails(self):
        manager = SnowflakeAppManager()
        create_error = ProgrammingError("insufficient privileges")
        with patch.object(
            manager,
            "execute_query",
            side_effect=[create_error, ProgrammingError("invalid identifier")],
        ), pytest.raises(ProgrammingError, match="insufficient privileges"):
            manager.create_schema_if_not_exists("MY_DB", "MY_SCHEMA")


class TestCurrentRole:
    @patch(EXECUTE_QUERY)
    def test_returns_role(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ("ENGINEER",)
        mock_execute.return_value = cursor

        assert SnowflakeAppManager().current_role() == "ENGINEER"
        assert mock_execute.call_args[0][0] == "SELECT CURRENT_ROLE()"

    @patch(EXECUTE_QUERY)
    def test_returns_none_when_unset(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = (None,)
        mock_execute.return_value = cursor

        assert SnowflakeAppManager().current_role() is None

    @patch(EXECUTE_QUERY, side_effect=ProgrammingError("boom"))
    def test_returns_none_on_error(self, mock_execute):
        assert SnowflakeAppManager().current_role() is None


class TestGetMissingPrivileges:
    """Legacy fallback flow: ``EXPLAIN_PRIVILEGES`` probing used only when
    ``SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS()`` is unavailable."""

    @patch(EXECUTE_QUERY)
    def test_authorized_returns_empty(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ('{"authorized": true}',)
        mock_execute.return_value = cursor

        result = SnowflakeAppManager().get_missing_privileges(
            "CREATE STAGE APPS.PUBLIC.x", "ENGINEER"
        )
        assert result == []
        query = mock_execute.call_args[0][0]
        assert "CALL EXPLAIN_PRIVILEGES(" in query
        assert "statement => 'CREATE STAGE APPS.PUBLIC.x'" in query
        assert "missing_only => true" in query
        assert "for_role => 'ENGINEER'" in query

    @patch(EXECUTE_QUERY)
    def test_returns_flattened_missing_nodes(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = (
            '{"allOf": [{"privilege": "USAGE", "objectType": "DATABASE", '
            '"objectName": "APPS"}]}',
        )
        mock_execute.return_value = cursor

        result = SnowflakeAppManager().get_missing_privileges(
            "CREATE STAGE APPS.PUBLIC.x", "ENGINEER"
        )
        assert result == [
            {"privilege": "USAGE", "objectType": "DATABASE", "objectName": "APPS"}
        ]

    @patch(EXECUTE_QUERY)
    def test_omits_for_role_when_role_is_none(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ('{"authorized": true}',)
        mock_execute.return_value = cursor

        SnowflakeAppManager().get_missing_privileges("CREATE STAGE APPS.PUBLIC.x")
        query = mock_execute.call_args[0][0]
        assert "for_role" not in query

    @patch(EXECUTE_QUERY)
    def test_escapes_statement(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ('{"authorized": true}',)
        mock_execute.return_value = cursor

        SnowflakeAppManager().get_missing_privileges(
            'CREATE STAGE "USER$x".PUBLIC.y', "ENGINEER"
        )
        query = mock_execute.call_args[0][0]
        # Quoted personal-database identifiers survive inside the SQL literal.
        assert '"USER$x".PUBLIC.y' in query

    @patch(EXECUTE_QUERY)
    def test_empty_response_returns_empty(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        assert (
            SnowflakeAppManager().get_missing_privileges("CREATE STAGE A.B.C", "R")
            == []
        )


class TestRoleCanCreateWorkspace:
    """``role_can_create_workspace`` decides the setup-time workspace-vs-stage
    backend for regular databases by probing CREATE WORKSPACE privileges."""

    def test_authorized_returns_true(self):
        mgr = SnowflakeAppManager()
        with patch.object(mgr, "current_role", return_value="R"), patch.object(
            mgr, "get_missing_privileges", return_value=[]
        ) as mock_missing:
            assert mgr.role_can_create_workspace("DB", "SCHEMA") is True
        statement, role = mock_missing.call_args.args
        assert statement.startswith("CREATE WORKSPACE ")
        assert "DB.SCHEMA." in statement
        assert role == "R"

    def test_missing_privileges_returns_false(self):
        mgr = SnowflakeAppManager()
        missing = [
            {
                "privilege": "CREATE WORKSPACE",
                "objectType": "SCHEMA",
                "objectName": "DB.SCHEMA",
            }
        ]
        with patch.object(mgr, "current_role", return_value="R"), patch.object(
            mgr, "get_missing_privileges", return_value=missing
        ):
            assert mgr.role_can_create_workspace("DB", "SCHEMA") is False

    def test_probe_error_keeps_workspace_default(self):
        """An inconclusive probe (EXPLAIN_PRIVILEGES cannot analyze CREATE
        WORKSPACE) keeps the workspace default — deploy still falls back to a
        stage at runtime if the workspace is unusable."""
        mgr = SnowflakeAppManager()
        with patch.object(mgr, "current_role", return_value="R"), patch.object(
            mgr,
            "get_missing_privileges",
            side_effect=ProgrammingError("cannot analyze CREATE WORKSPACE"),
        ):
            assert mgr.role_can_create_workspace("DB", "SCHEMA") is True


class TestAppFqn:
    """``app_fqn`` is the apps-plugin FQN factory: it routes each component
    through :func:`to_identifier` so the resulting FQN's ``identifier`` /
    ``sql_identifier`` / ``prefix`` produce valid SQL even for personal
    databases (``USER$first.last@domain.com``) and other components with
    characters illegal in unquoted Snowflake identifiers.

    The shared :class:`FQN` API is intentionally untouched, so the apps
    plugin opts in by constructing FQNs through this factory at the
    handful of entry points where database / schema / name strings cross
    into apps code.
    """

    @pytest.mark.parametrize(
        "database, schema, name, expected_identifier",
        [
            # No-regression: plain unquoted names pass through unchanged.
            ("DB", "SCHEMA", "OBJ", "DB.SCHEMA.OBJ"),
            ("USER$ADMIN", "APPS", "MY_APP", "USER$ADMIN.APPS.MY_APP"),
            # Personal databases — dotted + ``@``.
            (
                "USER$GUY.BLOOM@SNOWFLAKE.COM",
                "APPS",
                "MY_APP",
                '"USER$GUY.BLOOM@SNOWFLAKE.COM".APPS.MY_APP',
            ),
            (
                "USER$guy.bloom@snowflake.com",
                "APPS",
                "MY_APP",
                '"USER$guy.bloom@snowflake.com".APPS.MY_APP',
            ),
            # Dotted schema and dotted name should also be quoted.
            ("DB", "dotted.schema", "MY_APP", 'DB."dotted.schema".MY_APP'),
            ("DB", "APPS", "dotted.name", 'DB.APPS."dotted.name"'),
            # Already-quoted components are passed through unchanged.
            ('"already.quoted"', "APPS", "MY_APP", '"already.quoted".APPS.MY_APP'),
            # Optional database / schema.
            (None, "SCHEMA", "MY_APP", "SCHEMA.MY_APP"),
            (None, None, "MY_APP", "MY_APP"),
        ],
    )
    def test_identifier(self, database, schema, name, expected_identifier):
        fqn = app_fqn(database=database, schema=schema, name=name)
        assert fqn.identifier == expected_identifier

    def test_sql_identifier_quotes_personal_database(self):
        fqn = app_fqn(
            database="USER$GUY.BLOOM@SNOWFLAKE.COM",
            schema="APPS",
            name="SNOWFLAKE_APPS",
        )
        assert fqn.sql_identifier == (
            "IDENTIFIER('\"USER$GUY.BLOOM@SNOWFLAKE.COM\".APPS.SNOWFLAKE_APPS')"
        )

    def test_sql_identifier_no_regression_for_simple_names(self):
        fqn = app_fqn(database="DB", schema="SCHEMA", name="OBJ")
        assert fqn.sql_identifier == "IDENTIFIER('DB.SCHEMA.OBJ')"

    def test_prefix_quotes_personal_database(self):
        fqn = app_fqn(
            database="USER$guy.bloom@snowflake.com",
            schema="APPS",
            name="X",
        )
        assert fqn.prefix == '"USER$guy.bloom@snowflake.com".APPS'


class TestSnowflakeAppManager:
    @patch(EXECUTE_QUERY)
    def test_get_personal_database_preserves_case(self, mock_execute):
        """Snowflake users created as quoted identifiers (e.g.
        ``"first.last@domain.com"``) keep their original case, and so do
        their personal databases (``USER$first.last@domain.com``). Because
        :func:`app_fqn` later wraps the database in a *case-sensitive*
        quoted identifier, ``get_personal_database`` must return the
        value from ``CURRENT_USER()`` verbatim — folding it to upper case
        would silently target a non-existent database for these users.
        """
        cursor = Mock()
        cursor.fetchone.return_value = ("USER$guy.bloom@snowflake.com",)
        mock_execute.return_value = cursor

        assert (
            SnowflakeAppManager().get_personal_database()
            == "USER$guy.bloom@snowflake.com"
        )

    @patch(EXECUTE_QUERY)
    def test_get_personal_database_returns_uppercase_users_unchanged(
        self, mock_execute
    ):
        """Unquoted Snowflake usernames are folded to upper case at
        creation, so ``CURRENT_USER()`` already returns them in upper
        case. Verify the normal path still works after dropping the
        defensive ``.upper()`` call.
        """
        cursor = Mock()
        cursor.fetchone.return_value = ("USER$ADMIN",)
        mock_execute.return_value = cursor

        assert SnowflakeAppManager().get_personal_database() == "USER$ADMIN"

    @patch(EXECUTE_QUERY)
    def test_get_personal_database_returns_none_when_user_missing(self, mock_execute):
        """``CURRENT_USER()`` returns an empty string in unauthenticated
        contexts, producing a bare ``USER$`` which is not a real database.
        """
        cursor = Mock()
        cursor.fetchone.return_value = ("USER$",)
        mock_execute.return_value = cursor

        assert SnowflakeAppManager().get_personal_database() is None

    @pytest.mark.parametrize(
        "database, expected",
        [
            ("USER$ADMIN", True),
            ("user$admin", True),  # prefix match is case-insensitive
            ("USER$guy.bloom@snowflake.com", True),
            ('"USER$guy.bloom@snowflake.com"', True),  # quoted identifier
            ('"USER$first.last@x.com"', True),
            ("TEST_DB", False),
            ("MY_USER_DB", False),  # USER$ prefix only, not substring
            ("DB$USER", False),
            ("", False),
            (None, False),
        ],
    )
    def test_is_personal_database(self, database, expected):
        """Personal databases are named ``USER$<user>`` and must be detected
        regardless of identifier quoting so the deploy flow routes them to a
        workspace (stages are unsupported in personal databases)."""
        assert is_personal_database(database) is expected

    @patch(EXECUTE_QUERY)
    def test_create_stage(self, mock_execute):
        fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().create_stage(fqn)
        mock_execute.assert_called_once_with(
            "CREATE STAGE IF NOT EXISTS IDENTIFIER('DB.SCHEMA.STAGE') ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
        )

    @patch(EXECUTE_QUERY)
    def test_create_stage_custom_encryption(self, mock_execute):
        fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().create_stage(fqn, "SNOWFLAKE_FULL")
        mock_execute.assert_called_once_with(
            "CREATE STAGE IF NOT EXISTS IDENTIFIER('DB.SCHEMA.STAGE') ENCRYPTION = (TYPE = 'SNOWFLAKE_FULL')"
        )

    @patch(EXECUTE_QUERY)
    def test_create_stage_escapes_the_encryption_type(self, mock_execute):
        """The encryption type comes from the project definition, so a quote in
        it must not be able to close the literal and append SQL."""
        fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().create_stage(fqn, "SNOWFLAKE_SSE'); DROP STAGE X --")
        mock_execute.assert_called_once_with(
            "CREATE STAGE IF NOT EXISTS IDENTIFIER('DB.SCHEMA.STAGE') "
            "ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE''); DROP STAGE X --')"
        )

    @patch(EXECUTE_QUERY)
    def test_drop_stage_if_exists(self, mock_execute):
        fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().drop_stage_if_exists(fqn)
        mock_execute.assert_called_once_with(
            "DROP STAGE IF EXISTS IDENTIFIER('DB.SCHEMA.STAGE')"
        )

    @patch(EXECUTE_QUERY)
    def test_remove_stage_contents(self, mock_execute):
        fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().remove_stage_contents(fqn)
        mock_execute.assert_called_once_with("REMOVE @DB.SCHEMA.STAGE/")

    @patch(EXECUTE_QUERY)
    def test_remove_stage_contents_quotes_an_unusual_stage_name(self, mock_execute):
        """The stage name comes from the project definition, and REMOVE takes a
        path rather than an identifier, so a name needing quotes is sent as a
        quoted path instead of being pasted into the statement."""
        fqn = FQN(database="DB", schema="SCHEMA", name='"my stage"')
        SnowflakeAppManager().remove_stage_contents(fqn)
        mock_execute.assert_called_once_with("REMOVE '@DB.SCHEMA.\"my stage\"/'")

    @patch(EXECUTE_QUERY)
    def test_stage_exists_returns_true(self, mock_execute):
        mock_cursor = Mock()
        mock_cursor.__iter__ = Mock(return_value=iter([{"name": "STAGE"}]))
        mock_execute.return_value = mock_cursor
        fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        assert SnowflakeAppManager().stage_exists(fqn) is True
        query = mock_execute.call_args[0][0]
        assert "SHOW STAGES LIKE" in query
        assert "IN SCHEMA" in query
        assert "DB.SCHEMA" in query
        assert mock_execute.call_args.kwargs["cursor_class"] is DictCursor

    @patch(EXECUTE_QUERY)
    def test_stage_exists_returns_false(self, mock_execute):
        mock_cursor = Mock()
        mock_cursor.__iter__ = Mock(return_value=iter([]))
        mock_execute.return_value = mock_cursor
        fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        assert SnowflakeAppManager().stage_exists(fqn) is False
        query = mock_execute.call_args[0][0]
        assert "SHOW STAGES LIKE" in query
        assert "IN SCHEMA" in query

    @patch(EXECUTE_QUERY)
    def test_app_service_exists_returns_true(self, mock_execute):
        mock_cursor = Mock()
        mock_cursor.__iter__ = Mock(return_value=iter([{"name": "MY_APP"}]))
        mock_execute.return_value = mock_cursor
        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        assert SnowflakeAppManager().app_service_exists(fqn) is True
        mock_execute.assert_called_once_with(
            "SHOW APPLICATION SERVICES LIKE 'MY\\\\_APP' IN SCHEMA DB.SCHEMA",
            cursor_class=DictCursor,
        )

    @patch(EXECUTE_QUERY)
    def test_app_service_exists_returns_false_without_rows(self, mock_execute):
        mock_cursor = Mock()
        mock_cursor.__iter__ = Mock(return_value=iter([]))
        mock_execute.return_value = mock_cursor
        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        assert SnowflakeAppManager().app_service_exists(fqn) is False

    @patch(EXECUTE_QUERY)
    def test_app_service_exists_requires_an_exact_name(self, mock_execute):
        """``_`` is a LIKE wildcard, so only a row with the exact name counts."""
        mock_cursor = Mock()
        mock_cursor.__iter__ = Mock(return_value=iter([{"name": "MYXAPP"}]))
        mock_execute.return_value = mock_cursor
        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        assert SnowflakeAppManager().app_service_exists(fqn) is False

    @patch(EXECUTE_QUERY)
    def test_app_service_exists_quotes_a_personal_database(self, mock_execute):
        mock_cursor = Mock()
        mock_cursor.__iter__ = Mock(return_value=iter([]))
        mock_execute.return_value = mock_cursor
        fqn = app_fqn(
            database="USER$first.last@example.com", schema="PUBLIC", name="MY_APP"
        )
        SnowflakeAppManager().app_service_exists(fqn)
        query = mock_execute.call_args[0][0]
        assert query.endswith('IN SCHEMA "USER$first.last@example.com".PUBLIC')

    @patch(EXECUTE_QUERY)
    def test_create_workspace_ensures_live_version(self, mock_execute):
        fqn = FQN(database="DB", schema="SCHEMA", name="WORKSPACE")
        SnowflakeAppManager().create_workspace(fqn)
        assert [c[0][0] for c in mock_execute.call_args_list] == [
            "CREATE WORKSPACE IF NOT EXISTS IDENTIFIER('DB.SCHEMA.WORKSPACE')",
            (
                "ALTER WORKSPACE IDENTIFIER('DB.SCHEMA.WORKSPACE') "
                "ADD LIVE VERSION FROM LAST"
            ),
        ]

    @patch(EXECUTE_QUERY)
    def test_ensure_workspace_live_version(self, mock_execute):
        fqn = FQN(database="DB", schema="SCHEMA", name="WORKSPACE")
        SnowflakeAppManager().ensure_workspace_live_version(fqn)
        mock_execute.assert_called_once_with(
            "ALTER WORKSPACE IDENTIFIER('DB.SCHEMA.WORKSPACE') "
            "ADD LIVE VERSION FROM LAST"
        )

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(
                ProgrammingError("There is already a live version", errno=99106),
                id="99106-errno",
            ),
            pytest.param(
                ProgrammingError("099106 (42710): There is already a live version"),
                id="99106-text-only",
            ),
            pytest.param(
                ProgrammingError("Object already exists", errno=3041),
                id="3041-errno",
            ),
            pytest.param(
                ProgrammingError("003041 (42710): Object already exists"),
                id="3041-text-only",
            ),
        ],
    )
    @patch(EXECUTE_QUERY)
    def test_ensure_workspace_live_version_ignores_duplicate_live_version_error(
        self, mock_execute, error
    ):
        """Every deploy after the first hits a workspace that already has a live
        version, and the server reports that as either 99106 or 3041. Both mean
        there is nothing to do."""
        fqn = FQN(database="DB", schema="SCHEMA", name="WORKSPACE")
        mock_execute.side_effect = error
        SnowflakeAppManager().ensure_workspace_live_version(fqn)

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(ProgrammingError("some other error"), id="no-errno"),
            pytest.param(
                ProgrammingError("Insufficient privileges", errno=3001),
                id="privileges",
            ),
            pytest.param(
                ProgrammingError("Workspace does not exist", errno=2003), id="missing"
            ),
            pytest.param(
                # 42710 alone is not enough: the code has to match too.
                ProgrammingError("002002 (42710): Object already exists"),
                id="other-already-exists",
            ),
        ],
    )
    @patch(EXECUTE_QUERY)
    def test_ensure_workspace_live_version_raises_unexpected_programming_error(
        self, mock_execute, error
    ):
        fqn = FQN(database="DB", schema="SCHEMA", name="WORKSPACE")
        mock_execute.side_effect = error
        with pytest.raises(ProgrammingError):
            SnowflakeAppManager().ensure_workspace_live_version(fqn)

    @patch(EXECUTE_QUERY)
    def test_upload_to_workspace_builds_native_file_uri(self, mock_execute, tmp_path):
        """The PUT source must come from the native local path via
        ``_local_path_to_file_uri`` and be embedded without an extra layer of
        quoting. Using ``Path.as_posix()`` here produced ``file://C:/...`` on
        Windows, which the connector rejects with error 253006."""
        from snowflake.cli._plugins.apps.manager import _local_path_to_file_uri

        (tmp_path / "app.py").write_text("print('hi')")
        fqn = FQN(database="DB", schema="SCHEMA", name="WORKSPACE")

        results = list(
            SnowflakeAppManager().upload_to_workspace(
                local_root=tmp_path,
                workspace_fqn=fqn,
                target_subdirectory="MY_APP",
                overwrite=True,
            )
        )

        assert [r["source"] for r in results] == ["app.py"]
        expected_uri = _local_path_to_file_uri(str((tmp_path / "app.py").resolve()))
        put_query = mock_execute.call_args_list[0][0][0]
        assert put_query == (
            f"PUT {expected_uri} "
            f"'snow://workspace/DB.SCHEMA.WORKSPACE/versions/live/MY_APP/' "
            f"auto_compress=false overwrite=true"
        )
        # The helper output is embedded directly, never re-wrapped in another
        # string literal (which would yield an invalid ``PUT ''file://...''``).
        assert "''file://" not in put_query

    @patch(EXECUTE_QUERY)
    def test_upload_to_stage_builds_per_file_puts(self, mock_execute, tmp_path):
        """``upload_to_stage`` PUTs each file individually, preserving the
        relative directory structure, and never via a ``PUT <dir>/*`` glob.

        The glob form also matches subdirectories, which the connector rejects
        with error 253006 (``Not a file but a directory``); uploading
        file-by-file avoids that entire failure mode."""
        from snowflake.cli._plugins.apps.manager import _local_path_to_file_uri

        (tmp_path / "main.py").write_text("print('hi')")
        (tmp_path / "nested").mkdir()
        (tmp_path / "nested" / "util.py").write_text("X = 1")
        fqn = FQN(database="DB", schema="SCHEMA", name="MY_STAGE")

        results = list(
            SnowflakeAppManager().upload_to_stage(
                local_root=tmp_path,
                stage_fqn=fqn,
                overwrite=True,
            )
        )

        assert sorted(r["source"] for r in results) == [
            "main.py",
            os.path.join("nested", "util.py"),
        ]

        put_queries = [call[0][0] for call in mock_execute.call_args_list]
        # One PUT per file, never a directory glob (the 253006 trigger).
        assert len(put_queries) == 2
        for query in put_queries:
            assert query.startswith("PUT ")
            assert "/*" not in query

        main_uri = _local_path_to_file_uri(str((tmp_path / "main.py").resolve()))
        nested_uri = _local_path_to_file_uri(
            str((tmp_path / "nested" / "util.py").resolve())
        )
        assert (
            f"PUT {main_uri} @DB.SCHEMA.MY_STAGE " f"auto_compress=false overwrite=true"
        ) in put_queries
        assert (
            f"PUT {nested_uri} @DB.SCHEMA.MY_STAGE/nested "
            f"auto_compress=false overwrite=true"
        ) in put_queries

    @patch(EXECUTE_QUERY)
    def test_upload_to_stage_does_not_mutate_local_bundle(self, mock_execute, tmp_path):
        """Uploading must not delete the local bundle (the recursive ``PUT``
        helper removed directories in place as it walked the tree)."""
        (tmp_path / "pkg").mkdir()
        (tmp_path / "pkg" / "mod.py").write_text("Y = 2")
        (tmp_path / "top.py").write_text("Z = 3")
        fqn = FQN(database="DB", schema="SCHEMA", name="MY_STAGE")

        list(SnowflakeAppManager().upload_to_stage(local_root=tmp_path, stage_fqn=fqn))

        assert (tmp_path / "pkg" / "mod.py").is_file()
        assert (tmp_path / "top.py").is_file()

    @pytest.mark.parametrize("upload", ["stage", "workspace"])
    @patch(EXECUTE_QUERY)
    def test_upload_escapes_glob_metacharacter_paths(
        self, mock_execute, upload, tmp_path
    ):
        """Files under glob-metacharacter directories (e.g. a Next.js ``[id]``
        dynamic route) must be PUT with an escaped path.

        The connector expands every PUT source through ``glob.glob``; an
        unescaped ``[id]`` is read as a character class that matches nothing
        (connector error 253006, ``File doesn't exist``) instead of the literal
        file. This guards both upload paths against that regression."""
        import glob as globmod

        nested = tmp_path / "app" / "[id]"
        nested.mkdir(parents=True)
        (nested / "page.tsx").write_text("x")
        fqn = FQN(database="DB", schema="SCHEMA", name="THING")

        if upload == "stage":
            list(
                SnowflakeAppManager().upload_to_stage(
                    local_root=tmp_path, stage_fqn=fqn
                )
            )
        else:
            list(
                SnowflakeAppManager().upload_to_workspace(
                    local_root=tmp_path,
                    workspace_fqn=fqn,
                    target_subdirectory="MY_APP",
                )
            )

        put_query = mock_execute.call_args_list[0][0][0]
        assert put_query.startswith("PUT ")
        # The literal bracket must be escaped in the emitted PUT...
        assert "[[]id]" in put_query
        # ...and the connector's glob expansion of the source must resolve to
        # exactly the real file (not empty, and not a directory).
        source = put_query[len("PUT ") :].split(" ", 1)[0]
        assert source.startswith("file://")
        local = source[len("file://") :]
        assert globmod.glob(local) == [str((nested / "page.tsx").resolve())]

    @pytest.mark.parametrize("upload", ["stage", "workspace"])
    @patch(EXECUTE_QUERY)
    def test_uploads_run_up_to_max_parallel(self, mock_execute, upload, tmp_path):
        """Files are PUT concurrently, up to ``MAX_PARALLEL_UPLOADS`` at once.

        Each worker records the live concurrency; the peak must reach the
        configured limit (proving real parallelism) and never exceed it
        (proving the cap holds) even with more files than the limit."""
        import threading

        from snowflake.cli._plugins.apps.manager import MAX_PARALLEL_UPLOADS

        # More files than the parallel limit, so the cap is actually exercised.
        num_files = MAX_PARALLEL_UPLOADS + 3
        for i in range(num_files):
            (tmp_path / f"f{i}.py").write_text(str(i))
        fqn = FQN(database="DB", schema="SCHEMA", name="THING")

        lock = threading.Lock()
        state = {"current": 0, "peak": 0}
        # Released once the parallel limit is reached, so the peak reflects true
        # concurrency rather than scheduling luck. A sequential implementation
        # would never set the event and trip the (failure-only) wait timeout.
        limit_reached = threading.Event()

        def fake_execute(query, **kwargs):
            with lock:
                state["current"] += 1
                state["peak"] = max(state["peak"], state["current"])
                if state["current"] >= MAX_PARALLEL_UPLOADS:
                    limit_reached.set()
            limit_reached.wait(timeout=5)
            with lock:
                state["current"] -= 1
            return Mock()

        mock_execute.side_effect = fake_execute

        if upload == "stage":
            results = list(
                SnowflakeAppManager().upload_to_stage(
                    local_root=tmp_path, stage_fqn=fqn
                )
            )
        else:
            results = list(
                SnowflakeAppManager().upload_to_workspace(
                    local_root=tmp_path, workspace_fqn=fqn, target_subdirectory="MY_APP"
                )
            )

        assert len(results) == num_files
        assert mock_execute.call_count == num_files
        assert state["peak"] == MAX_PARALLEL_UPLOADS

    @patch("snowflake.cli.api.sql_execution.BaseSqlExecutor.execute_query")
    @patch(MANAGER_CLI_CONSOLE)
    def test_parallel_uploads_suppress_per_query_spinner(
        self, mock_console, mock_base_execute, tmp_path
    ):
        """Concurrent PUTs must not each open a per-query spinner (Rich allows
        only one live display at a time), and the spinner is restored for
        queries issued after the upload batch completes."""
        for i in range(3):
            (tmp_path / f"f{i}.py").write_text(str(i))
        fqn = FQN(database="DB", schema="SCHEMA", name="MY_STAGE")

        manager = SnowflakeAppManager(interactive=True)
        list(manager.upload_to_stage(local_root=tmp_path, stage_fqn=fqn))

        # No spinner was opened for any of the concurrent PUTs.
        mock_console.spinner.assert_not_called()

        # Suppression is scoped to the batch: a later query opens the spinner.
        manager.execute_query("SELECT 1")
        mock_console.spinner.assert_called_once_with()

    @patch(EXECUTE_QUERY)
    def test_uploads_propagate_cli_context_to_workers(self, mock_execute, tmp_path):
        """Each PUT must run inside the caller's context so the CLI context —
        which resolves the shared connection — is reachable from the worker
        thread. A bare ``ThreadPoolExecutor`` thread starts with an empty
        context and would fail with 'There is no active click context'; the
        context is propagated via ``copy_context`` instead."""
        import contextvars

        # A ContextVar set on the main thread stands in for the CLI context;
        # workers must observe the main-thread value, not the empty default.
        sentinel = contextvars.ContextVar("apps_upload_test_sentinel", default=None)
        token = sentinel.set("main-thread-value")
        seen = []

        def fake_execute(query, **kwargs):
            seen.append(sentinel.get())
            return Mock()

        mock_execute.side_effect = fake_execute
        try:
            (tmp_path / "a.py").write_text("1")
            (tmp_path / "b.py").write_text("2")
            fqn = FQN(database="DB", schema="SCHEMA", name="MY_STAGE")
            list(
                SnowflakeAppManager().upload_to_stage(
                    local_root=tmp_path, stage_fqn=fqn
                )
            )
        finally:
            sentinel.reset(token)

        assert seen == ["main-thread-value", "main-thread-value"]

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    @patch(EXECUTE_QUERY)
    def test_upload_retries_a_transient_transfer_failure(
        self, mock_execute, mock_sleep, tmp_path
    ):
        """A failed transfer to cloud storage is retried and can then succeed.

        Errno 253003 is the connector's generic file-transfer failure — an HTTP
        error, a dropped connection, a TLS problem — and the upload had no
        retry at all, so one network blip failed the whole deploy."""
        (tmp_path / "a.py").write_text("1")
        fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        mock_execute.side_effect = [
            OperationalError("Failed to upload file", errno=253003),
            Mock(),
        ]

        results = list(
            SnowflakeAppManager().upload_to_stage(local_root=tmp_path, stage_fqn=fqn)
        )

        assert [r["source"] for r in results] == ["a.py"]
        assert mock_execute.call_count == 2
        mock_sleep.assert_called_once()

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    @patch(EXECUTE_QUERY)
    def test_upload_retry_budget_is_bounded(self, mock_execute, mock_sleep, tmp_path):
        """Retries stop at ``MAX_UPLOAD_ATTEMPTS`` and the error surfaces."""
        (tmp_path / "a.py").write_text("1")
        fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        mock_execute.side_effect = OperationalError(
            "Failed to upload file", errno=253003
        )

        with pytest.raises(OperationalError):
            list(
                SnowflakeAppManager().upload_to_stage(
                    local_root=tmp_path, stage_fqn=fqn
                )
            )

        assert mock_execute.call_count == MAX_UPLOAD_ATTEMPTS
        # No sleep after the final attempt.
        assert mock_sleep.call_count == MAX_UPLOAD_ATTEMPTS - 1
        for sleep_call in mock_sleep.call_args_list:
            assert 0 <= sleep_call.args[0] <= UPLOAD_RETRY_MAX_DELAY_SECONDS

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(
                ProgrammingError("Stage does not exist", errno=2003), id="missing"
            ),
            pytest.param(
                ProgrammingError("Insufficient privileges", errno=3001),
                id="privileges",
            ),
            pytest.param(
                ProgrammingError("SQL compilation error", errno=1003), id="compilation"
            ),
            pytest.param(
                OperationalError("Not a file but a directory", errno=253006),
                id="deterministic-transfer-error",
            ),
        ],
    )
    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    @patch(EXECUTE_QUERY)
    def test_upload_does_not_retry_a_deterministic_error(
        self, mock_execute, mock_sleep, error, tmp_path
    ):
        """The server rejected the statement itself, so a retry would only
        multiply the wait before the same failure."""
        (tmp_path / "a.py").write_text("1")
        fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        mock_execute.side_effect = error

        with pytest.raises(type(error)):
            list(
                SnowflakeAppManager().upload_to_stage(
                    local_root=tmp_path, stage_fqn=fqn
                )
            )

        assert mock_execute.call_count == 1
        mock_sleep.assert_not_called()

    def test_upload_retry_delay_grows_and_is_capped(self):
        """Exponential backoff with full jitter, bounded by the ceiling."""
        for attempt in range(1, 8):
            ceiling = min(
                UPLOAD_RETRY_MAX_DELAY_SECONDS,
                UPLOAD_RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1)),
            )
            delays = [_upload_retry_delay(attempt) for _ in range(50)]
            assert all(0 <= d <= ceiling for d in delays)
            # Full jitter, so the values must not all be identical.
            assert len(set(delays)) > 1

    @pytest.mark.parametrize("upload", ["stage", "workspace"])
    @patch(EXECUTE_QUERY)
    def test_upload_propagates_worker_error(self, mock_execute, upload, tmp_path):
        """A failed PUT in any worker surfaces to the caller."""
        for i in range(4):
            (tmp_path / f"f{i}.py").write_text(str(i))
        fqn = FQN(database="DB", schema="SCHEMA", name="THING")
        mock_execute.side_effect = ProgrammingError("upload failed")

        with pytest.raises(ProgrammingError):
            if upload == "stage":
                list(
                    SnowflakeAppManager().upload_to_stage(
                        local_root=tmp_path, stage_fqn=fqn
                    )
                )
            else:
                list(
                    SnowflakeAppManager().upload_to_workspace(
                        local_root=tmp_path,
                        workspace_fqn=fqn,
                        target_subdirectory="MY_APP",
                    )
                )

    @pytest.mark.parametrize("upload", ["stage", "workspace"])
    @patch(EXECUTE_QUERY)
    def test_upload_empty_bundle_yields_nothing(self, mock_execute, upload, tmp_path):
        """An empty bundle issues no PUTs and yields no results."""
        fqn = FQN(database="DB", schema="SCHEMA", name="THING")

        if upload == "stage":
            results = list(
                SnowflakeAppManager().upload_to_stage(
                    local_root=tmp_path, stage_fqn=fqn
                )
            )
        else:
            results = list(
                SnowflakeAppManager().upload_to_workspace(
                    local_root=tmp_path, workspace_fqn=fqn, target_subdirectory="MY_APP"
                )
            )

        assert results == []
        mock_execute.assert_not_called()

    @pytest.mark.parametrize(
        "native_path,expected_uri",
        [
            # Windows drive path keeps native backslashes; allowed unquoted so
            # returned bare. The previous as_posix() form ``file://C:/...`` was
            # the bug.
            ("C:\\Users\\dev\\bundle\\app.py", "file://C:\\Users\\dev\\bundle\\app.py"),
            # A space forces a quoted literal with doubled backslashes.
            (
                "C:\\My Apps\\bundle\\app.py",
                "'file://C:\\\\My Apps\\\\bundle\\\\app.py'",
            ),
            # POSIX absolute path yields the valid three-slash form.
            ("/home/dev/bundle/app.py", "file:///home/dev/bundle/app.py"),
            # Glob metacharacters (e.g. Next.js dynamic-route directories) are
            # escaped so the connector's glob.glob expansion matches the literal
            # path instead of treating ``[id]`` as a character class.
            ("/proj/app/[id]/page.tsx", "file:///proj/app/[[]id]/page.tsx"),
            (
                "/proj/app/[...slug]/route.ts",
                "file:///proj/app/[[]...slug]/route.ts",
            ),
            # Windows path with glob metacharacters: native backslashes are
            # preserved and the ``[`` is escaped. Exercises the Windows +
            # metacharacter interaction deterministically on every platform.
            ("C:\\app\\[id]\\page.tsx", "file://C:\\app\\[[]id]\\page.tsx"),
            # ...and the same when a space forces a quoted literal (backslashes
            # doubled, escaped bracket retained).
            ("C:\\My App\\[id]\\p.tsx", "'file://C:\\\\My App\\\\[[]id]\\\\p.tsx'"),
        ],
    )
    def test_local_path_to_file_uri(self, native_path, expected_uri):
        from snowflake.cli._plugins.apps.manager import _local_path_to_file_uri

        assert _local_path_to_file_uri(native_path) == expected_uri

    @staticmethod
    def _find_query(call_args_list, substr):
        for call in call_args_list:
            if substr in call[0][0]:
                return call[0][0]
        raise AssertionError(f"No query containing '{substr}' found")

    @patch(EXECUTE_QUERY)
    def test_build_app_artifact_repo_sanitizes_inputs(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ("Build job submitted: DB.SCHEMA.JOB",)
        mock_execute.return_value = cursor

        stage_fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().build_app_artifact_repo(
            stage_fqn=stage_fqn,
            artifact_repo_fqn="DB.SCHEMA.REPO",
            app_id="my_app",
            compute_pool="BUILD_POOL",
            database="DB",
            schema="SCHEMA",
            runtime_image="runtime:latest",
        )
        build_query = self._find_query(
            mock_execute.call_args_list, "SPCS_TEST_BUILD_APP_ARTIFACT_REPO"
        )
        assert "'DB.SCHEMA.REPO'" in build_query
        assert "'my_app'" in build_query
        assert "'BUILD_POOL'" in build_query

    @patch(EXECUTE_QUERY)
    def test_build_app_artifact_repo_defaults_project_type_to_empty_string(
        self, mock_execute
    ):
        cursor = Mock()
        cursor.fetchone.return_value = ("Build job submitted: DB.SCHEMA.JOB",)
        mock_execute.return_value = cursor

        stage_fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().build_app_artifact_repo(
            stage_fqn=stage_fqn,
            artifact_repo_fqn="DB.SCHEMA.REPO",
            app_id="my_app",
            compute_pool="BUILD_POOL",
            database="DB",
            schema="SCHEMA",
            runtime_image="runtime:latest",
        )
        build_query = self._find_query(
            mock_execute.call_args_list, "SPCS_TEST_BUILD_APP_ARTIFACT_REPO"
        )
        assert ", '', '{}')" in build_query
        assert "'nodejs'" not in build_query

    @patch(EXECUTE_QUERY)
    def test_build_app_artifact_repo_forwards_build_job_location(self, mock_execute):
        """``build_job_location`` is forwarded to the builder via the config
        JSON so the build job runs in the requested ``<database>.<schema>``
        instead of the caller's personal database."""
        cursor = Mock()
        cursor.fetchone.return_value = ("Build job submitted: DB.SCHEMA.JOB",)
        mock_execute.return_value = cursor

        stage_fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().build_app_artifact_repo(
            stage_fqn=stage_fqn,
            artifact_repo_fqn="DB.SCHEMA.REPO",
            app_id="my_app",
            database="DB",
            schema="SCHEMA",
            build_job_location="BUILD_DB.BUILD_SC",
        )
        build_query = self._find_query(
            mock_execute.call_args_list, "SPCS_TEST_BUILD_APP_ARTIFACT_REPO"
        )
        # The config blob is the trailing string-literal argument; the location
        # is carried inside it as JSON.
        assert '"build_job_location": "BUILD_DB.BUILD_SC"' in build_query

    @patch(EXECUTE_QUERY)
    def test_build_app_artifact_repo_omits_build_job_location_when_unset(
        self, mock_execute
    ):
        """With no ``build_job_location`` the config omits the key, leaving the
        builder's default (personal database) behaviour in place."""
        cursor = Mock()
        cursor.fetchone.return_value = ("Build job submitted: DB.SCHEMA.JOB",)
        mock_execute.return_value = cursor

        stage_fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().build_app_artifact_repo(
            stage_fqn=stage_fqn,
            artifact_repo_fqn="DB.SCHEMA.REPO",
            app_id="my_app",
            database="DB",
            schema="SCHEMA",
        )
        build_query = self._find_query(
            mock_execute.call_args_list, "SPCS_TEST_BUILD_APP_ARTIFACT_REPO"
        )
        assert "build_job_location" not in build_query

    @patch(EXECUTE_QUERY)
    def test_build_app_artifact_repo_escapes_single_quotes(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ("Build job submitted: DB.SCHEMA.JOB",)
        mock_execute.return_value = cursor

        stage_fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().build_app_artifact_repo(
            stage_fqn=stage_fqn,
            artifact_repo_fqn="DB.SCHEMA.REPO",
            app_id="app'injection",
            compute_pool="BUILD_POOL",
            database="DB",
            schema="SCHEMA",
            runtime_image="runtime:latest",
        )
        build_query = self._find_query(
            mock_execute.call_args_list, "SPCS_TEST_BUILD_APP_ARTIFACT_REPO"
        )
        # Single quotes are escaped by doubling (Snowflake's native escape mechanism);
        # the raw payload 'app\'injection' must not appear as a literal unescaped quote.
        assert "'app''injection'" in build_query
        assert "app'injection'," not in build_query
        assert "app'injection)" not in build_query

    def test_build_app_artifact_repo_requires_repo_and_app_id(self):
        stage_fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        mgr = SnowflakeAppManager()
        with pytest.raises(ValueError, match="artifact_repo_fqn"):
            mgr.build_app_artifact_repo(
                stage_fqn=stage_fqn,
                artifact_repo_fqn="",
                app_id="my_app",
                database="DB",
                schema="SCHEMA",
            )
        with pytest.raises(ValueError, match="app_id"):
            mgr.build_app_artifact_repo(
                stage_fqn=stage_fqn,
                artifact_repo_fqn="DB.SCHEMA.REPO",
                app_id="  ",
                database="DB",
                schema="SCHEMA",
            )

    @patch(EXECUTE_QUERY)
    def test_build_app_artifact_repo_restores_session(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.side_effect = [
            ("PREV_DB",),
            ("PREV_SCHEMA",),
            None,
            None,
            ("Build job submitted: DB.SCHEMA.JOB",),
            None,
            None,
        ]
        mock_execute.return_value = cursor

        stage_fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().build_app_artifact_repo(
            stage_fqn=stage_fqn,
            artifact_repo_fqn="DB.SCHEMA.REPO",
            app_id="my_app",
            compute_pool="BUILD_POOL",
            database="DB",
            schema="SCHEMA",
            runtime_image="runtime:latest",
        )
        queries = [c[0][0] for c in mock_execute.call_args_list]
        spcs_idx = next(i for i, q in enumerate(queries) if "SPCS_TEST_BUILD" in q)
        restore_db_idx = queries.index("USE DATABASE PREV_DB")
        restore_schema_idx = queries.index("USE SCHEMA PREV_SCHEMA")
        assert restore_db_idx > spcs_idx
        assert restore_schema_idx > restore_db_idx

    @patch(EXECUTE_QUERY)
    def test_use_database_and_schema_quotes_personal_database(self, mock_execute):
        """Personal databases like ``USER$guy.bloom@snowflake.com`` contain
        dots and ``@`` so the ``USE DATABASE`` / ``USE SCHEMA`` statements
        emitted by ``_use_database_and_schema`` must wrap them in double
        quotes. Without the quoting Snowflake parses the value as multiple
        identifier parts and fails with ``invalid identifier`` /
        ``syntax error``.
        """
        cursor = Mock()
        cursor.fetchone.side_effect = [
            (None,),  # CURRENT_DATABASE() — no previous session DB
            (None,),  # CURRENT_SCHEMA()
            None,  # USE DATABASE
            None,  # USE SCHEMA
            ("Build job submitted: DB.SCHEMA.JOB",),
        ]
        mock_execute.return_value = cursor

        stage_fqn = FQN(database="DB", schema="APPS", name="STAGE")
        SnowflakeAppManager().build_app_artifact_repo(
            stage_fqn=stage_fqn,
            artifact_repo_fqn='"USER$guy.bloom@snowflake.com".APPS.IMAGE_REPO',
            app_id="my_app",
            compute_pool="BUILD_POOL",
            database="USER$guy.bloom@snowflake.com",
            schema="APPS",
            runtime_image="runtime:latest",
        )
        queries = [c[0][0] for c in mock_execute.call_args_list]
        assert (
            'USE DATABASE "USER$guy.bloom@snowflake.com"' in queries
        ), f"Expected quoted USE DATABASE, got queries: {queries}"
        assert "USE SCHEMA APPS" in queries

    @patch(EXECUTE_QUERY)
    def test_use_database_and_schema_quotes_personal_database_on_restore(
        self, mock_execute
    ):
        """``CURRENT_DATABASE()`` / ``CURRENT_SCHEMA()`` return the raw
        (unquoted) identifier, so the restore-session ``USE DATABASE`` /
        ``USE SCHEMA`` must quote the previous values too — otherwise we
        crash *after* the build with the same parser error.
        """
        cursor = Mock()
        cursor.fetchone.side_effect = [
            ("USER$guy.bloom@snowflake.com",),  # CURRENT_DATABASE()
            ("dotted.schema",),  # CURRENT_SCHEMA()
            None,  # USE DATABASE
            None,  # USE SCHEMA
            ("Build job submitted: DB.SCHEMA.JOB",),
            None,  # restore USE DATABASE
            None,  # restore USE SCHEMA
        ]
        mock_execute.return_value = cursor

        stage_fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        SnowflakeAppManager().build_app_artifact_repo(
            stage_fqn=stage_fqn,
            artifact_repo_fqn="DB.SCHEMA.REPO",
            app_id="my_app",
            compute_pool="BUILD_POOL",
            database="DB",
            schema="SCHEMA",
            runtime_image="runtime:latest",
        )
        queries = [c[0][0] for c in mock_execute.call_args_list]
        assert 'USE DATABASE "USER$guy.bloom@snowflake.com"' in queries
        assert 'USE SCHEMA "dotted.schema"' in queries

    @patch(EXECUTE_QUERY)
    def test_build_app_artifact_repo_logs_arguments(self, mock_execute, caplog):
        """``--verbose`` users need to see the resolved arguments handed to
        ``SYSTEM$SPCS_TEST_BUILD_APP_ARTIFACT_REPO`` so they can diagnose
        quoting / escaping / config issues without re-running with
        ``--debug`` and reading raw connector logs."""
        import logging

        cursor = Mock()
        cursor.fetchone.side_effect = [
            (None,),
            (None,),
            None,
            None,
            ("Build job submitted: DB.SCHEMA.JOB",),
        ]
        mock_execute.return_value = cursor

        stage_fqn = FQN(database="DB", schema="SCHEMA", name="STAGE")
        with caplog.at_level(
            logging.INFO, logger="snowflake.cli._plugins.apps.manager"
        ):
            SnowflakeAppManager().build_app_artifact_repo(
                stage_fqn=stage_fqn,
                artifact_repo_fqn="DB.SCHEMA.REPO",
                app_id="my_app",
                compute_pool="BUILD_POOL",
                database="DB",
                schema="SCHEMA",
                runtime_image="runtime:latest",
                build_eai="MY_EAI",
                project_type="nodejs",
            )

        log_record = next(
            (
                r
                for r in caplog.records
                if "SYSTEM$SPCS_TEST_BUILD_APP_ARTIFACT_REPO" in r.getMessage()
            ),
            None,
        )
        assert log_record is not None, (
            f"No SPCS_TEST_BUILD_APP_ARTIFACT_REPO log emitted; "
            f"got: {[r.getMessage() for r in caplog.records]}"
        )
        assert log_record.levelno == logging.INFO
        msg = log_record.getMessage()
        assert "source_uri='@DB.SCHEMA.STAGE'" in msg
        assert "artifact_repo_fqn='DB.SCHEMA.REPO'" in msg
        assert "app_id='my_app'" in msg
        assert "compute_pool='BUILD_POOL'" in msg
        assert "runtime_image='runtime:latest'" in msg
        assert "project_type='nodejs'" in msg
        assert "MY_EAI" in msg
        assert "database='DB'" in msg
        assert "schema='SCHEMA'" in msg

    @patch(EXECUTE_QUERY)
    def test_create_artifact_repo_quotes_personal_database(self, mock_execute):
        """``create_artifact_repo`` builds its FQN via :func:`app_fqn` so a
        personal database name is wrapped in double quotes before being
        embedded in ``IDENTIFIER('...')``."""
        SnowflakeAppManager().create_artifact_repo(
            database="USER$guy.bloom@snowflake.com",
            schema="APPS",
            repo_name="MY_APP_REPO",
        )
        mock_execute.assert_called_once_with(
            "CREATE ARTIFACT REPOSITORY IF NOT EXISTS "
            "IDENTIFIER('\"USER$guy.bloom@snowflake.com\".APPS.MY_APP_REPO') "
            "TYPE=APPLICATION"
        )

    @patch(EXECUTE_QUERY)
    def test_create_app_service_generates_correct_sql(self, mock_execute):
        cursor = Mock()
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="my_app")
        SnowflakeAppManager().create_app_service(
            service_fqn=fqn,
            artifact_repo_fqn="DB.SCHEMA.REPO",
            package_name="my_app",
            compute_pool="SVC_POOL",
            version="LATEST",
            query_warehouse="WH",
            external_access_integrations=["MY_EAI"],
        )
        create_query = self._find_query(
            mock_execute.call_args_list, "CREATE APPLICATION SERVICE"
        )
        assert "DB.SCHEMA.my_app" in create_query
        assert "ARTIFACT REPOSITORY DB.SCHEMA.REPO" in create_query
        assert "PACKAGE my_app" in create_query
        assert "VERSION LATEST" in create_query
        assert "IN COMPUTE POOL SVC_POOL" in create_query
        assert "QUERY_WAREHOUSE = WH" in create_query
        assert "EXTERNAL_ACCESS_INTEGRATIONS = (MY_EAI)" in create_query

    @patch(EXECUTE_QUERY)
    def test_create_app_service_never_emits_compute_resource(self, mock_execute):
        """The snowflake.yml path builds ``CREATE APPLICATION SERVICE`` without a
        ``COMPUTE_RESOURCE`` clause, so CNG stays reachable only from app.yml v2."""
        mock_execute.return_value = Mock()

        fqn = FQN(database="DB", schema="SCHEMA", name="my_app")
        SnowflakeAppManager().create_app_service(
            service_fqn=fqn,
            artifact_repo_fqn="DB.SCHEMA.REPO",
            package_name="my_app",
            compute_pool="SVC_POOL",
        )
        create_query = self._find_query(
            mock_execute.call_args_list, "CREATE APPLICATION SERVICE"
        )
        assert "COMPUTE_RESOURCE" not in create_query
        assert "IN COMPUTE POOL SVC_POOL" in create_query

    @patch(EXECUTE_QUERY)
    def test_create_app_service_with_comment(self, mock_execute):
        cursor = Mock()
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="my_app")
        SnowflakeAppManager().create_app_service(
            service_fqn=fqn,
            artifact_repo_fqn="DB.SCHEMA.REPO",
            package_name="my_app",
            compute_pool="SVC_POOL",
            comment="it's a test",
        )
        create_query = self._find_query(
            mock_execute.call_args_list, "CREATE APPLICATION SERVICE"
        )
        assert "COMMENT = 'it''s a test'" in create_query

    @patch(EXECUTE_QUERY)
    def test_upgrade_app_service_generates_correct_sql(self, mock_execute):
        cursor = Mock()
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="my_app")
        SnowflakeAppManager().upgrade_app_service(
            service_fqn=fqn,
            version="LATEST",
        )
        upgrade_query = self._find_query(
            mock_execute.call_args_list, "ALTER APPLICATION SERVICE"
        )
        assert "DB.SCHEMA.my_app" in upgrade_query
        assert "UPGRADE" in upgrade_query
        assert "TO VERSION LATEST" in upgrade_query

    @patch(EXECUTE_QUERY)
    def test_describe_app_service_normalises_keys(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {
            "URL": "my-app.snowflakecomputing.app",
            "IS_UPGRADING": "false",
        }
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="my_app")
        desc = SnowflakeAppManager().describe_app_service(fqn)
        assert desc["url"] == "my-app.snowflakecomputing.app"
        assert desc["is_upgrading"] == "false"
        query = mock_execute.call_args[0][0]
        assert "DESCRIBE APPLICATION SERVICE DB.SCHEMA.my_app" in query

    @patch(EXECUTE_QUERY)
    def test_describe_app_service_empty(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="my_app")
        desc = SnowflakeAppManager().describe_app_service(fqn)
        assert desc == {}

    @patch(EXECUTE_QUERY)
    def test_list_package_versions(self, mock_execute):
        mock_execute.return_value = [
            {"VERSION": "VERSION$2", "CREATED_ON": "2026-01-02", "COMMENT": None},
        ]

        rows = SnowflakeAppManager().list_package_versions("DB.SC.REPO", "MY_APP")

        assert rows == [
            {"version": "VERSION$2", "created_on": "2026-01-02", "comment": None}
        ]
        query = mock_execute.call_args[0][0]
        assert (
            "SHOW VERSIONS IN ARTIFACT REPOSITORY DB.SC.REPO FOR PACKAGE MY_APP"
            in query
        )

    @patch(EXECUTE_QUERY)
    def test_get_version_build_job_reads_job_service_name(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ('{"jobServiceName": "DB.SC.BUILD_JOB"}',)
        mock_execute.return_value = cursor

        job = SnowflakeAppManager().get_version_build_job(
            "DB.SC.REPO", "MY_APP", "VERSION$2"
        )

        assert job == "DB.SC.BUILD_JOB"
        query = mock_execute.call_args[0][0]
        assert "SYSTEM$GET_APPLICATION_ARTIFACT_REPOSITORY_VERSION_BUILD_JOB" in query
        assert "'DB.SC.REPO'" in query
        assert "'MY_APP'" in query
        assert "'VERSION$2'" in query

    def test_resolve_application_service_url_from_describe(self):
        mgr = SnowflakeAppManager()
        assert mgr.resolve_application_service_url_from_describe({}) is None
        assert (
            mgr.resolve_application_service_url_from_describe(
                {"url": "x.snowflakecomputing.app", "is_upgrading": "false"}
            )
            == "https://x.snowflakecomputing.app"
        )
        assert (
            mgr.resolve_application_service_url_from_describe(
                {"url": "https://x.snowflakecomputing.app", "is_upgrading": "false"}
            )
            == "https://x.snowflakecomputing.app"
        )
        assert (
            mgr.resolve_application_service_url_from_describe(
                {"url": "", "is_upgrading": "false"}
            )
            is None
        )
        assert (
            mgr.resolve_application_service_url_from_describe(
                {"url": "x.app", "is_upgrading": "true"}
            )
            is None
        )

    @patch(EXECUTE_QUERY)
    def test_get_build_status_done(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {"name": "BUILD_JOB", "status": "DONE"}
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        status = SnowflakeAppManager().get_build_status(fqn)
        assert status == "DONE"
        mock_execute.assert_called_once()
        query = mock_execute.call_args[0][0]
        assert query.startswith("DESCRIBE SERVICE")
        assert fqn.identifier in query

    @patch(EXECUTE_QUERY)
    def test_get_build_status_idle_when_no_row(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        status = SnowflakeAppManager().get_build_status(fqn)
        assert status == "IDLE"

    @patch(EXECUTE_QUERY, side_effect=ProgrammingError("does not exist"))
    def test_get_build_status_idle_when_service_missing(self, mock_execute):
        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        status = SnowflakeAppManager().get_build_status(fqn)
        assert status == "IDLE"

    @patch(EXECUTE_QUERY)
    def test_artifact_repo_exists_returns_true(self, mock_execute):
        mock_cursor = Mock()
        mock_cursor.__iter__ = Mock(return_value=iter([{"name": "MY_REPO"}]))
        mock_execute.return_value = mock_cursor
        assert (
            SnowflakeAppManager().artifact_repo_exists(
                database="DB", schema="SCHEMA", repo_name="MY_REPO"
            )
            is True
        )
        query = mock_execute.call_args[0][0]
        assert "SHOW ARTIFACT REPOSITORIES LIKE" in query
        assert "IN SCHEMA" in query
        assert "DB.SCHEMA" in query

    @patch(EXECUTE_QUERY)
    def test_artifact_repo_exists_returns_false(self, mock_execute):
        mock_cursor = Mock()
        mock_cursor.__iter__ = Mock(return_value=iter([]))
        mock_execute.return_value = mock_cursor
        assert (
            SnowflakeAppManager().artifact_repo_exists(
                database="DB", schema="SCHEMA", repo_name="MY_REPO"
            )
            is False
        )
        query = mock_execute.call_args[0][0]
        assert "SHOW ARTIFACT REPOSITORIES LIKE" in query
        assert "IN SCHEMA" in query
        assert "DB.SCHEMA" in query

    @patch(EXECUTE_QUERY)
    def test_artifact_repo_exists_quotes_database_and_schema_independently(
        self, mock_execute
    ):
        mock_cursor = Mock()
        mock_cursor.__iter__ = Mock(return_value=iter([]))
        mock_execute.return_value = mock_cursor

        SnowflakeAppManager().artifact_repo_exists(
            database="my db", schema='my "schema"', repo_name="MY_REPO"
        )

        query = mock_execute.call_args[0][0]
        assert 'IN SCHEMA "my db"."my ""schema"""' in query
        assert "IDENTIFIER(" not in query
        assert mock_execute.call_args.kwargs["cursor_class"] is DictCursor

    @patch(EXECUTE_QUERY)
    def test_create_artifact_repo(self, mock_execute):
        SnowflakeAppManager().create_artifact_repo(
            database="DB", schema="SCHEMA", repo_name="MY_REPO"
        )
        mock_execute.assert_called_once_with(
            "CREATE ARTIFACT REPOSITORY IF NOT EXISTS IDENTIFIER('DB.SCHEMA.MY_REPO') TYPE=APPLICATION"
        )

    @patch(EXECUTE_QUERY_WITH_PARAMS)
    def test_get_service_logs(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ("INFO: app started\nINFO: listening",)
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        logs = SnowflakeAppManager().get_service_logs(fqn)
        assert logs == "INFO: app started\nINFO: listening"
        mock_execute.assert_called_once_with(
            "CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS(?)",
            ["DB.SCHEMA.MY_APP"],
        )

    @patch(EXECUTE_QUERY_WITH_PARAMS)
    def test_get_service_logs_custom_last(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ("line1\nline2",)
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        logs = SnowflakeAppManager().get_service_logs(fqn, last=100)
        assert logs == "line1\nline2"
        mock_execute.assert_called_once_with(
            "CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS(?, ?)",
            ["DB.SCHEMA.MY_APP", 100],
        )

    @patch(EXECUTE_QUERY_WITH_PARAMS)
    def test_get_service_logs_empty_result(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        logs = SnowflakeAppManager().get_service_logs(fqn)
        assert logs == ""

    @patch(EXECUTE_QUERY_WITH_PARAMS)
    def test_get_service_logs_with_instance(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ("instance1 log output",)
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        logs = SnowflakeAppManager().get_service_logs(fqn, last=200, instance_id=1)
        assert logs == "instance1 log output"
        mock_execute.assert_called_once_with(
            "CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS(?, ?, ?)",
            ["DB.SCHEMA.MY_APP", 200, 1],
        )

    @patch(EXECUTE_QUERY_WITH_PARAMS)
    def test_get_service_logs_instance_no_last_uses_server_default(self, mock_execute):
        # --instance without --last: falls back to 500 (required positionally for SQL)
        cursor = Mock()
        cursor.fetchone.return_value = ("instance0 logs",)
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        logs = SnowflakeAppManager().get_service_logs(fqn, instance_id=0)
        assert logs == "instance0 logs"
        mock_execute.assert_called_once_with(
            "CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS(?, ?, ?)",
            ["DB.SCHEMA.MY_APP", 500, 0],
        )

    @pytest.mark.parametrize(
        "name",
        [
            # Quote immediately after the opening double quote. Single-quoting
            # this identifier used to end the literal and leave another statement.
            '"\', 0); select 1; --"',
            # A backslash before the quote. The connector splitter treats that
            # as an escaped quote; the bound value must stay the original name.
            '"x\\\'; select 1; --"',
            '"foo\'bar"',
        ],
    )
    @pytest.mark.parametrize(
        ("last", "instance_id", "sql", "bound_tail"),
        [
            (None, None, "CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS(?)", []),
            (100, None, "CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS(?, ?)", [100]),
            (None, 0, "CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS(?, ?, ?)", [500, 0]),
            (20, 2, "CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS(?, ?, ?)", [20, 2]),
        ],
    )
    @patch(EXECUTE_QUERY_WITH_PARAMS)
    def test_get_service_logs_binds_quoted_identifier(
        self, mock_execute, name, last, instance_id, sql, bound_tail
    ):
        cursor = Mock()
        cursor.fetchone.return_value = ("log line",)
        mock_execute.return_value = cursor

        fqn = app_fqn(database="DB", schema="SC", name=name)
        logs = SnowflakeAppManager().get_service_logs(
            fqn, last=last, instance_id=instance_id
        )

        assert logs == "log line"
        assert fqn.identifier == f"DB.SC.{name}"
        mock_execute.assert_called_once_with(sql, [fqn.identifier, *bound_tail])

    def test_get_service_logs_rejects_negative_instance(self):
        with pytest.raises(CliError, match="non-negative"):
            snowflake_app_events(
                None,
                None,
                instance=-1,
            )

    @patch(EXECUTE_QUERY)
    def test_get_event_table_data_with_window(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ("[]",)
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        payload = SnowflakeAppManager().get_event_table_data(
            fqn, "METRIC", "2026-07-16 22:00:00", "2026-07-16 23:00:00"
        )
        assert payload == "[]"
        mock_execute.assert_called_once_with(
            "CALL SYSTEM$GET_APPLICATION_SERVICE_EVENT_TABLE_DATA("
            "'DB.SCHEMA.MY_APP', 'METRIC', "
            "'2026-07-16 22:00:00', '2026-07-16 23:00:00')"
        )

    @patch(EXECUTE_QUERY)
    def test_get_event_table_data_without_window(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ("[]",)
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        SnowflakeAppManager().get_event_table_data(fqn, "EVENT")
        mock_execute.assert_called_once_with(
            "CALL SYSTEM$GET_APPLICATION_SERVICE_EVENT_TABLE_DATA("
            "'DB.SCHEMA.MY_APP', 'EVENT')"
        )

    @patch(EXECUTE_QUERY)
    def test_get_event_table_data_limit_within_inline_cap_stays_inline(
        self, mock_execute
    ):
        # The inline cap is read from the APPLICATION_SERVICE_EVENT_TABLE_MAX_ROWS
        # parameter (not hard-coded); a limit at or below it stays inline — a
        # single plain call is issued, with no return_uuid / RESULT_SCAN paging.
        param_cursor = Mock()
        param_cursor.fetchone.return_value = {"value": "500"}
        call_cursor = Mock()
        call_cursor.fetchone.return_value = ("[]",)
        mock_execute.side_effect = [param_cursor, call_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        SnowflakeAppManager().get_event_table_data(
            fqn, "METRIC", "2026-07-16 22:00:00", "2026-07-16 23:00:00", limit=500
        )
        assert mock_execute.call_count == 2
        param_call, table_call = mock_execute.call_args_list
        assert param_call.args[0] == (
            "SHOW PARAMETERS LIKE 'APPLICATION_SERVICE_EVENT_TABLE_MAX_ROWS'"
        )
        assert table_call.args[0] == (
            "CALL SYSTEM$GET_APPLICATION_SERVICE_EVENT_TABLE_DATA("
            "'DB.SCHEMA.MY_APP', 'METRIC', "
            "'2026-07-16 22:00:00', '2026-07-16 23:00:00')"
        )

    @patch(EXECUTE_QUERY)
    def test_get_event_table_data_over_cap_pages_via_result_scan(self, mock_execute):
        # Above the inline cap the function is called with its return_uuid flag,
        # then the newest rows are read back via RESULT_SCAN and re-serialized
        # into the inline JSON tuple layout (newest-first, epoch timestamps).
        param_cursor = Mock()
        param_cursor.fetchone.return_value = {"value": "500"}
        uuid_cursor = Mock()
        uuid_cursor.fetchone.return_value = ("query-uuid-123",)
        scan_cursor = Mock()
        # RESULT_SCAN returns newest-first; timestamps come back as datetimes.
        scan_cursor.fetchall.return_value = [
            (datetime(2026, 7, 16, 22, 0, 2), 0, "runner", "newer line", "{}"),
            (datetime(2026, 7, 16, 22, 0, 1), 0, "runner", "older line", "{}"),
        ]
        mock_execute.side_effect = [param_cursor, uuid_cursor, scan_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        payload = SnowflakeAppManager().get_event_table_data(
            fqn, "LOG", "2026-07-16 22:00:00", "2026-07-16 23:00:00", limit=600
        )

        assert mock_execute.call_count == 3
        param_call, uuid_call, scan_call = mock_execute.call_args_list
        assert param_call.args[0] == (
            "SHOW PARAMETERS LIKE 'APPLICATION_SERVICE_EVENT_TABLE_MAX_ROWS'"
        )
        assert uuid_call.args[0] == (
            "CALL SYSTEM$GET_APPLICATION_SERVICE_EVENT_TABLE_DATA("
            "'DB.SCHEMA.MY_APP', 'LOG', "
            "'2026-07-16 22:00:00', '2026-07-16 23:00:00', 'true')"
        )
        assert scan_call.args[0] == (
            "SELECT * FROM TABLE(RESULT_SCAN('query-uuid-123')) "
            "ORDER BY TIMESTAMP DESC LIMIT 600"
        )

        rows = json.loads(payload)
        # Same newest-first order as the inline payload; the datetime is now an
        # epoch string.
        assert [r[3] for r in rows] == ["newer line", "older line"]
        older_epoch = datetime(2026, 7, 16, 22, 0, 1, tzinfo=timezone.utc).timestamp()
        assert rows[1][0] == str(older_epoch)

    @patch(EXECUTE_QUERY)
    def test_get_event_table_data_over_cap_pages_event_result(self, mock_execute):
        # The paging path must also work for the EVENT (lifecycle) record type:
        # RESULT_SCAN rows (datetime timestamp, native instance int, JSON body)
        # are re-serialized so parse_lifecycle_records decodes them identically
        # to the inline payload.
        param_cursor = Mock()
        param_cursor.fetchone.return_value = {"value": "500"}
        uuid_cursor = Mock()
        uuid_cursor.fetchone.return_value = ("query-uuid-evt",)
        scan_cursor = Mock()
        # EVENT column order matches the inline tuple: ts, severity, name, body,
        # instance, container. RESULT_SCAN returns newest-first.
        scan_cursor.fetchall.return_value = [
            (
                datetime(2026, 7, 16, 22, 0, 2),
                "INFO",
                "SERVICE.STATUS_CHANGE",
                json.dumps({"message": "Service is ready", "status": "READY"}),
                0,
                None,
            ),
            (
                datetime(2026, 7, 16, 22, 0, 1),
                "INFO",
                "SERVICE.STATUS_CHANGE",
                json.dumps({"message": "Container is pending", "status": "PENDING"}),
                0,
                None,
            ),
        ]
        mock_execute.side_effect = [param_cursor, uuid_cursor, scan_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        payload = SnowflakeAppManager().get_event_table_data(
            fqn, "EVENT", "2026-07-16 22:00:00", "2026-07-16 23:00:00", limit=600
        )

        assert mock_execute.call_count == 3
        _, uuid_call, scan_call = mock_execute.call_args_list
        assert uuid_call.args[0] == (
            "CALL SYSTEM$GET_APPLICATION_SERVICE_EVENT_TABLE_DATA("
            "'DB.SCHEMA.MY_APP', 'EVENT', "
            "'2026-07-16 22:00:00', '2026-07-16 23:00:00', 'true')"
        )
        assert scan_call.args[0] == (
            "SELECT * FROM TABLE(RESULT_SCAN('query-uuid-evt')) "
            "ORDER BY TIMESTAMP DESC LIMIT 600"
        )

        # The reconstructed payload decodes through the lifecycle parser exactly
        # like an inline EVENT payload would (latest-first, fields normalized).
        records = parse_lifecycle_records(payload)
        assert [r["status"] for r in records] == ["READY", "PENDING"]
        assert records[0]["event"] == "SERVICE.STATUS_CHANGE"
        assert records[0]["message"] == "Service is ready"
        assert records[0]["severity"] == "INFO"
        assert records[0]["instance"] == "0"
        assert records[0]["container"] == ""

    @patch(EXECUTE_QUERY)
    def test_get_event_table_data_inline_cap_falls_back_when_param_unreadable(
        self, mock_execute
    ):
        # When the cap parameter cannot be read, the default (500) is used, so an
        # over-500 windowed limit still pages via return_uuid / RESULT_SCAN.
        uuid_cursor = Mock()
        uuid_cursor.fetchone.return_value = ("query-uuid-fallback",)
        scan_cursor = Mock()
        scan_cursor.fetchall.return_value = []
        mock_execute.side_effect = [
            ProgrammingError("cannot read parameter"),
            uuid_cursor,
            scan_cursor,
        ]

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        SnowflakeAppManager().get_event_table_data(
            fqn, "LOG", "2026-07-16 22:00:00", "2026-07-16 23:00:00", limit=600
        )

        assert mock_execute.call_count == 3
        _, uuid_call, _ = mock_execute.call_args_list
        assert uuid_call.args[0].endswith("'true')")

    @patch(EXECUTE_QUERY)
    def test_get_event_table_data_over_cap_without_window_stays_inline(
        self, mock_execute
    ):
        # Paging needs a resolved window (return_uuid is the fifth positional
        # argument), so an over-cap limit without a window stays inline.
        cursor = Mock()
        cursor.fetchone.return_value = ("[]",)
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        SnowflakeAppManager().get_event_table_data(fqn, "EVENT", limit=1000)
        mock_execute.assert_called_once_with(
            "CALL SYSTEM$GET_APPLICATION_SERVICE_EVENT_TABLE_DATA("
            "'DB.SCHEMA.MY_APP', 'EVENT')"
        )

    @patch(EXECUTE_QUERY)
    def test_get_event_table_data_paging_empty_uuid_returns_empty(self, mock_execute):
        param_cursor = Mock()
        param_cursor.fetchone.return_value = {"value": "500"}
        uuid_cursor = Mock()
        uuid_cursor.fetchone.return_value = None
        mock_execute.side_effect = [param_cursor, uuid_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="MY_APP")
        payload = SnowflakeAppManager().get_event_table_data(
            fqn, "LOG", "2026-07-16 22:00:00", "2026-07-16 23:00:00", limit=600
        )
        assert payload == ""
        # The cap lookup and the return_uuid call ran; RESULT_SCAN is skipped.
        assert mock_execute.call_count == 2

    def test_event_table_row_to_tuple_normalizes_to_inline_shape(self):
        # Native RESULT_SCAN types are normalized to the inline JSON shape:
        # epoch-string timestamp, other values stringified, None preserved.
        row = (datetime(2026, 7, 16, 22, 0, 1), 0, "runner", "line", None)
        converted = SnowflakeAppManager._event_table_row_to_tuple(row)  # noqa: SLF001
        expected_epoch = datetime(
            2026, 7, 16, 22, 0, 1, tzinfo=timezone.utc
        ).timestamp()
        assert converted[0] == str(expected_epoch)
        assert converted[1:] == ["0", "runner", "line", None]

        # A tz-aware timestamp is honored (converted, not relabeled as UTC).
        aware = (datetime(2026, 7, 16, 22, 0, 1, tzinfo=timezone.utc),)
        aware_converted = SnowflakeAppManager._event_table_row_to_tuple(  # noqa: SLF001
            aware
        )
        assert aware_converted[0] == str(expected_epoch)

    @staticmethod
    def _build_show_containers_cursor(rows):
        cursor = Mock()
        cursor.__iter__ = Mock(return_value=iter(rows))
        return cursor

    @staticmethod
    def _build_logs_cursor(value):
        cursor = Mock()
        cursor.fetchone.return_value = value
        return cursor

    @patch(EXECUTE_QUERY)
    def test_get_build_job_logs(self, mock_execute):
        show_cursor = self._build_show_containers_cursor(
            [{"instance_id": 0, "container_name": "builder"}]
        )
        logs_cursor = self._build_logs_cursor(("step 1\nstep 2\nstep 3",))
        mock_execute.side_effect = [show_cursor, logs_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        logs = SnowflakeAppManager().get_build_job_logs(fqn)
        assert logs == ["step 1", "step 2", "step 3"]

        assert mock_execute.call_count == 2
        show_call = mock_execute.call_args_list[0]
        assert (
            show_call.args[0]
            == "SHOW SERVICE CONTAINERS IN SERVICE DB.SCHEMA.BUILD_JOB"
        )
        assert show_call.kwargs["cursor_class"] is DictCursor
        assert mock_execute.call_args_list[1].args[0] == (
            "CALL SYSTEM$GET_SERVICE_LOGS('DB.SCHEMA.BUILD_JOB', '0', 'builder', 500)"
        )

    @patch(EXECUTE_QUERY)
    def test_get_build_job_logs_custom_last(self, mock_execute):
        show_cursor = self._build_show_containers_cursor(
            [{"instance_id": 0, "container_name": "builder"}]
        )
        logs_cursor = self._build_logs_cursor(("step 1",))
        mock_execute.side_effect = [show_cursor, logs_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        logs = SnowflakeAppManager().get_build_job_logs(fqn, last=100)
        assert logs == ["step 1"]
        assert mock_execute.call_args_list[1].args[0] == (
            "CALL SYSTEM$GET_SERVICE_LOGS('DB.SCHEMA.BUILD_JOB', '0', 'builder', 100)"
        )

    @patch(EXECUTE_QUERY)
    def test_get_build_job_logs_empty_result(self, mock_execute):
        show_cursor = self._build_show_containers_cursor(
            [{"instance_id": 0, "container_name": "builder"}]
        )
        logs_cursor = self._build_logs_cursor(None)
        mock_execute.side_effect = [show_cursor, logs_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        logs = SnowflakeAppManager().get_build_job_logs(fqn)
        assert logs == []

    @patch(EXECUTE_QUERY)
    def test_get_build_job_logs_blank_lines_skipped(self, mock_execute):
        show_cursor = self._build_show_containers_cursor(
            [{"instance_id": 0, "container_name": "builder"}]
        )
        logs_cursor = self._build_logs_cursor(("step 1\n\nstep 2\n",))
        mock_execute.side_effect = [show_cursor, logs_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        logs = SnowflakeAppManager().get_build_job_logs(fqn)
        assert logs == ["step 1", "step 2"]

    @patch(EXECUTE_QUERY)
    def test_get_build_job_logs_no_running_containers(self, mock_execute):
        # SUSPENDED/PENDING service reports no usable containers.
        show_cursor = self._build_show_containers_cursor([])
        mock_execute.side_effect = [show_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        logs = SnowflakeAppManager().get_build_job_logs(fqn)
        assert logs == []
        # No SYSTEM$GET_SERVICE_LOGS call when there is no container.
        mock_execute.assert_called_once()

    @patch(EXECUTE_QUERY)
    def test_get_build_job_logs_skips_null_container_rows(self, mock_execute):
        show_cursor = self._build_show_containers_cursor(
            [{"instance_id": None, "container_name": None}]
        )
        mock_execute.side_effect = [show_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        logs = SnowflakeAppManager().get_build_job_logs(fqn)
        assert logs == []
        mock_execute.assert_called_once()

    @patch("snowflake.cli._plugins.apps.manager.cli_console")
    @patch(EXECUTE_QUERY)
    def test_get_build_job_logs_multiple_containers_prefers_builder(
        self, mock_execute, mock_console
    ):
        show_cursor = self._build_show_containers_cursor(
            [
                {"instance_id": 0, "container_name": "sidecar"},
                {"instance_id": 0, "container_name": "builder"},
            ]
        )
        logs_cursor = self._build_logs_cursor(("ok",))
        mock_execute.side_effect = [show_cursor, logs_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        logs = SnowflakeAppManager().get_build_job_logs(fqn)
        assert logs == ["ok"]
        mock_console.warning.assert_called_once()
        assert mock_execute.call_args_list[1].args[0] == (
            "CALL SYSTEM$GET_SERVICE_LOGS('DB.SCHEMA.BUILD_JOB', '0', 'builder', 500)"
        )

    @patch("snowflake.cli._plugins.apps.manager.cli_console")
    @patch(EXECUTE_QUERY)
    def test_get_build_job_logs_multiple_containers_falls_back_to_first(
        self, mock_execute, mock_console
    ):
        show_cursor = self._build_show_containers_cursor(
            [
                {"instance_id": 0, "container_name": "foo"},
                {"instance_id": 1, "container_name": "bar"},
            ]
        )
        logs_cursor = self._build_logs_cursor(("ok",))
        mock_execute.side_effect = [show_cursor, logs_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        logs = SnowflakeAppManager().get_build_job_logs(fqn)
        assert logs == ["ok"]
        mock_console.warning.assert_called_once()
        assert mock_execute.call_args_list[1].args[0] == (
            "CALL SYSTEM$GET_SERVICE_LOGS('DB.SCHEMA.BUILD_JOB', '0', 'foo', 500)"
        )

    @patch("snowflake.cli._plugins.apps.manager.log")
    @patch(EXECUTE_QUERY)
    def test_get_build_job_logs_logs_show_result(self, mock_execute, mock_log):
        show_cursor = self._build_show_containers_cursor(
            [{"instance_id": 0, "container_name": "builder", "status": "READY"}]
        )
        logs_cursor = self._build_logs_cursor(("ok",))
        mock_execute.side_effect = [show_cursor, logs_cursor]

        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        SnowflakeAppManager().get_build_job_logs(fqn)

        info_messages = [call.args[0] for call in mock_log.info.call_args_list]
        assert any(
            "SHOW SERVICE CONTAINERS IN SERVICE" in message for message in info_messages
        )
        # The container row itself is emitted at INFO for verbose visibility.
        logged = " ".join(
            str(arg) for call in mock_log.info.call_args_list for arg in call.args
        )
        assert "builder" in logged

    @patch(EXECUTE_QUERY)
    def test_get_build_job_logs_caches_container_resolution(self, mock_execute):
        show_cursor = self._build_show_containers_cursor(
            [{"instance_id": 0, "container_name": "builder"}]
        )
        mock_execute.side_effect = [
            show_cursor,
            self._build_logs_cursor(("a",)),
            self._build_logs_cursor(("a\nb",)),
        ]

        manager = SnowflakeAppManager()
        fqn = FQN(database="DB", schema="SCHEMA", name="BUILD_JOB")
        assert manager.get_build_job_logs(fqn) == ["a"]
        assert manager.get_build_job_logs(fqn) == ["a", "b"]

        # SHOW SERVICE CONTAINERS runs once; only the log fetch repeats.
        show_calls = [
            call
            for call in mock_execute.call_args_list
            if call.args[0].startswith("SHOW SERVICE CONTAINERS")
        ]
        assert len(show_calls) == 1
        assert mock_execute.call_count == 3

    @patch(EXECUTE_QUERY)
    def test_get_service_endpoint_url(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {
            "url": "https://my-endpoint.snowflakecomputing.app",
            "is_upgrading": "false",
        }
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="SVC")
        url = SnowflakeAppManager().get_service_endpoint_url(fqn)
        assert url == "https://my-endpoint.snowflakecomputing.app"
        mock_execute.assert_called_once()
        assert (
            mock_execute.call_args[0][0] == "DESCRIBE APPLICATION SERVICE DB.SCHEMA.SVC"
        )

    @patch(EXECUTE_QUERY)
    def test_get_service_endpoint_url_adds_https_prefix(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {
            "url": "my-endpoint.snowflakecomputing.app",
            "is_upgrading": "false",
        }
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="SVC")
        url = SnowflakeAppManager().get_service_endpoint_url(fqn)
        assert url == "https://my-endpoint.snowflakecomputing.app"

    @patch(EXECUTE_QUERY)
    def test_get_service_endpoint_url_not_found(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="SVC")
        url = SnowflakeAppManager().get_service_endpoint_url(fqn)
        assert url is None
        mock_execute.assert_called_once()
        assert (
            "DESCRIBE APPLICATION SERVICE DB.SCHEMA.SVC" in mock_execute.call_args[0][0]
        )

    @patch(EXECUTE_QUERY)
    def test_get_service_endpoint_url_provisioning_in_progress(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {
            "url": "Provisioning in progress... check back later",
            "is_upgrading": "false",
        }
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="SVC")
        url = SnowflakeAppManager().get_service_endpoint_url(fqn)
        assert url is None

    @patch(EXECUTE_QUERY)
    def test_get_service_endpoint_url_while_upgrading(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "true",
        }
        mock_execute.return_value = cursor

        fqn = FQN(database="DB", schema="SCHEMA", name="SVC")
        url = SnowflakeAppManager().get_service_endpoint_url(fqn)
        assert url is None


# ── fetch_app_service_defaults tests ──────────────────────────────────


class TestFetchAppServiceDefaults:
    """``_fetch_app_service_defaults_via_system_function`` reads the
    server-resolved Snowflake App Runtime defaults from
    ``SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS()``.

    This is the fallback path ``fetch_app_service_defaults`` uses when the
    App Spaces table function is unavailable (see
    :class:`TestFetchDefaultAppSpace` and
    :class:`TestFetchAppServiceDefaultsPrefersAppSpace`). The server resolves the
    ``DEFAULT_SNOWFLAKE_APPS_*`` parameters and applies all authorization-based
    fallbacks (personal database, ``PUBLIC`` schema, current session
    warehouse), so the CLI only has to parse the returned JSON.

    These tests disable the App Space lookup and exercise the
    ``SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS()`` fallback.
    """

    @pytest.fixture(autouse=True)
    def _no_default_app_space(self):
        """Force the App Space lookup to use the fallback under test."""
        with patch.object(
            SnowflakeAppManager, "_fetch_default_app_space", return_value={}
        ):
            yield

    @patch(EXECUTE_QUERY)
    def test_returns_parsed_defaults(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = (
            '{"database": "MY_DB", "schema": "MY_SCHEMA", '
            '"query_warehouse": "MY_WH", "build_eai": "MY_EAI"}',
        )
        mock_execute.return_value = cursor
        result = SnowflakeAppManager().fetch_app_service_defaults("MY_APP")
        assert result == {
            "database": "MY_DB",
            "schema": "MY_SCHEMA",
            "query_warehouse": "MY_WH",
            "build_eai": "MY_EAI",
        }
        query = mock_execute.call_args[0][0]
        assert "SELECT SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS()" in query

    @patch(EXECUTE_QUERY)
    def test_omits_empty_string_values(self, mock_execute):
        """Empty-string values mean "not configured" and are dropped so the
        CLI's downstream resolution treats them as unset."""
        cursor = Mock()
        cursor.fetchone.return_value = (
            '{"database": "MY_DB", "schema": "PUBLIC", '
            '"query_warehouse": "MY_WH", "build_eai": ""}',
        )
        mock_execute.return_value = cursor
        result = SnowflakeAppManager().fetch_app_service_defaults("MY_APP")
        assert result == {
            "database": "MY_DB",
            "schema": "PUBLIC",
            "query_warehouse": "MY_WH",
        }
        assert "build_eai" not in result

    @patch(EXECUTE_QUERY)
    def test_preserves_quoted_identifiers(self, mock_execute):
        """Case-sensitive identifiers come back already SQL-quoted, ready to
        embed verbatim, and are passed through unchanged."""
        cursor = Mock()
        cursor.fetchone.return_value = (
            '{"database": "\\"lower_db\\"", "schema": "\\"lower_schema\\"", '
            '"query_warehouse": "\\"lower_wh\\"", "build_eai": ""}',
        )
        mock_execute.return_value = cursor
        result = SnowflakeAppManager().fetch_app_service_defaults("MY_APP")
        assert result["database"] == '"lower_db"'
        assert result["schema"] == '"lower_schema"'
        assert result["query_warehouse"] == '"lower_wh"'

    @patch(EXECUTE_QUERY, side_effect=ProgrammingError("permission denied"))
    def test_returns_empty_dict_on_error(self, mock_execute):
        result = SnowflakeAppManager().fetch_app_service_defaults("MY_APP")
        assert result == {}

    @patch(EXECUTE_QUERY)
    def test_returns_empty_dict_when_no_row(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor
        assert SnowflakeAppManager().fetch_app_service_defaults("MY_APP") == {}

    @patch(EXECUTE_QUERY)
    def test_returns_empty_dict_on_unparseable_payload(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ("not json",)
        mock_execute.return_value = cursor
        assert SnowflakeAppManager().fetch_app_service_defaults("MY_APP") == {}

    def test_falls_back_to_legacy_when_function_unknown(self):
        """On accounts that have not picked up the server change yet, the
        function call fails with ``Unknown function`` and resolution falls back
        to the legacy ``SHOW PARAMETERS`` flow."""
        manager = SnowflakeAppManager()
        unknown = ProgrammingError(
            "001044 (42601): SQL compilation error: Unknown function "
            "SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS"
        )
        legacy = {"database": "LEGACY_DB", "query_warehouse": "LEGACY_WH"}
        with patch.object(manager, "execute_query", side_effect=unknown), patch.object(
            manager, "_fetch_legacy_app_service_defaults", return_value=legacy
        ) as mock_legacy:
            assert manager.fetch_app_service_defaults("MY_APP") == legacy
        mock_legacy.assert_called_once_with()

    @patch(EXECUTE_QUERY, side_effect=ProgrammingError("permission denied"))
    def test_does_not_fall_back_on_other_programming_error(self, mock_execute):
        """A non-"unknown function" error (e.g. a permission failure) is not a
        rollout gap, so resolution does not divert to the legacy flow."""
        with patch.object(
            SnowflakeAppManager, "_fetch_legacy_app_service_defaults"
        ) as mock_legacy:
            assert SnowflakeAppManager().fetch_app_service_defaults("MY_APP") == {}
        mock_legacy.assert_not_called()

    @patch(MANAGER_CLI_CONSOLE)
    def test_legacy_fallback_filters_inaccessible_destination(self, mock_console):
        """End-to-end legacy fallback through the public entry point: the system
        function call fails with ``Unknown function``, so the CLI reads
        ``SHOW PARAMETERS`` and drops the account-configured destination the
        role cannot access — mirroring the server-side resolution the function
        performs once available."""
        manager = SnowflakeAppManager()
        unknown = ProgrammingError(
            "Unknown function SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS"
        )
        params = {"database": "DB", "schema": "SCH", "query_warehouse": "WH"}
        with patch.object(manager, "execute_query", side_effect=unknown), patch.object(
            manager, "fetch_snow_apps_parameters", return_value=params
        ), patch.object(manager, "current_role", return_value="ENGINEER"), patch.object(
            manager,
            "get_missing_privileges",
            return_value=[
                {
                    "privilege": "CREATE STAGE",
                    "objectType": "SCHEMA",
                    "objectName": "DB.SCH",
                }
            ],
        ):
            result = manager.fetch_app_service_defaults("MY_APP")
        assert result == {"query_warehouse": "WH"}

    _SPAN_NAME = "snowflake_app.fetch_app_service_defaults"

    @patch(EXECUTE_QUERY)
    def test_records_span_without_error_on_success(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ('{"database": "MY_DB"}',)
        mock_execute.return_value = cursor

        _reset_command_metrics()
        SnowflakeAppManager().fetch_app_service_defaults("MY_APP")

        span = _get_completed_span(self._SPAN_NAME)
        assert span[CLIMetricsSpan.ERROR_KEY] is None

    @patch(EXECUTE_QUERY)
    def test_records_span_error_and_debug_log_on_empty_result(
        self, mock_execute, caplog
    ):
        """An empty result is unexpected: it is logged at debug and recorded as
        an error on the span before falling back to built-in defaults."""
        import logging

        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        _reset_command_metrics()
        with caplog.at_level(
            logging.DEBUG, logger="snowflake.cli._plugins.apps.manager"
        ):
            result = SnowflakeAppManager().fetch_app_service_defaults("MY_APP")

        assert result == {}
        span = _get_completed_span(self._SPAN_NAME)
        assert span[CLIMetricsSpan.ERROR_KEY] == "CliError"
        assert "returned no value" in caplog.text

    @patch(EXECUTE_QUERY)
    def test_records_span_error_on_unparseable_payload(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = ("not json",)
        mock_execute.return_value = cursor

        _reset_command_metrics()
        result = SnowflakeAppManager().fetch_app_service_defaults("MY_APP")

        assert result == {}
        span = _get_completed_span(self._SPAN_NAME)
        assert span[CLIMetricsSpan.ERROR_KEY] == "JSONDecodeError"

    @patch(EXECUTE_QUERY, side_effect=ProgrammingError("permission denied"))
    def test_records_span_error_on_programming_error(self, mock_execute):
        """A non-"unknown function" error is recorded on the span (it is not a
        rollout gap that warrants the legacy fallback)."""
        _reset_command_metrics()
        result = SnowflakeAppManager().fetch_app_service_defaults("MY_APP")

        assert result == {}
        span = _get_completed_span(self._SPAN_NAME)
        assert span[CLIMetricsSpan.ERROR_KEY] == "ProgrammingError"

    @patch(EXECUTE_QUERY)
    def test_span_name_defaults_to_snowflake_app(self, mock_execute):
        """With no caller supplied, the span keeps the bare
        ``snowflake_app.fetch_app_service_defaults`` name."""
        cursor = Mock()
        cursor.fetchone.return_value = ('{"database": "MY_DB"}',)
        mock_execute.return_value = cursor

        _reset_command_metrics()
        SnowflakeAppManager().fetch_app_service_defaults("MY_APP")

        _get_completed_span("snowflake_app.fetch_app_service_defaults")

    @patch(EXECUTE_QUERY)
    def test_span_nests_under_enclosing_span(self, mock_execute):
        """The fetch span reads the enclosing span from the metrics stack, so it
        is named after — and nested under — whatever span the caller opened."""
        cursor = Mock()
        cursor.fetchone.return_value = ('{"database": "MY_DB"}',)
        mock_execute.return_value = cursor

        _reset_command_metrics()
        metrics = get_cli_context_manager().metrics
        with metrics.span("snowflake_app.deploy.resolve_defaults"):
            SnowflakeAppManager().fetch_app_service_defaults("MY_APP")

        span = _get_completed_span(
            "snowflake_app.deploy.resolve_defaults.fetch_app_service_defaults"
        )
        assert span[CLIMetricsSpan.ERROR_KEY] is None
        assert (
            span[CLIMetricsSpan.PARENT_KEY] == "snowflake_app.deploy.resolve_defaults"
        )


# ── _fetch_default_app_space tests ────────────────────────────────────


class TestFetchDefaultAppSpace:
    """Tests App Space default lookup and mapping."""

    _SPAN_NAME = "snowflake_app.fetch_default_app_space"

    @patch(EXECUTE_QUERY)
    def test_returns_mapped_defaults(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {
            "APP_SPACE_NAME": "Production",
            "DATABASE_NAME": "MY_DB",
            "SCHEMA_NAME": "MY_SCHEMA",
            "QUERY_WAREHOUSE": "MY_WH",
            "BUILD_EXTERNAL_ACCESS_INTEGRATION": "MY_EAI",
        }
        mock_execute.return_value = cursor
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "MY_APP"
        )
        assert result == {
            "database": "MY_DB",
            "query_warehouse": "MY_WH",
            "build_eai": "MY_EAI",
            "schema": "MY_APP",
        }
        query = mock_execute.call_args[0][0]
        assert "TABLE(SNOWFLAKE.APPS.GET_DEFAULT_APP_SPACE())" in query
        assert mock_execute.call_args.kwargs["cursor_class"] is DictCursor

    @patch(EXECUTE_QUERY)
    def test_uses_app_name_instead_of_deprecated_schema(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {
            "APP_SPACE_NAME": "Production",
            "DATABASE_NAME": "MY_DB",
            "SCHEMA_NAME": "DEPRECATED_SCHEMA",
            "QUERY_WAREHOUSE": None,
            "BUILD_EXTERNAL_ACCESS_INTEGRATION": None,
        }
        mock_execute.return_value = cursor
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "MY_APP"
        )
        assert result == {"database": "MY_DB", "schema": "MY_APP"}

    @patch(EXECUTE_QUERY)
    def test_drops_null_optional_columns(self, mock_execute):
        """The nullable ``QUERY_WAREHOUSE`` / ``BUILD_EXTERNAL_ACCESS_INTEGRATION``
        columns are omitted when NULL (e.g. a global-default row)."""
        cursor = Mock()
        cursor.fetchone.return_value = {
            "APP_SPACE_NAME": None,
            "DATABASE_NAME": "MY_DB",
            "SCHEMA_NAME": "PUBLIC",
            "QUERY_WAREHOUSE": None,
            "BUILD_EXTERNAL_ACCESS_INTEGRATION": None,
        }
        mock_execute.return_value = cursor
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "MY_APP"
        )
        assert result == {"database": "MY_DB", "schema": "MY_APP"}

    @patch(EXECUTE_QUERY)
    def test_quotes_names_that_require_quoting(self, mock_execute):
        """Column values are normalized with ``to_identifier`` so names that are
        not valid unquoted identifiers come back SQL-quoted, ready to embed
        verbatim."""
        cursor = Mock()
        cursor.fetchone.return_value = {
            "DATABASE_NAME": "MY DB",
            "SCHEMA_NAME": "MY_SCHEMA",
            "QUERY_WAREHOUSE": "my wh",
            "BUILD_EXTERNAL_ACCESS_INTEGRATION": None,
        }
        mock_execute.return_value = cursor
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "my app"
        )
        assert result["database"] == '"MY DB"'
        assert result["schema"] == '"my app"'
        assert result["query_warehouse"] == '"my wh"'

    @patch(EXECUTE_QUERY)
    def test_handles_lowercase_column_names(self, mock_execute):
        """``DictCursor`` may surface column names in any case; lookups are
        case-insensitive."""
        cursor = Mock()
        cursor.fetchone.return_value = {
            "database_name": "MY_DB",
            "schema_name": "MY_SCHEMA",
            "query_warehouse": "MY_WH",
            "build_external_access_integration": "MY_EAI",
        }
        mock_execute.return_value = cursor
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "MY_APP"
        )
        assert result == {
            "database": "MY_DB",
            "query_warehouse": "MY_WH",
            "build_eai": "MY_EAI",
            "schema": "MY_APP",
        }

    @patch(EXECUTE_QUERY)
    def test_returns_empty_dict_when_no_row(self, mock_execute):
        """No default App Space falls back to the older defaults flow."""
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "MY_APP"
        )
        assert result == {}

    @patch(EXECUTE_QUERY)
    def test_returns_empty_dict_when_row_has_no_usable_values(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {
            "APP_SPACE_NAME": "Empty",
            "DATABASE_NAME": None,
            "SCHEMA_NAME": None,
            "QUERY_WAREHOUSE": None,
            "BUILD_EXTERNAL_ACCESS_INTEGRATION": None,
        }
        mock_execute.return_value = cursor
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "MY_APP"
        )
        assert result == {}

    @patch(EXECUTE_QUERY, side_effect=ProgrammingError("Unknown function"))
    def test_returns_empty_dict_on_programming_error(self, mock_execute):
        """The function is not yet present on the account → empty dict (fall
        back). Unlike the system function, *any* error falls back."""
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "MY_APP"
        )
        assert result == {}

    @patch(EXECUTE_QUERY, side_effect=RuntimeError("boom"))
    def test_returns_empty_dict_on_any_error(self, mock_execute):
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "MY_APP"
        )
        assert result == {}

    @patch(EXECUTE_QUERY)
    def test_records_span_without_error_on_success(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {"DATABASE_NAME": "MY_DB"}
        mock_execute.return_value = cursor

        _reset_command_metrics()
        SnowflakeAppManager()._fetch_default_app_space("MY_APP")  # noqa: SLF001

        span = _get_completed_span(self._SPAN_NAME)
        assert span[CLIMetricsSpan.ERROR_KEY] is None

    @patch(EXECUTE_QUERY)
    def test_records_span_error_on_no_row(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = None
        mock_execute.return_value = cursor

        _reset_command_metrics()
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "MY_APP"
        )
        assert result == {}

        span = _get_completed_span(self._SPAN_NAME)
        assert span[CLIMetricsSpan.ERROR_KEY] == "CliError"

    @patch(EXECUTE_QUERY, side_effect=RuntimeError("boom"))
    def test_records_span_error_on_exception(self, mock_execute):
        _reset_command_metrics()
        result = SnowflakeAppManager()._fetch_default_app_space(  # noqa: SLF001
            "MY_APP"
        )
        assert result == {}

        span = _get_completed_span(self._SPAN_NAME)
        assert span[CLIMetricsSpan.ERROR_KEY] == "RuntimeError"

    @patch(EXECUTE_QUERY)
    def test_span_nests_under_enclosing_span(self, mock_execute):
        cursor = Mock()
        cursor.fetchone.return_value = {"DATABASE_NAME": "MY_DB"}
        mock_execute.return_value = cursor

        _reset_command_metrics()
        metrics = get_cli_context_manager().metrics
        with metrics.span("snowflake_app.deploy.resolve_defaults"):
            SnowflakeAppManager()._fetch_default_app_space("MY_APP")  # noqa: SLF001

        span = _get_completed_span(
            "snowflake_app.deploy.resolve_defaults.fetch_default_app_space"
        )
        assert (
            span[CLIMetricsSpan.PARENT_KEY] == "snowflake_app.deploy.resolve_defaults"
        )


class TestFetchAppServiceDefaultsPrefersAppSpace:
    """``fetch_app_service_defaults`` prefers ``GET_DEFAULT_APP_SPACE()`` and only
    falls back to ``SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS()`` when the App Space
    lookup yields nothing."""

    def test_returns_app_space_and_skips_system_function(self):
        """When the App Space function resolves defaults, they are returned as-is
        and the system function is never consulted."""
        manager = SnowflakeAppManager()
        space = {"database": "SPACE_DB", "schema": "MY_APP"}
        with patch.object(
            manager, "_fetch_default_app_space", return_value=space
        ) as mock_space, patch.object(
            manager, "_fetch_app_service_defaults_via_system_function"
        ) as mock_system:
            assert manager.fetch_app_service_defaults("MY_APP") == space
        mock_space.assert_called_once_with("MY_APP")
        mock_system.assert_not_called()

    def test_falls_back_to_system_function_when_app_space_empty(self):
        """No default App Space (empty dict) → fall back to the system-function
        flow and return its result."""
        manager = SnowflakeAppManager()
        system = {"database": "SYS_DB", "query_warehouse": "SYS_WH"}
        with patch.object(
            manager, "_fetch_default_app_space", return_value={}
        ), patch.object(
            manager,
            "_fetch_app_service_defaults_via_system_function",
            return_value=system,
        ) as mock_system:
            assert manager.fetch_app_service_defaults("MY_APP") == system
        mock_system.assert_called_once_with()

    @patch(EXECUTE_QUERY)
    def test_end_to_end_app_space_failure_falls_back_to_system_function(
        self, mock_execute
    ):
        """End-to-end through the public method: the App Space query errors, so
        resolution falls back to the system function using the same
        ``execute_query`` mock."""
        space_cursor = Mock()
        space_cursor.fetchone.side_effect = ProgrammingError("Unknown function")
        system_cursor = Mock()
        system_cursor.fetchone.return_value = ('{"database": "SYS_DB"}',)

        def _execute(query, *args, **kwargs):
            if "GET_DEFAULT_APP_SPACE" in query:
                return space_cursor
            return system_cursor

        mock_execute.side_effect = _execute
        result = SnowflakeAppManager().fetch_app_service_defaults("MY_APP")
        assert result == {"database": "SYS_DB"}
        queries = [call.args[0] for call in mock_execute.call_args_list]
        assert any("GET_DEFAULT_APP_SPACE" in q for q in queries)
        assert any("SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS" in q for q in queries)


class TestIsUnknownFunctionError:
    """``_is_unknown_function_error`` decides whether a failed
    ``SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS()`` call means the function is not
    yet available (→ legacy fallback) or is an unrelated failure (→ skip)."""

    def test_true_for_unknown_function_naming_the_function(self):
        from snowflake.cli._plugins.apps.manager import _is_unknown_function_error

        exc = ProgrammingError(
            "001044 (42601): SQL compilation error: Unknown function "
            "SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS"
        )
        assert _is_unknown_function_error(exc) is True

    def test_false_for_other_errors(self):
        from snowflake.cli._plugins.apps.manager import _is_unknown_function_error

        assert (
            _is_unknown_function_error(ProgrammingError("permission denied")) is False
        )

    def test_false_for_unknown_function_naming_a_different_function(self):
        from snowflake.cli._plugins.apps.manager import _is_unknown_function_error

        exc = ProgrammingError("Unknown function SYSTEM$SOMETHING_ELSE")
        assert _is_unknown_function_error(exc) is False


# ── Legacy deploy-defaults fallback tests ─────────────────────────────
# These cover the pre-``SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS()`` flow, which
# remains as a fallback for accounts that have not picked up the server change
# yet. Remove once the system function has rolled out everywhere.


class TestFetchSnowAppsParameters:
    @patch(EXECUTE_QUERY)
    def test_returns_mapped_parameters(self, mock_execute):
        cursor = Mock()
        cursor.__iter__ = Mock(
            return_value=iter(
                [
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_QUERY_WAREHOUSE",
                        "value": "MY_WH",
                        "level": "ACCOUNT",
                    },
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_BUILD_EXTERNAL_ACCESS_INTEGRATION",
                        "value": "MY_EAI",
                        "level": "ACCOUNT",
                    },
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_DESTINATION_DATABASE",
                        "value": "MY_DB",
                        "level": "ACCOUNT",
                    },
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_DESTINATION_SCHEMA",
                        "value": "MY_SCHEMA",
                        "level": "ACCOUNT",
                    },
                ]
            )
        )
        mock_execute.return_value = cursor
        result = SnowflakeAppManager().fetch_snow_apps_parameters()
        assert result == {
            "query_warehouse": "MY_WH",
            "build_eai": "MY_EAI",
            "database": "MY_DB",
            "schema": "MY_SCHEMA",
        }
        query = mock_execute.call_args[0][0]
        assert "SHOW PARAMETERS LIKE 'DEFAULT_SNOWFLAKE_APPS_%' IN USER" in query

    @patch(EXECUTE_QUERY)
    def test_ignores_compute_pool_parameters(self, mock_execute):
        """Compute pool account parameters are no longer fetched — app
        services run on server-managed compute pools."""
        cursor = Mock()
        cursor.__iter__ = Mock(
            return_value=iter(
                [
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_QUERY_WAREHOUSE",
                        "value": "MY_WH",
                        "level": "ACCOUNT",
                    },
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_BUILD_COMPUTE_POOL",
                        "value": "MY_POOL",
                        "level": "ACCOUNT",
                    },
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_SERVICE_COMPUTE_POOL",
                        "value": "SVC_POOL",
                        "level": "ACCOUNT",
                    },
                ]
            )
        )
        mock_execute.return_value = cursor
        result = SnowflakeAppManager().fetch_snow_apps_parameters()
        assert result == {"query_warehouse": "MY_WH"}
        assert "build_compute_pool" not in result
        assert "service_compute_pool" not in result

    @patch(EXECUTE_QUERY)
    def test_ignores_empty_string_values(self, mock_execute):
        cursor = Mock()
        cursor.__iter__ = Mock(
            return_value=iter(
                [
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_QUERY_WAREHOUSE",
                        "value": "MY_WH",
                        "level": "ACCOUNT",
                    },
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_BUILD_EXTERNAL_ACCESS_INTEGRATION",
                        "value": "",
                        "level": "ACCOUNT",
                    },
                ]
            )
        )
        mock_execute.return_value = cursor
        result = SnowflakeAppManager().fetch_snow_apps_parameters()
        assert result == {"query_warehouse": "MY_WH"}
        assert "build_eai" not in result

    @patch(EXECUTE_QUERY)
    def test_ignores_unknown_parameters(self, mock_execute):
        cursor = Mock()
        cursor.__iter__ = Mock(
            return_value=iter(
                [
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_UNKNOWN_PARAM",
                        "value": "FOO",
                        "level": "ACCOUNT",
                    },
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_QUERY_WAREHOUSE",
                        "value": "MY_WH",
                        "level": "ACCOUNT",
                    },
                ]
            )
        )
        mock_execute.return_value = cursor
        result = SnowflakeAppManager().fetch_snow_apps_parameters()
        assert result == {"query_warehouse": "MY_WH"}

    @patch(
        EXECUTE_QUERY,
        side_effect=ProgrammingError("permission denied"),
    )
    def test_returns_empty_dict_on_error(self, mock_execute):
        result = SnowflakeAppManager().fetch_snow_apps_parameters()
        assert result == {}

    @patch(EXECUTE_QUERY)
    def test_returns_empty_dict_when_no_params_set(self, mock_execute):
        cursor = Mock()
        cursor.__iter__ = Mock(return_value=iter([]))
        mock_execute.return_value = cursor
        result = SnowflakeAppManager().fetch_snow_apps_parameters()
        assert result == {}

    @patch(EXECUTE_QUERY)
    def test_handles_uppercase_column_names(self, mock_execute):
        cursor = Mock()
        cursor.__iter__ = Mock(
            return_value=iter(
                [
                    {
                        "KEY": "DEFAULT_SNOWFLAKE_APPS_QUERY_WAREHOUSE",
                        "VALUE": "MY_WH",
                        "LEVEL": "ACCOUNT",
                    }
                ]
            )
        )
        mock_execute.return_value = cursor
        result = SnowflakeAppManager().fetch_snow_apps_parameters()
        assert result == {"query_warehouse": "MY_WH"}

    @patch(EXECUTE_QUERY)
    def test_ignores_system_default_level_parameters(self, mock_execute):
        """Parameters with an empty level are system defaults, not explicitly
        configured values, and must be ignored even when value is non-empty."""
        cursor = Mock()
        cursor.__iter__ = Mock(
            return_value=iter(
                [
                    # level="" means Snowflake is reporting the built-in default
                    # (e.g. after ALTER ACCOUNT UNSET). Should be skipped.
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_BUILD_EXTERNAL_ACCESS_INTEGRATION",
                        "value": "SYSTEM_DEFAULT_EAI",
                        "level": "",
                    },
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_DESTINATION_DATABASE",
                        "value": "SYSTEM_DEFAULT_DB",
                        "level": "",
                    },
                    # Explicitly set at account level — should be included.
                    {
                        "key": "DEFAULT_SNOWFLAKE_APPS_QUERY_WAREHOUSE",
                        "value": "MY_WH",
                        "level": "ACCOUNT",
                    },
                ]
            )
        )
        mock_execute.return_value = cursor
        result = SnowflakeAppManager().fetch_snow_apps_parameters()
        assert result == {"query_warehouse": "MY_WH"}
        assert "build_eai" not in result
        assert "database" not in result


class TestFlattenMissingPrivileges:
    def test_authorized_returns_empty(self):
        from snowflake.cli._plugins.apps.manager import _flatten_missing_privileges

        assert _flatten_missing_privileges({"authorized": True}) == []

    def test_single_permission_node(self):
        from snowflake.cli._plugins.apps.manager import _flatten_missing_privileges

        node = {"privilege": "USAGE", "objectType": "DATABASE", "objectName": "DB"}
        assert _flatten_missing_privileges(node) == [node]

    def test_nested_all_of_and_one_of(self):
        from snowflake.cli._plugins.apps.manager import _flatten_missing_privileges

        tree = {
            "allOf": [
                {"privilege": "USAGE", "objectType": "DATABASE", "objectName": "DB"},
                {
                    "oneOf": [
                        {
                            "privilege": "CREATE STAGE",
                            "objectType": "SCHEMA",
                            "objectName": "DB.SCH",
                        }
                    ]
                },
            ]
        }
        result = _flatten_missing_privileges(tree)
        assert {n["privilege"] for n in result} == {"USAGE", "CREATE STAGE"}

    def test_non_dict_returns_empty(self):
        from snowflake.cli._plugins.apps.manager import _flatten_missing_privileges

        assert _flatten_missing_privileges(None) == []
        assert _flatten_missing_privileges("nope") == []


class TestDeployPrivilegeCheckStatements:
    def test_statements_reference_destination(self):
        from snowflake.cli._plugins.apps.manager import (
            PRIVILEGE_CHECK_OBJECT_NAME,
            _deploy_privilege_check_statements,
        )

        statements = _deploy_privilege_check_statements("APPS", "PUBLIC")
        # Exactly two statements are probed: CREATE STAGE and CREATE ARTIFACT
        # REPOSITORY, both referencing only the destination database/schema.
        assert len(statements) == 2
        assert any(s.startswith("CREATE STAGE APPS.PUBLIC.") for s in statements)
        assert any("CREATE ARTIFACT REPOSITORY APPS.PUBLIC." in s for s in statements)
        assert all(PRIVILEGE_CHECK_OBJECT_NAME in s for s in statements)
        # Statements that reference not-yet-existing objects, only need USAGE, or
        # belong to the workspace flow are intentionally excluded.
        joined = " ".join(statements)
        assert "CREATE APPLICATION SERVICE" not in joined
        assert "CREATE WORKSPACE" not in joined
        assert "SHOW" not in joined

    def test_personal_database_is_quoted(self):
        from snowflake.cli._plugins.apps.manager import (
            _deploy_privilege_check_statements,
        )

        statements = _deploy_privilege_check_statements(
            "USER$first.last@snowflake.com", "PUBLIC"
        )
        # Personal database names contain characters illegal in unquoted
        # identifiers and must be quoted so EXPLAIN_PRIVILEGES can parse them.
        assert all('"USER$first.last@snowflake.com".PUBLIC.' in s for s in statements)


class TestFilterAccessibleRemoteDefaults:
    """Direct tests for the account-default privilege check that protects deploy
    and setup from targeting a destination the current role cannot use."""

    def _manager(self, *, role="ENGINEER", missing=None, side_effect=None):
        manager = Mock()
        manager.current_role.return_value = role
        if side_effect is not None:
            manager.get_missing_privileges.side_effect = side_effect
        else:
            manager.get_missing_privileges.return_value = missing or []
        return manager

    def test_no_database_returns_params_unchanged(self):
        from snowflake.cli._plugins.apps.manager import (
            _filter_accessible_remote_defaults,
        )

        params = {"query_warehouse": "WH"}
        manager = self._manager()
        assert _filter_accessible_remote_defaults(manager, params) == params
        manager.get_missing_privileges.assert_not_called()

    @patch(MANAGER_CLI_CONSOLE)
    def test_no_missing_privileges_returns_params_unchanged(self, mock_console):
        from snowflake.cli._plugins.apps.manager import (
            _filter_accessible_remote_defaults,
        )

        params = {"database": "DB", "schema": "SCH", "query_warehouse": "WH"}
        manager = self._manager(missing=[])
        result = _filter_accessible_remote_defaults(manager, params)
        assert result == params
        mock_console.warning.assert_not_called()
        # A step message announces the privilege-check phase to the user.
        mock_console.step.assert_called_once()
        assert "Checking deploy privileges" in mock_console.step.call_args[0][0]
        assert "DB.SCH" in mock_console.step.call_args[0][0]
        # Every representative deploy statement is probed for the active role.
        assert manager.get_missing_privileges.call_count == 2
        for call in manager.get_missing_privileges.call_args_list:
            assert call.args[1] == "ENGINEER"

    @patch(MANAGER_CLI_CONSOLE)
    def test_verbose_logs_per_statement_and_summary(self, mock_console, caplog):
        import logging

        from snowflake.cli._plugins.apps.manager import (
            _filter_accessible_remote_defaults,
        )

        manager = self._manager(
            missing=[
                {
                    "privilege": "CREATE STAGE",
                    "objectType": "SCHEMA",
                    "objectName": "DB.SCH",
                }
            ]
        )
        params = {"database": "DB", "schema": "SCH"}
        with caplog.at_level(
            logging.INFO, logger="snowflake.cli._plugins.apps.manager"
        ):
            _filter_accessible_remote_defaults(manager, params)
        messages = "\n".join(r.getMessage() for r in caplog.records)
        # Per-statement results and a final summary are emitted at INFO so they
        # surface under --verbose.
        assert "Privilege check: missing" in messages
        assert "Privilege check failed" in messages
        assert "CREATE STAGE on SCHEMA DB.SCH" in messages

    @patch(MANAGER_CLI_CONSOLE)
    def test_missing_privileges_drops_destination(self, mock_console):
        from snowflake.cli._plugins.apps.manager import (
            _filter_accessible_remote_defaults,
        )

        manager = self._manager(
            missing=[
                {
                    "privilege": "CREATE ARTIFACT REPOSITORY",
                    "objectType": "SCHEMA",
                    "objectName": "DB.SCH",
                }
            ]
        )
        params = {"database": "DB", "schema": "SCH", "query_warehouse": "WH"}
        result = _filter_accessible_remote_defaults(manager, params)
        assert result == {"query_warehouse": "WH"}
        mock_console.warning.assert_called_once()
        warning = mock_console.warning.call_args[0][0]
        # The warning names the destination and feature, not the specific grants
        # (those are only in the verbose INFO logs).
        assert "Snowflake App Runtime" in warning
        assert "'DB.SCH'" in warning
        assert "CREATE ARTIFACT REPOSITORY" not in warning

    @patch(MANAGER_CLI_CONSOLE)
    def test_all_probes_error_drops_destination(self, mock_console):
        from snowflake.cli._plugins.apps.manager import (
            _filter_accessible_remote_defaults,
        )

        manager = self._manager(side_effect=ProgrammingError("cannot resolve"))
        params = {"database": "DB", "schema": "SCH"}
        result = _filter_accessible_remote_defaults(manager, params)
        assert result == {}
        mock_console.warning.assert_called_once()
        assert "'DB.SCH'" in mock_console.warning.call_args[0][0]

    @patch(MANAGER_CLI_CONSOLE)
    def test_any_probe_error_drops_destination(self, mock_console):
        from snowflake.cli._plugins.apps.manager import (
            _filter_accessible_remote_defaults,
        )

        # A probe error means the role cannot analyze/resolve the destination,
        # so the check fails even if another statement reports no missing grants.
        manager = Mock()
        manager.current_role.return_value = "ENGINEER"
        manager.get_missing_privileges.side_effect = [
            ProgrammingError("requires access on all objects"),
            [],
        ]
        params = {"database": "DB", "schema": "SCH"}
        result = _filter_accessible_remote_defaults(manager, params)
        assert result == {}
        mock_console.warning.assert_called_once()
        assert "'DB.SCH'" in mock_console.warning.call_args[0][0]

    @patch(MANAGER_CLI_CONSOLE)
    def test_missing_schema_defaults_to_public(self, mock_console):
        from snowflake.cli._plugins.apps.manager import (
            _deploy_privilege_check_statements,
            _filter_accessible_remote_defaults,
        )

        manager = self._manager(missing=[])
        params = {"database": "DB"}
        _filter_accessible_remote_defaults(manager, params)
        probed = manager.get_missing_privileges.call_args_list[0].args[0]
        assert "DB.PUBLIC." in probed
        # Sanity check the statement set is the deploy set.
        assert probed in _deploy_privilege_check_statements("DB", "PUBLIC")

    @patch(MANAGER_CLI_CONSOLE)
    def test_does_not_mutate_input_params(self, mock_console):
        from snowflake.cli._plugins.apps.manager import (
            _filter_accessible_remote_defaults,
        )

        params = {"database": "DB", "schema": "SCH"}
        manager = self._manager(side_effect=ProgrammingError("cannot resolve"))
        _filter_accessible_remote_defaults(manager, params)
        assert params == {"database": "DB", "schema": "SCH"}


# ── _resolve_deploy_defaults tests ────────────────────────────────────


def _mock_connection_context(warehouse=None, database=None, schema=None):
    ctx = Mock()
    ctx.connection_context.warehouse = warehouse
    ctx.connection_context.database = database
    ctx.connection_context.schema = schema
    return ctx


class TestResolveDeployDefaults:
    def _make_entity(
        self,
        *,
        query_warehouse=None,
        build_compute_pool=None,
        service_compute_pool=None,
        build_eai=None,
        service_eai=None,
        artifact_repository=None,
        database="TEST_DB",
        schema="TEST_SCHEMA",
        app_name="MY_APP",
    ):
        entity = Mock()
        fqn = Mock(database=database, schema=schema)
        fqn.name = app_name
        entity.fqn = fqn
        entity.query_warehouse = query_warehouse
        entity.build_compute_pool = (
            Mock(name_attr=build_compute_pool) if build_compute_pool else None
        )
        if build_compute_pool:
            entity.build_compute_pool.name = build_compute_pool
        entity.service_compute_pool = (
            Mock(name_attr=service_compute_pool) if service_compute_pool else None
        )
        if service_compute_pool:
            entity.service_compute_pool.name = service_compute_pool
        entity.build_eai = Mock(name_attr=build_eai) if build_eai else None
        if build_eai:
            entity.build_eai.name = build_eai
        entity.service_eai = Mock(name_attr=service_eai) if service_eai else None
        if service_eai:
            entity.service_eai.name = service_eai
        entity.artifact_repository = None
        if artifact_repository:
            entity.artifact_repository = Mock()
            entity.artifact_repository.name = artifact_repository
            entity.artifact_repository.database = None
            entity.artifact_repository.schema_ = None
        return entity

    @patch(FETCH_APP_SERVICE_DEFAULTS, return_value={})
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    def test_yml_values_take_precedence(self, mock_ctx, mock_params):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity(
            query_warehouse="YML_WH",
            build_compute_pool="YML_POOL",
            service_compute_pool="YML_SVC_POOL",
            build_eai="YML_EAI",
            service_eai="YML_SERVICE_EAI",
        )
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["query_warehouse"] == "YML_WH"
        assert result["build_compute_pool"] == "YML_POOL"
        assert result["service_compute_pool"] == "YML_SVC_POOL"
        assert result["build_eai"] == "YML_EAI"
        assert result["service_eai"] == "YML_SERVICE_EAI"

    @patch(FETCH_APP_SERVICE_DEFAULTS, return_value={})
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    def test_calls_fetch_app_service_defaults(self, mock_ctx, mock_params):
        """The app name is passed without any span plumbing."""
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity()
        _resolve_deploy_defaults(entity, SnowflakeAppManager())
        mock_params.assert_called_once_with("MY_APP")

    @patch.object(SnowflakeAppManager, "get_personal_database", return_value=None)
    @patch(EXECUTE_QUERY)
    def test_fetch_span_nests_under_deploy_resolve_defaults(
        self, mock_execute, mock_personal_db
    ):
        """End-to-end through the real ``_resolve_deploy_defaults`` wrapped in the
        span the deploy command opens: the (real) fetch span must nest under
        ``snowflake_app.deploy.resolve_defaults``. A hardcoded prefix would not
        satisfy the ``PARENT_KEY`` assertion.

        The App Space lookup returns no row here, so resolution exercises the
        ``fetch_app_service_defaults`` (system-function) span."""
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        space_cursor = Mock()
        space_cursor.fetchone.return_value = None
        system_cursor = Mock()
        system_cursor.fetchone.return_value = ('{"database": "MY_DB"}',)

        def _execute(query, *args, **kwargs):
            if "GET_DEFAULT_APP_SPACE" in query:
                return space_cursor
            return system_cursor

        mock_execute.side_effect = _execute

        entity = self._make_entity()
        _reset_command_metrics()
        metrics = get_cli_context_manager().metrics
        with metrics.span("snowflake_app.deploy.resolve_defaults"):
            _resolve_deploy_defaults(entity, SnowflakeAppManager(), app_name="MY_APP")

        span = _get_completed_span(
            "snowflake_app.deploy.resolve_defaults.fetch_app_service_defaults"
        )
        assert (
            span[CLIMetricsSpan.PARENT_KEY] == "snowflake_app.deploy.resolve_defaults"
        )
        space_span = _get_completed_span(
            "snowflake_app.deploy.resolve_defaults.fetch_default_app_space"
        )
        assert (
            space_span[CLIMetricsSpan.PARENT_KEY]
            == "snowflake_app.deploy.resolve_defaults"
        )

    @patch(
        FETCH_APP_SERVICE_DEFAULTS,
        return_value={
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
        },
    )
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    def test_parameters_fill_gaps(self, mock_ctx, mock_params):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity(database=None, schema=None)
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["query_warehouse"] == "PARAM_WH"
        assert result["build_eai"] == "PARAM_EAI"
        assert result["service_eai"] is None
        assert result["database"] == "PARAM_DB"
        assert result["schema"] == "PARAM_SCHEMA"
        # Compute pools are never supplied by account parameters; with no
        # snowflake.yml values they stay unset (server-managed).
        assert result["build_compute_pool"] is None
        assert result["service_compute_pool"] is None

    @patch(
        FETCH_APP_SERVICE_DEFAULTS,
        return_value={"database": "SPACE_DB", "schema": "MY_APP"},
    )
    @patch(
        GET_CLI_CONTEXT,
        return_value=_mock_connection_context(database="CONN_DB", schema="CONN_SCHEMA"),
    )
    @patch("snowflake.cli.api.cli_global_context.get_cli_context")
    def test_app_space_location_beats_connection_defaults(
        self, mock_fqn_ctx, mock_ctx, mock_params
    ):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        mock_fqn_ctx.return_value.connection = Mock(
            user="TESTUSER", database="CONN_DB", schema="CONN_SCHEMA"
        )
        entity = self._make_entity(database=None, schema=None)
        entity.fqn = FQN(database=None, schema=None, name="MY_APP")

        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())

        assert result["database"] == "SPACE_DB"
        assert result["schema"] == "MY_APP"

    @patch(
        FETCH_APP_SERVICE_DEFAULTS,
        return_value={"query_warehouse": "PARAM_WH", "build_eai": "PARAM_EAI"},
    )
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    def test_yml_beats_params_beats_session(self, mock_ctx, mock_params):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity(
            query_warehouse="YML_WH",
        )
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["query_warehouse"] == "YML_WH"  # yml wins over param
        assert result["build_eai"] == "PARAM_EAI"  # param fills gap
        assert result["service_eai"] is None

    @patch(
        FETCH_APP_SERVICE_DEFAULTS,
        return_value={"database": "SPACE_DB", "schema": "MY_APP"},
    )
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    def test_preserves_yml_database_and_schema(self, mock_ctx, mock_params):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity(database="MY_DB", schema="MY_SCHEMA")
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["database"] == "MY_DB"
        assert result["schema"] == "MY_SCHEMA"

    @patch(FETCH_APP_SERVICE_DEFAULTS, return_value={})
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    @patch("snowflake.cli.api.cli_global_context.get_cli_context")
    def test_bare_user_dollar_in_yml_is_expanded(
        self, mock_fqn_ctx, mock_ctx, mock_params
    ):
        """A bare ``USER$`` database configured in snowflake.yml is expanded to
        the caller's personal database via ``FQN.using_context()`` -- the same
        built-in expansion other CLI commands rely on."""
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        mock_fqn_ctx.return_value.connection = Mock(
            user="TESTUSER", database=None, schema=None
        )
        entity = self._make_entity(schema="PUBLIC")
        entity.fqn = FQN(database="USER$", schema="PUBLIC", name="MY_APP")
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["database"] == "USER$TESTUSER"

    @patch(FETCH_APP_SERVICE_DEFAULTS, return_value={})
    @patch(
        GET_CLI_CONTEXT,
        return_value=_mock_connection_context(
            warehouse="CONN_WH", database="CONN_DB", schema="CONN_SCHEMA"
        ),
    )
    def test_session_fills_gaps_after_params(self, mock_ctx, mock_params):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity(database=None, schema=None)
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["query_warehouse"] == "CONN_WH"
        assert result["database"] == "CONN_DB"
        assert result["schema"] == "CONN_SCHEMA"

    @patch(
        FETCH_APP_SERVICE_DEFAULTS,
        return_value={"query_warehouse": "PARAM_WH", "database": "PARAM_DB"},
    )
    @patch(
        GET_CLI_CONTEXT,
        return_value=_mock_connection_context(warehouse="CONN_WH"),
    )
    def test_params_beat_session(self, mock_ctx, mock_params):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity(database=None, schema=None)
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["query_warehouse"] == "PARAM_WH"  # param beats session
        assert result["database"] == "PARAM_DB"

    @patch(FETCH_APP_SERVICE_DEFAULTS, return_value={})
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    def test_returns_none_when_no_source_provides_value(self, mock_ctx, mock_params):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity()
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["build_compute_pool"] is None
        assert result["service_compute_pool"] is None
        assert result["build_eai"] is None
        assert result["service_eai"] is None

    @patch(FETCH_APP_SERVICE_DEFAULTS, return_value={})
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    def test_artifact_repository_defaults_to_app_name_repo(self, mock_ctx, mock_params):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity(app_name="MY_APP")
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["artifact_repository"] == "MY_APP_REPO"

    @patch(FETCH_APP_SERVICE_DEFAULTS, return_value={})
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    def test_explicit_artifact_repository_takes_precedence(self, mock_ctx, mock_params):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity(artifact_repository="CUSTOM_REPO")
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["artifact_repository"] == "CUSTOM_REPO"

    @patch(FETCH_APP_SERVICE_DEFAULTS, return_value={})
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    def test_explicit_app_name_overrides_fqn_for_default_repo(
        self, mock_ctx, mock_params
    ):
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity(app_name="ENTITY_NAME")
        result = _resolve_deploy_defaults(
            entity, SnowflakeAppManager(), app_name="OVERRIDE_NAME"
        )
        assert result["artifact_repository"] == "OVERRIDE_NAME_REPO"

    @patch(FETCH_APP_SERVICE_DEFAULTS, return_value={"database": "USER$MYUSER"})
    @patch(GET_CLI_CONTEXT, return_value=_mock_connection_context())
    def test_server_resolved_personal_database_is_used(self, mock_ctx, mock_params):
        """The server applies the personal-database fallback itself, so a
        personal database returned by ``fetch_app_service_defaults`` flows
        straight through as the resolved database without any CLI-side probing."""
        from snowflake.cli._plugins.apps.manager import _resolve_deploy_defaults

        entity = self._make_entity(database=None, schema=None)
        result = _resolve_deploy_defaults(entity, SnowflakeAppManager())
        assert result["database"] == "USER$MYUSER"


# ── fetch_account_capabilities tests ──────────────────────────────────


class TestAccountCapabilities:
    """Each capability reflects one parameter from the bootstrap payload."""

    _NONE_SUPPORTED = {
        "serverless": False,
        "python": False,
        "python-serverless": False,
        "streamlit-serverless": False,
    }

    @staticmethod
    def _bootstrap_cursor(parameters):
        cursor = Mock()
        cursor.fetchone.return_value = (
            json.dumps(
                {
                    "clientParamsInfo": [
                        {"name": name, "value": value}
                        for name, value in parameters.items()
                    ]
                }
            ),
        )
        return cursor

    @patch(EXECUTE_QUERY)
    def test_reads_all_capabilities_from_one_bootstrap_request(self, mock_execute):
        mock_execute.return_value = self._bootstrap_cursor(
            {
                "FEATURE_APPLICATION_SERVICE_COMPUTE_RESOURCE_SERVERLESS": "ENABLED",
                "ENABLE_APP_SERVICE_PYTHON_RUNTIME_MANAGED_COMPUTE_POOL": True,
                "ENABLE_APP_SERVICE_PYTHON_RUNTIME_SERVERLESS": False,
                "ENABLE_APP_SERVICE_STREAMLIT_SERVERLESS": True,
            }
        )
        assert SnowflakeAppManager().fetch_account_capabilities() == {
            "serverless": True,
            "python": True,
            "python-serverless": False,
            "streamlit-serverless": True,
        }
        mock_execute.assert_called_once_with(
            "call system$bootstrap_data_request('CLIENT_PARAMS_INFO')"
        )

    @pytest.mark.parametrize(
        "value, supported",
        [
            ("ENABLED", True),
            ("ENABLED_PUBLIC_PREVIEW", True),
            ("DISABLED", False),
            ("DISABLED_PRIVATE_PREVIEW", False),
        ],
    )
    @patch(EXECUTE_QUERY)
    def test_serverless_follows_feature_parameter(self, mock_execute, value, supported):
        mock_execute.return_value = self._bootstrap_cursor(
            {"FEATURE_APPLICATION_SERVICE_COMPUTE_RESOURCE_SERVERLESS": value}
        )
        capabilities = SnowflakeAppManager().fetch_account_capabilities()
        assert capabilities["serverless"] is supported

    @pytest.mark.parametrize(
        "value, supported",
        [(True, True), ("true", True), (False, False), ("false", False)],
    )
    @patch(EXECUTE_QUERY)
    def test_python_follows_boolean_parameter(self, mock_execute, value, supported):
        mock_execute.return_value = self._bootstrap_cursor(
            {"ENABLE_APP_SERVICE_PYTHON_RUNTIME_MANAGED_COMPUTE_POOL": value}
        )
        capabilities = SnowflakeAppManager().fetch_account_capabilities()
        assert capabilities["python"] is supported

    @patch(EXECUTE_QUERY)
    def test_missing_parameters_are_unsupported(self, mock_execute):
        mock_execute.return_value = self._bootstrap_cursor({})
        capabilities = SnowflakeAppManager().fetch_account_capabilities()
        assert capabilities == self._NONE_SUPPORTED

    @patch(EXECUTE_QUERY, side_effect=ProgrammingError("denied"))
    def test_unsupported_when_payload_cannot_be_read(self, mock_execute):
        capabilities = SnowflakeAppManager().fetch_account_capabilities()
        assert capabilities == self._NONE_SUPPORTED

    @pytest.mark.parametrize("row", [None, ("not json",)])
    @patch(EXECUTE_QUERY)
    def test_unsupported_when_payload_is_unparsable(self, mock_execute, row):
        mock_execute.return_value.fetchone.return_value = row
        capabilities = SnowflakeAppManager().fetch_account_capabilities()
        assert capabilities == self._NONE_SUPPORTED


# ── CLI command tests ─────────────────────────────────────────────────


@pytest.fixture
def no_existing_app_service():
    """Make ``snow app setup``'s existing-app check find nothing.

    These setup tests replace ``SnowflakeAppManager`` with a ``MagicMock``, whose
    ``app_service_exists`` would otherwise return a truthy mock.
    """
    with patch(
        "snowflake.cli._plugins.apps.commands._app_service_exists",
        return_value=False,
    ):
        yield


@pytest.mark.usefixtures("no_existing_app_service")
class TestSetupCommand:
    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_init_creates_file(self, mock_mgr_cls, mock_gen, runner, tmp_path):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
        }
        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            assert (
                "Initialized Snowflake App Runtime project in app.yml" in result.output
            )
            assert (tmp_path / "app.yml").exists()
            assert not (tmp_path / "snowflake.yml").exists()

        resolved = mock_gen.call_args[0][1]
        mock_mgr.fetch_app_service_defaults.assert_called_once_with("my_app")
        assert resolved["database"] == "PARAM_DB"
        assert resolved["warehouse"] == "PARAM_WH"
        assert resolved["build_eai"] == "PARAM_EAI"
        assert "build_compute_pool" not in resolved
        assert "service_compute_pool" not in resolved
        # A regular destination defaults to a temporary stage, resolved at
        # deploy time; setup does not probe workspace privileges.
        assert mock_gen.call_args.kwargs["use_workspace"] is False
        mock_mgr.role_can_create_workspace.assert_not_called()

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_skips_existing_app_yml(self, mock_mgr_cls, mock_gen, runner, tmp_path):
        """An existing app.yml is left untouched (no overwrite)."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }
        mock_mgr.role_can_create_workspace.return_value = True

        with change_directory(tmp_path):
            (tmp_path / "app.yml").write_text("version: 2\nname: EXISTING\n")
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            assert "app.yml already exists" in result.output
            assert (tmp_path / "app.yml").read_text() == (
                "version: 2\nname: EXISTING\n"
            )
        mock_gen.assert_not_called()

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_dry_run_writes_no_manifest(self, mock_mgr_cls, mock_gen, runner, tmp_path):
        """A dry run resolves config but writes no file."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }
        mock_mgr.role_can_create_workspace.return_value = True

        with change_directory(tmp_path):
            result = runner.invoke(
                ["app", "setup", "--app-name", "my_app", "--dry-run"]
            )
            assert result.exit_code == 0, result.output
            assert not (tmp_path / "app.yml").exists()

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_end_to_end_produces_valid_v2_manifest(
        self, mock_mgr_cls, runner, tmp_path
    ):
        """Without mocking the generator, setup writes a manifest that loads
        back as a v2 ``AppYmlDefinition``."""
        import yaml
        from snowflake.cli._plugins.apps.app_yml import AppYmlDefinition

        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
        }
        mock_mgr.role_can_create_workspace.return_value = True

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            written = (tmp_path / "app.yml").read_text()

        model = AppYmlDefinition(**yaml.safe_load(written))
        assert model.version == 2
        assert model.name == "MY_APP"
        assert model.database == "PARAM_DB"
        assert model.query_warehouse == "PARAM_WH"
        # Code storage is omitted from the manifest and resolved at deploy time.
        assert model.code_workspace is None
        assert model.code_stage is None

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_setup_records_spans(self, mock_mgr_cls, mock_gen, runner, tmp_path):
        """``snow app setup`` wraps its work in a top-level
        ``snowflake_app.setup`` span and records child spans for each
        instrumented phase, including the personal-database lookup and the
        manifest write."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        with change_directory(tmp_path):
            _reset_command_metrics()
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output

            setup_span = _get_completed_span("snowflake_app.setup")
            resolve_span = _get_completed_span("snowflake_app.setup.resolve_defaults")
            personal_db_span = _get_completed_span(
                "snowflake_app.setup.get_personal_database"
            )
            existing_app_span = _get_completed_span(
                "snowflake_app.setup.check_existing_app_service"
            )
            write_span = _get_completed_span("snowflake_app.setup.write_manifest")

            # Child spans live underneath the top-level setup span.
            setup_span_id = setup_span[CLIMetricsSpan.ID_KEY]
            assert resolve_span[CLIMetricsSpan.PARENT_ID_KEY] == setup_span_id
            assert personal_db_span[CLIMetricsSpan.PARENT_ID_KEY] == setup_span_id
            assert existing_app_span[CLIMetricsSpan.PARENT_ID_KEY] == setup_span_id
            assert write_span[CLIMetricsSpan.PARENT_ID_KEY] == setup_span_id

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_dry_run_skips_write_manifest_span(self, mock_mgr_cls, runner, tmp_path):
        """A dry run resolves defaults but writes nothing, so the
        ``snowflake_app.setup.write_manifest`` span must not be recorded while
        the surrounding spans still are."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        with change_directory(tmp_path):
            _reset_command_metrics()
            result = runner.invoke(
                ["app", "setup", "--app-name", "my_app", "--dry-run"]
            )
            assert result.exit_code == 0, result.output

            _get_completed_span("snowflake_app.setup")
            _get_completed_span("snowflake_app.setup.resolve_defaults")
            _get_completed_span("snowflake_app.setup.get_personal_database")

            recorded = {
                span[CLIMetricsSpan.NAME_KEY]
                for span in get_cli_context_manager().metrics.completed_spans
            }
            assert "snowflake_app.setup.write_manifest" not in recorded

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        # "é" is U+00E9: 0xE9 in cp1252, 0xC3 0xA9 in UTF-8.
        return_value="version: 2\nlabel: é\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_init_writes_definition_as_utf8_by_default(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """Without cli.encoding.file_io configured, ``snow app setup`` writes
        app.yml as UTF-8 (not the platform code page)."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output

        data = (tmp_path / "app.yml").read_bytes()
        assert b"\xc3\xa9" in data  # UTF-8 encoding of "é"
        assert b"\xe9" not in data  # not the cp1252 single-byte form

    @patch("snowflake.cli._plugins.apps.commands.get_file_io_encoding")
    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\nlabel: é\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_init_write_honors_file_io_encoding_setting(
        self, mock_mgr_cls, mock_gen, mock_encoding, runner, tmp_path
    ):
        """An explicit cli.encoding.file_io setting takes precedence over the
        UTF-8 default when ``snow app setup`` writes app.yml."""
        mock_encoding.return_value = "cp1252"
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output

        data = (tmp_path / "app.yml").read_bytes()
        assert b"\xe9" in data  # cp1252 single-byte encoding of "é"
        assert b"\xc3\xa9" not in data  # not the UTF-8 form

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_init_uses_current_directory_name_when_app_name_not_provided(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
        }

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup"])
            assert result.exit_code == 0, result.output

        assert mock_gen.call_args[0][0] == tmp_path.name

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_init_normalizes_derived_directory_name(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }
        project_dir = tmp_path / "my app-name!@#"
        project_dir.mkdir()

        with change_directory(project_dir):
            result = runner.invoke(["app", "setup"])

        assert result.exit_code == 0, result.output
        assert mock_gen.call_args[0][0] == "my_app_name"

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_init_rejects_empty_normalized_directory_name(
        self, mock_mgr_cls, runner, tmp_path
    ):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }
        invalid_project = tmp_path / "!@#"
        invalid_project.mkdir()

        with change_directory(invalid_project):
            result = runner.invoke(["app", "setup"])

        assert result.exit_code == 1
        assert "Could not derive app name from the current directory." in result.output

    def test_init_skips_when_file_exists(self, runner, tmp_path):
        (tmp_path / "app.yml").write_text("existing content")
        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            assert "already exists" in result.output

    def test_init_skips_when_snowflake_yml_exists(self, runner, tmp_path):
        """A snowflake.yml project is already initialized. Writing app.yml would
        silently take precedence over it at deploy time, so setup leaves it
        alone."""
        (tmp_path / "snowflake.yml").write_text("definition_version: '2'\n")
        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            assert "snowflake.yml already exists" in result.output
            assert not (tmp_path / "app.yml").exists()

    def test_init_rejects_invalid_explicit_app_name(self, runner, tmp_path):
        """``--app-name`` with characters outside ``[a-zA-Z0-9_]`` is rejected.

        Validation happens at the top of ``snowflake_app_setup`` (the
        ``re.fullmatch`` guard), strictly before ``fetch_app_service_defaults``,
        so no manager mock is required.
        """
        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "bad-name!"])

        assert result.exit_code == 1
        assert "Invalid app name 'bad-name!'" in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_dry_run_does_not_create_file(self, mock_mgr_cls, runner, tmp_path):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                ["app", "setup", "--app-name", "my_app", "--dry-run"]
            )
            assert result.exit_code == 0, result.output
            assert not (tmp_path / "app.yml").exists()
            assert "PARAM_DB" in result.output
            assert "PARAM_WH" in result.output

    @patch("snowflake.cli._plugins.apps.commands.get_connection_dict", return_value={})
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_dry_run_keeps_error_output_but_exits_zero(
        self, mock_mgr_cls, _mock_get_connection_dict, runner, tmp_path
    ):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
        }
        mock_mgr.get_personal_database.return_value = None

        with change_directory(tmp_path):
            result = runner.invoke(
                ["app", "setup", "--app-name", "my_app", "--dry-run"]
            )

        assert result.exit_code == 0, result.output
        assert "Missing warehouse. Provide --warehouse" in result.output
        assert not (tmp_path / "app.yml").exists()

    @patch("snowflake.cli._plugins.apps.commands.get_connection_dict", return_value={})
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_setup_still_exits_nonzero_on_missing_required_values(
        self, mock_mgr_cls, _mock_get_connection_dict, runner, tmp_path
    ):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
        }
        mock_mgr.get_personal_database.return_value = None

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])

        assert result.exit_code == 1
        assert "Missing warehouse. Provide --warehouse" in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_dry_run_omits_missing_build_eai(self, mock_mgr_cls, runner, tmp_path):
        """``--build-eai`` is optional: when no value is resolved the dry-run
        output should not emit the ``build_eai`` line (which would otherwise
        display ``build_eai: None  (missing)`` and imply it is required)."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            # no build_eai
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                ["app", "setup", "--app-name", "my_app", "--dry-run"]
            )
            assert result.exit_code == 0, result.output
            assert "build_eai" not in result.output
            assert "missing" not in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_dry_run_json_output(self, mock_mgr_cls, runner, tmp_path):
        import json as json_mod

        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--dry-run",
                    "--format",
                    "json",
                ]
            )
            assert result.exit_code == 0, result.output
            parsed = json_mod.loads(result.output)
            assert parsed["success"] is False
            assert parsed["database"] == "PARAM_DB"
            assert parsed["warehouse"] == "PARAM_WH"
            assert parsed["build_eai"] == "PARAM_EAI"
            assert "build_compute_pool" not in parsed
            assert "service_compute_pool" not in parsed

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_success_json_includes_resolved_values(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        import json as json_mod

        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--format",
                    "json",
                ]
            )
            assert result.exit_code == 0, result.output
            parsed = json_mod.loads(result.output)
            assert parsed["success"] is True
            assert parsed["database"] == "PARAM_DB"
            assert parsed["warehouse"] == "PARAM_WH"

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_success_prints_resolved_values_in_default_format(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            assert "database: PARAM_DB" in result.output
            assert "warehouse: PARAM_WH" in result.output
            assert "build_compute_pool" not in result.output
            assert "service_compute_pool" not in result.output

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_flags_beat_parameters(self, mock_mgr_cls, mock_gen, runner, tmp_path):
        """CLI flags should override Snowflake App Runtime parameters."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "build_eai": "PARAM_EAI",
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--build-eai",
                    "FLAG_EAI",
                ]
            )
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert resolved["build_eai"] == "FLAG_EAI"
        # These come from params since no flag overrides them
        assert resolved["database"] == "PARAM_DB"
        assert resolved["warehouse"] == "PARAM_WH"

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_warehouse_flag_beats_account_param(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """--warehouse CLI flag should override the account parameter and show 'user input' provenance."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--warehouse",
                    "MY_WAREHOUSE",
                ]
            )
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert resolved["warehouse"] == "MY_WAREHOUSE"
        assert "warehouse: MY_WAREHOUSE  (user input)" in result.output

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_database_flag_beats_account_param(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """--database CLI flag should override the account parameter and show 'user input' provenance."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--database",
                    "MY_DATABASE",
                    "--schema",
                    "MY_SCHEMA",
                ]
            )
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert resolved["database"] == "MY_DATABASE"
        assert "database: MY_DATABASE  (user input)" in result.output

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_database_without_schema_is_rejected(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """Specifying --database without --schema should fail with a clear error."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--database",
                    "MY_DATABASE",
                ]
            )
            assert result.exit_code != 0
            assert "--schema is required when --database is specified" in result.output
        # The validation must fail before any snowflake.yml is generated.
        mock_gen.assert_not_called()

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_schema_without_database_is_allowed(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """Specifying --schema without --database is allowed; the database is
        resolved from account parameters or the connection as usual."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--schema",
                    "MY_SCHEMA",
                ]
            )
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert resolved["schema"] == "MY_SCHEMA"
        assert resolved["database"] == "PARAM_DB"

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_schema_flag_beats_account_param(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """--schema CLI flag should override the account parameter and show 'user input' provenance."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--schema",
                    "MY_SCHEMA",
                ]
            )
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert resolved["schema"] == "MY_SCHEMA"
        assert "schema: MY_SCHEMA  (user input)" in result.output

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_all_three_flags_beat_account_params(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """--warehouse, --database, and --schema flags should all override account parameters."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--warehouse",
                    "MY_WH",
                    "--database",
                    "MY_DB",
                    "--schema",
                    "MY_SCHEMA",
                ]
            )
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert resolved["warehouse"] == "MY_WH"
        assert resolved["database"] == "MY_DB"
        assert resolved["schema"] == "MY_SCHEMA"

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_warehouse_flag_satisfies_missing_warehouse_requirement(
        self, mock_mgr_cls, runner, tmp_path
    ):
        """--warehouse should prevent the 'Missing warehouse' error even when
        no account parameter or connection default is configured."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--warehouse",
                    "EXPLICIT_WH",
                ]
            )
            assert result.exit_code == 0, result.output
            assert "Missing warehouse" not in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_database_flag_satisfies_missing_database_requirement(
        self, mock_mgr_cls, runner, tmp_path
    ):
        """--database should prevent the 'Missing database' error even when
        no account parameter, personal DB, or connection default is configured."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.get_personal_database.return_value = None
        mock_mgr.fetch_app_service_defaults.return_value = {
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--database",
                    "EXPLICIT_DB",
                    "--schema",
                    "EXPLICIT_SCHEMA",
                ]
            )
            assert result.exit_code == 0, result.output
            assert "Missing database" not in result.output

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_setup_shows_parameter_provenance(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """Resolved values from Snowflake App Runtime parameters should show 'account parameter' provenance."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            assert "account parameter" in result.output

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_personal_db_default_and_public_schema(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """When no param/session db is set, fall back to the personal DB and PUBLIC schema."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
        }
        mock_mgr.get_personal_database.return_value = "USER$MYUSER"

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert resolved["database"] == "USER$MYUSER"
        assert resolved["schema"] == "PUBLIC"
        assert mock_gen.call_args.kwargs["use_workspace"] is True

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.get_connection_dict")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_setup_reports_temporary_stage_for_regular_db(
        self, mock_mgr_cls, mock_get_conn, mock_gen, runner, tmp_path
    ):
        """A regular database defaults to a temporary stage, resolved at deploy
        time; setup omits code storage from the manifest and never probes
        CREATE WORKSPACE privileges."""
        mock_get_conn.return_value = {"database": "CONN_DB"}
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
        }
        mock_mgr.get_personal_database.return_value = None

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            assert "temporary stage" in result.output

        assert mock_gen.call_args.kwargs["use_workspace"] is False
        mock_mgr.role_can_create_workspace.assert_not_called()

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.get_connection_dict")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_setup_reports_temporary_workspace_for_personal_db(
        self, mock_mgr_cls, mock_get_conn, mock_gen, runner, tmp_path
    ):
        """A personal database defaults to a temporary workspace (stages are
        unsupported there), resolved at deploy time and never probed."""
        mock_get_conn.return_value = {"database": "USER$SOMEONE"}
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "schema": "PUBLIC",
            "query_warehouse": "PARAM_WH",
            "build_eai": "PARAM_EAI",
        }
        mock_mgr.get_personal_database.return_value = None

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            assert "temporary workspace" in result.output

        assert mock_gen.call_args.kwargs["use_workspace"] is True
        mock_mgr.role_can_create_workspace.assert_not_called()

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_setup_skips_workspace_privilege_check_for_personal_db(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """A personal database always uses a workspace (stages unsupported), so
        setup does not probe CREATE WORKSPACE privileges."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "USER$MYUSER",
            "schema": "PUBLIC",
            "query_warehouse": "PARAM_WH",
        }

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output

        assert mock_gen.call_args.kwargs["use_workspace"] is True
        mock_mgr.role_can_create_workspace.assert_not_called()

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.get_connection_dict")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_setup_uses_workspace_when_session_database_is_personal(
        self, mock_mgr_cls, mock_get_conn, mock_gen, runner, tmp_path
    ):
        """A personal database resolved from the session (not the personal-DB
        default tier, e.g. because ``get_personal_database`` returned ``None``)
        must still emit ``code_workspace`` — personal databases never support
        stages."""
        mock_get_conn.return_value = {"database": "USER$SNOTEBAERT"}
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "schema": "PUBLIC",
            "query_warehouse": "PARAM_WH",
        }
        mock_mgr.get_personal_database.return_value = None

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert resolved["database"] == "USER$SNOTEBAERT"
        assert mock_gen.call_args.kwargs["use_workspace"] is True

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_compute_pools_not_resolved_from_account_params(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """App services run on server-managed compute pools, so ``snow app
        setup`` never writes compute pools — even if a (legacy) account
        parameter still surfaces them."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            "build_compute_pool": "PARAM_POOL",
            "service_compute_pool": "PARAM_SVC_POOL",
        }

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert "build_compute_pool" not in resolved
        assert "service_compute_pool" not in resolved

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_compute_pool_flag_is_noop(self, mock_mgr_cls, mock_gen, runner, tmp_path):
        """The (hidden) ``--compute-pool`` flag is accepted for backward
        compatibility but no longer configures any compute pool."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--compute-pool",
                    "FLAG_POOL",
                ]
            )
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert "build_compute_pool" not in resolved
        assert "service_compute_pool" not in resolved

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_compute_pools_omitted_when_no_source_provides_them(
        self, mock_mgr_cls, runner, tmp_path
    ):
        """Compute pools are always omitted from setup output so the server
        allocates the pools at deploy time."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        with change_directory(tmp_path):
            result = runner.invoke(
                ["app", "setup", "--app-name", "my_app", "--dry-run"]
            )
            assert result.exit_code == 0, result.output
            assert "build_compute_pool" not in result.output
            assert "service_compute_pool" not in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_compute_pools_absent_from_dry_run_json_output(
        self, mock_mgr_cls, runner, tmp_path
    ):
        """JSON output never reports compute pools, even when a legacy account
        parameter still surfaces them."""
        import json as json_mod

        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
            "build_compute_pool": "PARAM_POOL",
            "service_compute_pool": "PARAM_SVC_POOL",
        }

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--dry-run",
                    "--format",
                    "json",
                ]
            )
            assert result.exit_code == 0, result.output

        parsed = json_mod.loads(result.output)
        assert "build_compute_pool" not in parsed
        assert "service_compute_pool" not in parsed

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\nquery_warehouse: ENTREPÔT_WH\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_init_preserves_non_ascii_content_in_manifest(
        self, mock_mgr_cls, mock_gen, runner, tmp_path, monkeypatch
    ):
        """Snowflake identifiers can contain non-ASCII characters (e.g. an accented
        French warehouse name like ENTREPÔT_WH).  app.yml must be written
        through SecurePath so that get_file_io_encoding() is honoured and the
        content round-trips without corruption on non-UTF-8 platforms."""
        monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", "utf-8")
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "ENTREPÔT_WH",
            "build_eai": "PARAM_EAI",
        }

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])

        assert result.exit_code == 0, result.output
        content = (tmp_path / "app.yml").read_text(encoding="utf-8")
        assert "ENTREPÔT_WH" in content


class TestSetupCapabilitiesCommand:
    """``snow app setup --capabilities`` reports capabilities and writes nothing."""

    _CAPABILITIES = {
        "serverless": True,
        "python": False,
        "python-serverless": False,
    }

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_reports_capabilities_as_json(self, mock_mgr_cls, runner, tmp_path):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_account_capabilities.return_value = self._CAPABILITIES

        with change_directory(tmp_path):
            result = runner.invoke(
                ["app", "setup", "--capabilities", "--format", "json"]
            )
            assert result.exit_code == 0, result.output
            assert json.loads(result.output) == self._CAPABILITIES
            assert not (tmp_path / "app.yml").exists()

        mock_mgr.fetch_app_service_defaults.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_reports_capabilities_as_table(self, mock_mgr_cls, runner, tmp_path):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_account_capabilities.return_value = self._CAPABILITIES

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--capabilities"])
            assert result.exit_code == 0, result.output

        for name, supported in self._CAPABILITIES.items():
            assert re.search(
                rf"\|\s*{name}\s*\|\s*{supported}\s*\|", result.output
            ), result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_records_setup_spans(self, mock_mgr_cls, runner, tmp_path):
        """The report runs under the ``snowflake_app.setup`` root span, with the
        parameter read in a ``snowflake_app.setup.fetch_capabilities`` child."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_account_capabilities.return_value = self._CAPABILITIES

        with change_directory(tmp_path):
            _reset_command_metrics()
            result = runner.invoke(["app", "setup", "--capabilities"])
            assert result.exit_code == 0, result.output

            setup_span = _get_completed_span("snowflake_app.setup")
            fetch_span = _get_completed_span("snowflake_app.setup.fetch_capabilities")
            assert (
                fetch_span[CLIMetricsSpan.PARENT_ID_KEY]
                == setup_span[CLIMetricsSpan.ID_KEY]
            )

    @pytest.mark.parametrize(
        "setup_args",
        [
            ["--app-name", "my_app"],
            ["--dry-run"],
            ["--compute-pool", "my_pool"],
            ["--build-eai", "my_eai"],
        ],
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_rejects_setup_options(self, mock_mgr_cls, runner, tmp_path, setup_args):
        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--capabilities", *setup_args])
            assert result.exit_code == 2, result.output
            assert not (tmp_path / "app.yml").exists()

        assert (
            f"Parameters '--capabilities' and '{setup_args[0]}' are incompatible"
            in _unwrapped(result.output)
        )
        mock_mgr_cls.assert_not_called()


# ── perform_bundle tests ──────────────────────────────────────────────


@pytest.mark.usefixtures("no_existing_app_service")
class TestSetupServerResolvedDefaults:
    """End-to-end ``snow app setup`` coverage of the server-resolved defaults
    returned by ``SYSTEM$GET_APPLICATION_SERVICE_DEFAULTS()``.

    The server applies the authorization-based fallbacks itself (personal
    database when the role cannot access the configured destination, ``PUBLIC``
    schema, current session warehouse), so setup consumes whatever the function
    returns without probing privileges."""

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_personal_database_fallback_uses_workspace(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """When the server falls back to the personal database (because the role
        cannot access the account-configured destination), setup writes the
        personal database and emits a workspace rather than a stage."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "USER$MYUSER",
            "schema": "PUBLIC",
            "query_warehouse": "PARAM_WH",
        }

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert resolved["database"] == "USER$MYUSER"
        assert resolved["schema"] == "PUBLIC"
        assert mock_gen.call_args.kwargs["use_workspace"] is True

    @patch(
        "snowflake.cli._plugins.apps.commands._generate_app_yml",
        return_value="version: 2\n",
    )
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_accessible_destination_is_used(
        self, mock_mgr_cls, mock_gen, runner, tmp_path
    ):
        """When the server returns an accessible account-configured destination,
        it is used as-is."""
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output

        resolved = mock_gen.call_args[0][1]
        assert resolved["database"] == "PARAM_DB"
        assert resolved["schema"] == "PARAM_SCHEMA"


class TestSetupExistingAppService:
    """``snow app setup`` warns when the app it configures already exists,
    because deploying the project would replace that app."""

    @staticmethod
    def _configure(mock_mgr_cls, exists):
        mock_mgr = mock_mgr_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "PARAM_DB",
            "schema": "PARAM_SCHEMA",
            "query_warehouse": "PARAM_WH",
        }
        if isinstance(exists, Exception):
            mock_mgr.app_service_exists.side_effect = exists
        else:
            mock_mgr.app_service_exists.return_value = exists
        return mock_mgr

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_dry_run_warns_about_existing_app(self, mock_mgr_cls, runner, tmp_path):
        mock_mgr = self._configure(mock_mgr_cls, exists=True)

        with change_directory(tmp_path):
            result = runner.invoke(
                ["app", "setup", "--app-name", "my_app", "--dry-run"]
            )
            assert result.exit_code == 0, result.output
            assert not (tmp_path / "app.yml").exists()

        mock_mgr.app_service_exists.assert_called_once_with(
            FQN(database="PARAM_DB", schema="PARAM_SCHEMA", name="MY_APP")
        )
        output = _unwrapped(result.output)
        assert (
            "Application service PARAM_DB.PARAM_SCHEMA.MY_APP already exists." in output
        )
        assert "replace that app's code and settings" in output
        assert "pass a different --app-name" in output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_setup_still_writes_manifest_for_existing_app(
        self, mock_mgr_cls, runner, tmp_path
    ):
        """The warning does not block setup: deploying over the existing app
        on purpose stays possible."""
        self._configure(mock_mgr_cls, exists=True)

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            assert "name: MY_APP" in (tmp_path / "app.yml").read_text()

        output = _unwrapped(result.output)
        assert (
            "Application service PARAM_DB.PARAM_SCHEMA.MY_APP already exists." in output
        )
        assert "change name in app.yml" in output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_no_warning_without_existing_app(self, mock_mgr_cls, runner, tmp_path):
        self._configure(mock_mgr_cls, exists=False)

        with change_directory(tmp_path):
            result = runner.invoke(
                ["app", "setup", "--app-name", "my_app", "--dry-run"]
            )
            assert result.exit_code == 0, result.output

        assert "already exists" not in result.output

    @pytest.mark.parametrize("exists", [True, False])
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_json_output_reports_app_exists(
        self, mock_mgr_cls, exists, runner, tmp_path
    ):
        self._configure(mock_mgr_cls, exists=exists)

        with change_directory(tmp_path):
            result = runner.invoke(
                [
                    "app",
                    "setup",
                    "--app-name",
                    "my_app",
                    "--dry-run",
                    "--format",
                    "json",
                ]
            )
            assert result.exit_code == 0, result.output

        assert json.loads(result.output)["app_exists"] is exists

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    def test_failed_lookup_does_not_block_setup(self, mock_mgr_cls, runner, tmp_path):
        """``SHOW ... IN SCHEMA`` fails on a schema that does not exist yet, such
        as an App Space schema before the first deploy creates it."""
        self._configure(
            mock_mgr_cls,
            exists=ProgrammingError("Schema does not exist or not authorized."),
        )

        with change_directory(tmp_path):
            result = runner.invoke(["app", "setup", "--app-name", "my_app"])
            assert result.exit_code == 0, result.output
            assert (tmp_path / "app.yml").exists()

        assert "already exists" not in result.output


class TestPerformBundle:
    @patch("snowflake.cli._plugins.apps.manager.get_cli_context")
    @patch("snowflake.cli._plugins.apps.manager._bundle_app_artifacts")
    def test_creates_bundle_root_and_calls_bundle_artifacts(
        self, mock_bundle, mock_ctx, tmp_path
    ):
        mock_ctx().project_root = tmp_path

        entity = Mock()
        entity.artifacts = [Mock(), Mock()]

        result = perform_bundle("my_app", entity)

        assert result.project_root == tmp_path
        assert result.bundle_root.exists()
        mock_bundle.assert_called_once_with(result, entity.artifacts)

    @patch("snowflake.cli._plugins.apps.manager.get_cli_context")
    @patch("snowflake.cli._plugins.apps.manager._bundle_app_artifacts")
    def test_removes_existing_bundle_root(self, mock_bundle, mock_ctx, tmp_path):
        mock_ctx().project_root = tmp_path

        # Pre-create a stale bundle root with a file in it
        stale_bundle = tmp_path / "output" / "bundle"
        stale_bundle.mkdir(parents=True)
        (stale_bundle / "old_file.txt").write_text("stale")

        entity = Mock()
        entity.artifacts = []

        result = perform_bundle("my_app", entity)

        assert result.bundle_root.exists()
        assert not (result.bundle_root / "old_file.txt").exists()

    @patch("snowflake.cli._plugins.apps.manager.get_cli_context")
    @patch("snowflake.cli._plugins.apps.manager._bundle_app_artifacts")
    def test_returns_project_paths(self, mock_bundle, mock_ctx, tmp_path):
        mock_ctx().project_root = tmp_path

        entity = Mock()
        entity.artifacts = []

        result = perform_bundle("my_app", entity)

        assert result.project_root == tmp_path
        assert result.bundle_root == tmp_path / "output" / "bundle"

    @patch("snowflake.cli._plugins.apps.manager.get_cli_context")
    def test_excludes_bundle_root_recursion_for_snowflake_apps(
        self, mock_ctx, tmp_path
    ):
        mock_ctx().project_root = tmp_path

        (tmp_path / "app").mkdir(parents=True)
        (tmp_path / "app" / "main.py").write_text("print('ok')\n")
        (tmp_path / "output").mkdir(parents=True)
        (tmp_path / "output" / "keep.txt").write_text("keep\n")
        (tmp_path / "output" / "bundle").mkdir(parents=True)
        (tmp_path / "output" / "bundle" / "recursive.txt").write_text("recursive\n")

        entity = Mock()
        entity.artifacts = [PathMapping(src="*", dest="./")]

        result = perform_bundle("my_app", entity)

        assert (result.bundle_root / "app" / "main.py").exists()
        assert (result.bundle_root / "output" / "keep.txt").exists()
        assert not (result.bundle_root / "output" / "bundle" / "recursive.txt").exists()


# ── Bundle CLI command tests ──────────────────────────────────────────


class TestBundleCommand:
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch(
        "snowflake.cli._plugins.apps.commands._get_entity",
    )
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_bundle_succeeds(
        self, mock_resolve, mock_get_entity, mock_perform_bundle, runner, tmp_path
    ):
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        mock_get_entity.return_value = entity

        project_paths = ProjectPaths(project_root=tmp_path)
        mock_perform_bundle.return_value = project_paths

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "bundle"])
            assert result.exit_code == 0, result.output
            assert "Bundle generated at" in result.output
            assert "output" in result.output
            mock_perform_bundle.assert_called_once_with("my_app", entity)

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch(
        "snowflake.cli._plugins.apps.commands._get_entity",
    )
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_bundle_with_entity_id(
        self, mock_resolve, mock_get_entity, mock_perform_bundle, runner, tmp_path
    ):
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        mock_get_entity.return_value = entity

        project_paths = ProjectPaths(project_root=tmp_path)
        mock_perform_bundle.return_value = project_paths

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "bundle", "--entity-id", "custom_app"])
            assert result.exit_code == 0, result.output
            mock_resolve.assert_called_once_with("custom_app")

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch(
        "snowflake.cli._plugins.apps.commands._get_entity",
    )
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_bundle_records_root_span(
        self, mock_resolve, mock_get_entity, mock_perform_bundle, runner, tmp_path
    ):
        """``snow app bundle`` wraps its work in a top-level
        ``snowflake_app.bundle`` span so the command is attributable in
        telemetry like every other ``snow app`` command."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        mock_get_entity.return_value = Mock()
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "bundle"])
            assert result.exit_code == 0, result.output

            span = _get_completed_span("snowflake_app.bundle")
            assert span[CLIMetricsSpan.ERROR_KEY] is None


# ── Non-ASCII definition encoding regression tests ────────────────────


class TestBundleNonAsciiDefinitionEncoding:
    """Regression tests for the Windows-only ``UnicodeDecodeError`` raised while
    bundling a project whose ``snowflake.yml`` contains non-ASCII characters.

    The project definition is read while resolving the snowflake-app flow (and
    again during bundling). Without an explicit ``encoding=`` the read falls
    back to the platform default, which on Windows is the ANSI code page
    (cp1252). Bytes undefined there — e.g. the UTF-8 encoding of U+0401
    (Cyrillic Yo, 0xD0 0x81) — raise ``UnicodeDecodeError``. macOS/Linux
    default to UTF-8 so the bug never reproduces there. ``SecurePath`` and the
    project-definition loader now read UTF-8 explicitly.
    """

    # U+0401 encodes to UTF-8 bytes 0xD0 0x81; 0x81 is undefined in cp1252.
    _YML_WITH_NON_ASCII = (
        "definition_version: '2'\n"
        "entities:\n"
        "  my_app:\n"
        "    type: snowflake-app\n"
        "    identifier: my_app\n"
        "    meta:\n"
        '      title: "Demo \u0401 app"\n'
        "    artifacts:\n"
        "      - src: app/*\n"
        "        dest: ./\n"
    )

    def _write_project(self, tmp_path):
        app_dir = tmp_path / "app"
        app_dir.mkdir()
        (app_dir / "main.py").write_text("print('hello')\n", encoding="utf-8")
        (tmp_path / "snowflake.yml").write_text(
            self._YML_WITH_NON_ASCII, encoding="utf-8"
        )

    def test_simulation_reproduces_decode_error_for_unguarded_reads(self, tmp_path):
        """Sanity check: the ANSI-locale simulation does raise for an unguarded
        (no ``encoding=``) read, so the regression tests below are meaningful."""
        self._write_project(tmp_path)
        with simulated_ansi_locale():
            with pytest.raises(UnicodeDecodeError):
                (tmp_path / "snowflake.yml").read_text()
            # An explicit UTF-8 read still succeeds under the same simulation.
            assert "\u0401" in (tmp_path / "snowflake.yml").read_text(encoding="utf-8")

    def test_bundle_succeeds_with_non_ascii_definition(self, runner, tmp_path):
        self._write_project(tmp_path)
        with change_directory(tmp_path):
            with simulated_ansi_locale():
                result = runner.invoke(["app", "bundle"])
        assert result.exit_code == 0, result.output
        assert "Bundle generated at" in result.output

    def test_validate_succeeds_with_non_ascii_definition(self, runner, tmp_path):
        self._write_project(tmp_path)
        with change_directory(tmp_path):
            with simulated_ansi_locale():
                result = runner.invoke(["app", "validate"])
        assert result.exit_code == 0, result.output
        assert "Valid Snowflake App Runtime project" in result.output


# ── Validate CLI command tests ────────────────────────────────────────


class TestValidateCommand:
    @staticmethod
    def _make_validate_entity():
        entity = Mock()
        entity.fqn = Mock(database="TEST_DB", schema="TEST_SCHEMA", name="MY_APP")
        return entity

    @staticmethod
    def _configure_manager_mock(mock_manager_cls):
        mock_mgr = mock_manager_cls.return_value
        mock_mgr.database_exists.return_value = True
        mock_mgr.schema_exists.return_value = True
        return mock_mgr

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_validate_succeeds(
        self,
        mock_resolve,
        mock_get_entity,
        mock_perform_bundle,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        from snowflake.cli.api.project.project_paths import ProjectPaths

        mock_get_entity.return_value = self._make_validate_entity()
        self._configure_manager_mock(mock_manager_cls)

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "Dockerfile").write_text("FROM python:3.11\nEXPOSE 3000\n")

        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "validate"])
            assert result.exit_code == 0, result.output
            assert "Valid Snowflake App Runtime project" in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_validate_records_root_span(
        self,
        mock_resolve,
        mock_get_entity,
        mock_perform_bundle,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        """``snow app validate`` wraps its work in a top-level
        ``snowflake_app.validate`` span, and its instrumented steps (e.g. the
        bundle step) nest under it."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        mock_get_entity.return_value = self._make_validate_entity()
        self._configure_manager_mock(mock_manager_cls)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "validate"])
            assert result.exit_code == 0, result.output

            root_span = _get_completed_span("snowflake_app.validate")
            assert root_span[CLIMetricsSpan.ERROR_KEY] is None
            bundle_span = _get_completed_span("snowflake_app.validate.bundle")
            assert (
                bundle_span[CLIMetricsSpan.PARENT_ID_KEY]
                == root_span[CLIMetricsSpan.ID_KEY]
            )

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_validate_stays_offline_without_database(
        self,
        mock_resolve,
        mock_get_entity,
        mock_perform_bundle,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        """With no database configured, ``validate`` performs bundle-only
        validation and must not resolve the connection context, so a future
        refactor cannot silently make offline validation require a connection."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        entity.fqn = Mock(database=None, schema=None, name="MY_APP")
        mock_get_entity.return_value = entity
        self._configure_manager_mock(mock_manager_cls)

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "validate"])
            assert result.exit_code == 0, result.output
            assert "Valid Snowflake App Runtime project" in result.output

        entity.fqn.using_context.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_validate_resolves_context_when_database_configured(
        self,
        mock_resolve,
        mock_get_entity,
        mock_perform_bundle,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        """When a database is configured, ``validate`` resolves the connection
        context (which is where a bare ``USER$`` is expanded to the caller's
        personal database) before validating the destination."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = self._make_validate_entity()
        mock_get_entity.return_value = entity
        self._configure_manager_mock(mock_manager_cls)

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "validate"])
            assert result.exit_code == 0, result.output

        entity.fqn.using_context.assert_called_once()

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_validate_fails_database_not_found(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        mock_get_entity.return_value = self._make_validate_entity()
        mock_mgr = self._configure_manager_mock(mock_manager_cls)
        mock_mgr.database_exists.return_value = False

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "validate"])
            assert result.exit_code == 1
            assert "Database 'TEST_DB' does not exist" in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_validate_fails_schema_not_found(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        mock_get_entity.return_value = self._make_validate_entity()
        mock_mgr = self._configure_manager_mock(mock_manager_cls)
        mock_mgr.schema_exists.return_value = False

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "validate"])
            assert result.exit_code == 1
            assert "Schema 'TEST_DB.TEST_SCHEMA' does not exist" in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_validate_succeeds_without_dockerfile(
        self,
        mock_resolve,
        mock_get_entity,
        mock_perform_bundle,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        from snowflake.cli.api.project.project_paths import ProjectPaths

        mock_get_entity.return_value = self._make_validate_entity()
        self._configure_manager_mock(mock_manager_cls)

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)

        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "validate"])
            assert result.exit_code == 0, result.output
            assert "Valid Snowflake App Runtime project" in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_validate_cleans_up_bundle_after_validation(
        self,
        mock_resolve,
        mock_get_entity,
        mock_perform_bundle,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        from snowflake.cli.api.project.project_paths import ProjectPaths

        mock_get_entity.return_value = self._make_validate_entity()
        self._configure_manager_mock(mock_manager_cls)

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)

        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "validate"])
            assert result.exit_code == 0, result.output
            assert not bundle_dir.exists()

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_validate_handles_perform_bundle_exception(
        self,
        mock_resolve,
        mock_get_entity,
        mock_perform_bundle,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        mock_get_entity.return_value = self._make_validate_entity()
        self._configure_manager_mock(mock_manager_cls)

        mock_perform_bundle.side_effect = CliError("bundle failed")

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "validate"])
            assert result.exit_code == 1
            assert "bundle failed" in result.output


# ── Open CLI command tests ────────────────────────────────────────────


class TestOpenCommand:
    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_launches_browser(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_launch,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_endpoint_url.return_value = (
            "https://my-app.snowflakecomputing.app"
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open"])
            assert result.exit_code == 0, result.output
            assert (
                result.output.splitlines()[-1]
                == "https://my-app.snowflakecomputing.app"
            )
            mock_launch.assert_called_once_with("https://my-app.snowflakecomputing.app")

    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_print_only(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_launch,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_endpoint_url.return_value = (
            "https://my-app.snowflakecomputing.app"
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--print-only"])
            assert result.exit_code == 0, result.output
            assert (
                result.output.splitlines()[-1]
                == "https://my-app.snowflakecomputing.app"
            )
            mock_launch.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_fails_when_no_endpoint(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_endpoint_url.return_value = None

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open"])
            assert result.exit_code == 1
            assert "No endpoint URL found" in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_permission_error_includes_role_guidance(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock(database="DB", schema="SCHEMA")
        fqn.name = "MY_APP"
        entity.fqn = fqn
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_endpoint_url.side_effect = ProgrammingError(
            "not authorized"
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "open"])
            assert result.exit_code == 1
            assert (
                "Could not resolve endpoint URL for service DB.SCHEMA.MY_APP"
                in result.output
            )
            span = _get_completed_span("snowflake_app.open.resolve_endpoint")
            assert span[CLIMetricsSpan.ERROR_KEY] == ProgrammingError.__name__

    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_records_root_span(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_launch,
        runner,
        tmp_path,
    ):
        """``snow app open`` wraps its work in a top-level ``snowflake_app.open``
        span, and its endpoint-resolution step nests under it."""
        entity = Mock()
        fqn = Mock(database="DB", schema="SCHEMA")
        fqn.name = "MY_APP"
        entity.fqn = fqn
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_endpoint_url.return_value = (
            "https://my-app.snowflakecomputing.app"
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "open", "--print-only"])
            assert result.exit_code == 0, result.output

            root_span = _get_completed_span("snowflake_app.open")
            assert root_span[CLIMetricsSpan.ERROR_KEY] is None
            resolve_span = _get_completed_span("snowflake_app.open.resolve_endpoint")
            assert (
                resolve_span[CLIMetricsSpan.PARENT_ID_KEY]
                == root_span[CLIMetricsSpan.ID_KEY]
            )

    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.get_cli_context")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_falls_back_to_connection_context(
        self,
        mock_resolve,
        mock_get_entity,
        mock_ctx,
        mock_manager_cls,
        mock_launch,
        runner,
        tmp_path,
    ):
        """Non-settings path uses connection_context when fqn has no db/schema."""
        entity = Mock()
        fqn = Mock(database=None, schema=None)
        fqn.name = "MY_APP"
        entity.fqn = fqn
        mock_get_entity.return_value = entity
        mock_ctx.return_value.connection_context = Mock(
            database="CONN_DB", schema="CONN_SCHEMA"
        )

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_endpoint_url.return_value = (
            "https://my-app.snowflakecomputing.app"
        )

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open"])
            assert result.exit_code == 0, result.output
            call_args = mock_mgr.get_service_endpoint_url.call_args[0][0]
            assert str(call_args).startswith("CONN_DB")

    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.get_cli_context")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_uses_app_space_location_when_manifest_location_is_missing(
        self,
        mock_resolve,
        mock_get_entity,
        mock_ctx,
        mock_manager_cls,
        mock_launch,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock(database=None, schema=None)
        fqn.name = "MY_APP"
        entity.fqn = fqn
        mock_get_entity.return_value = entity
        mock_ctx.return_value.connection_context = Mock(database=None, schema=None)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.fetch_app_service_defaults.return_value = {
            "database": "SPACE_DB",
            "schema": "MY_APP",
        }
        mock_mgr.get_service_endpoint_url.return_value = (
            "https://my-app.snowflakecomputing.app"
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--print-only"])

        assert result.exit_code == 0, result.output
        mock_mgr.fetch_app_service_defaults.assert_called_once_with("MY_APP")
        service_fqn = mock_mgr.get_service_endpoint_url.call_args.args[0]
        assert str(service_fqn) == "SPACE_DB.MY_APP.MY_APP"
        mock_launch.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.get_cli_context")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_fails_when_db_schema_unresolvable(
        self,
        mock_resolve,
        mock_get_entity,
        mock_ctx,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        """Non-settings path errors when neither fqn nor connection has db/schema."""
        entity = Mock()
        fqn = Mock(database=None, schema=None)
        fqn.name = "MY_APP"
        entity.fqn = fqn
        mock_get_entity.return_value = entity
        mock_ctx.return_value.connection_context = Mock(database=None, schema=None)
        mock_manager_cls.return_value.fetch_app_service_defaults.return_value = {}

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open"])
            assert result.exit_code == 1
            assert "Cannot resolve" in result.output

    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch(
        "snowflake.cli._plugins.apps.commands.make_snowsight_url",
        return_value="https://app.snowflake.com/org/acct/#/apps/app-service/DB.SCHEMA.MY_APP/details",
    )
    @patch("snowflake.cli._plugins.apps.commands.get_cli_context")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_settings_launches_snowsight(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_ctx,
        mock_snowsight,
        mock_launch,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock(database="DB", schema="SCHEMA")
        fqn.name = "MY_APP"
        entity.fqn = fqn
        mock_get_entity.return_value = entity
        mock_ctx.return_value.connection = Mock()
        mock_ctx.return_value.connection_context = Mock(database="DB", schema="SCHEMA")

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--settings"])
            assert result.exit_code == 0, result.output
            assert "#/apps/app-service/DB.SCHEMA.MY_APP/details" in result.output
            mock_launch.assert_called_once()
            mock_snowsight.assert_called_once()
            path_arg = mock_snowsight.call_args[0][1]
            assert path_arg == "#/apps/app-service/DB.SCHEMA.MY_APP/details"

    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch(
        "snowflake.cli._plugins.apps.commands.make_snowsight_url",
        return_value="https://app.snowflake.com/org/acct/#/apps/app-service/DB.SCHEMA.MY_APP/details",
    )
    @patch("snowflake.cli._plugins.apps.commands.get_cli_context")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_settings_print_only(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_ctx,
        mock_snowsight,
        mock_launch,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock(database="DB", schema="SCHEMA")
        fqn.name = "MY_APP"
        entity.fqn = fqn
        mock_get_entity.return_value = entity
        mock_ctx.return_value.connection = Mock()
        mock_ctx.return_value.connection_context = Mock(database="DB", schema="SCHEMA")

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--settings", "--print-only"])
            assert result.exit_code == 0, result.output
            assert "#/apps/app-service/DB.SCHEMA.MY_APP/details" in result.output
            mock_launch.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch(
        "snowflake.cli._plugins.apps.commands.make_snowsight_url",
        return_value="https://app.snowflake.com/org/acct/#/apps/app-service/CONN_DB.CONN_SCHEMA.MY_APP/details",
    )
    @patch("snowflake.cli._plugins.apps.commands.get_cli_context")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_settings_falls_back_to_connection_context(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_ctx,
        mock_snowsight,
        mock_launch,
        runner,
        tmp_path,
    ):
        """When fqn.database/schema are None, fall back to connection_context."""
        entity = Mock()
        fqn = Mock(database=None, schema=None)
        fqn.name = "MY_APP"
        entity.fqn = fqn
        mock_get_entity.return_value = entity
        mock_ctx.return_value.connection = Mock()
        mock_ctx.return_value.connection_context = Mock(
            database="CONN_DB", schema="CONN_SCHEMA"
        )

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--settings"])
            assert result.exit_code == 0, result.output
            path_arg = mock_snowsight.call_args[0][1]
            assert path_arg == "#/apps/app-service/CONN_DB.CONN_SCHEMA.MY_APP/details"

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands.get_cli_context")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_fails_when_database_and_schema_unresolvable(
        self,
        mock_resolve,
        mock_get_entity,
        mock_ctx,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        """Error when neither fqn nor connection_context provides database/schema."""
        entity = Mock()
        fqn = Mock(database=None, schema=None)
        fqn.name = "MY_APP"
        entity.fqn = fqn
        mock_get_entity.return_value = entity
        mock_ctx.return_value.connection_context = Mock(database=None, schema=None)
        mock_manager_cls.return_value.fetch_app_service_defaults.return_value = {}

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--settings"])
            assert result.exit_code == 1
            assert "Cannot resolve" in result.output
            assert "database" in result.output
            assert "schema" in result.output

    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch(
        "snowflake.cli._plugins.apps.commands.make_snowsight_url",
        return_value="https://app.snowflake.com/org/acct/#/apps/app-service/MY%20DB.MY%20SCHEMA.MY%20APP/details",
    )
    @patch("snowflake.cli._plugins.apps.commands.get_cli_context")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_settings_url_encodes_identifiers(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_ctx,
        mock_snowsight,
        mock_launch,
        runner,
        tmp_path,
    ):
        """Identifiers with special characters are URL-encoded in the settings URL."""
        entity = Mock()
        fqn = Mock(database='"MY DB"', schema='"MY SCHEMA"')
        fqn.name = '"MY APP"'
        entity.fqn = fqn
        mock_get_entity.return_value = entity
        mock_ctx.return_value.connection = Mock()
        mock_ctx.return_value.connection_context = Mock(
            database='"MY DB"', schema='"MY SCHEMA"'
        )

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--settings"])
            assert result.exit_code == 0, result.output
            path_arg = mock_snowsight.call_args[0][1]
            assert "#/apps/app-service/" in path_arg
            assert "MY%20DB" in path_arg
            assert "MY%20SCHEMA" in path_arg
            assert "MY%20APP" in path_arg

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_watch_returns_immediately_when_ready(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_launch,
        mock_poll,
        runner,
        tmp_path,
    ):
        """--watch returns without polling when the endpoint is already ready."""
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.describe_app_service.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            SnowflakeAppManager().resolve_application_service_url_from_describe
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--watch"])
            assert result.exit_code == 0, result.output
            assert (
                result.output.splitlines()[-1]
                == "https://my-app.snowflakecomputing.app"
            )
            mock_launch.assert_called_once_with("https://my-app.snowflakecomputing.app")
            mock_poll.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_watch_polls_until_ready_when_service_missing(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_launch,
        mock_poll,
        runner,
        tmp_path,
    ):
        """--watch tolerates a not-yet-created service and polls until ready."""
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        # Service does not exist yet: DESCRIBE raises during the initial check.
        mock_mgr.describe_app_service.side_effect = ProgrammingError(
            "does not exist or not authorized"
        )
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            SnowflakeAppManager().resolve_application_service_url_from_describe
        )
        # The polling loop eventually observes a ready endpoint.
        mock_poll.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--watch"])
            assert result.exit_code == 0, result.output
            assert "https://my-app.snowflakecomputing.app" in result.output
            mock_poll.assert_called_once()
            mock_launch.assert_called_once_with("https://my-app.snowflakecomputing.app")

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.typer.launch")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_watch_print_only_does_not_launch(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_launch,
        mock_poll,
        runner,
        tmp_path,
    ):
        """--watch with --print-only prints the URL without opening a browser."""
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.describe_app_service.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            SnowflakeAppManager().resolve_application_service_url_from_describe
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--watch", "--print-only"])
            assert result.exit_code == 0, result.output
            assert (
                result.output.splitlines()[-1]
                == "https://my-app.snowflakecomputing.app"
            )
            mock_launch.assert_not_called()

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_open_watch_fails_when_service_reports_failed(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        mock_sleep,
        runner,
        tmp_path,
    ):
        """--watch stops waiting and errors when the service reports FAILED."""
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.describe_app_service.return_value = {"status": "FAILED"}
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            SnowflakeAppManager().resolve_application_service_url_from_describe
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "open", "--watch"])
            assert result.exit_code == 1
            assert "status=FAILED" in result.output


# ── Events CLI command tests ──────────────────────────────────────────


class TestEventsCommand:
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_returns_logs(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_logs.return_value = "INFO: app started\nINFO: listening"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "events"])
            assert result.exit_code == 0, result.output
            assert "app started" in result.output

        mock_mgr.get_service_logs.assert_called_once()

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_with_entity_id(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_logs.return_value = ""

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "events", "--entity-id", "custom_app"])
            assert result.exit_code == 0, result.output
            mock_resolve.assert_called_once_with("custom_app")

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_last_flag(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_logs.return_value = "line1"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "events", "--last", "100"])
            assert result.exit_code == 0, result.output

        mock_mgr.get_service_logs.assert_called_once()
        _, kwargs = mock_mgr.get_service_logs.call_args
        assert kwargs["last"] == 100

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_service_not_found(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_logs.side_effect = ProgrammingError("does not exist")

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "events"])
            assert result.exit_code == 1
            assert "Could not retrieve logs" in result.output
            assert "Verify that the app is deployed" in result.output
            span = _get_completed_span("snowflake_app.events.fetch_logs")
            assert span[CLIMetricsSpan.ERROR_KEY] == ProgrammingError.__name__

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_records_root_span(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        """``snow app events`` wraps its work in a top-level
        ``snowflake_app.events`` span, and the log-fetch step nests under it."""
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_logs.return_value = "line1"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "events"])
            assert result.exit_code == 0, result.output

            root_span = _get_completed_span("snowflake_app.events")
            assert root_span[CLIMetricsSpan.ERROR_KEY] is None
            fetch_span = _get_completed_span("snowflake_app.events.fetch_logs")
            assert (
                fetch_span[CLIMetricsSpan.PARENT_ID_KEY]
                == root_span[CLIMetricsSpan.ID_KEY]
            )

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_metric_stream(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_event_table_data.return_value = json.dumps(
            [
                [
                    "1784242528.051",
                    "container.memory.usage",
                    "196517888",
                    "byte",
                    "0",
                    "runner",
                    None,
                    "x",
                    "y",
                ]
            ]
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(
                [
                    "app",
                    "events",
                    "--type",
                    "metric",
                    "--since",
                    "1h",
                    "--format",
                    "json",
                ]
            )
            assert result.exit_code == 0, result.output
            records = json.loads(result.output)
            assert records[0]["metric"] == "container.memory.usage"
            assert records[0]["value"] == "187.4 MiB"
            assert records[0]["bytes"] == 196517888

        # The live-tail log path is never used for the metric stream.
        mock_mgr.get_service_logs.assert_not_called()
        args = mock_mgr.get_event_table_data.call_args.args
        assert args[1] == "METRIC"
        # No --last given: no explicit cap is forwarded (None) so the manager
        # returns whatever the inline call yields, up to the server cap.
        assert mock_mgr.get_event_table_data.call_args.kwargs["limit"] is None

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_last_caps_records_and_forwards_limit(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_event_table_data.return_value = json.dumps(
            [
                ["100.0", "container.cpu.usage", "0.1", "cpu", "0", "runner", None],
                ["300.0", "container.cpu.usage", "0.3", "cpu", "0", "runner", None],
                ["200.0", "container.cpu.usage", "0.2", "cpu", "0", "runner", None],
            ]
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(
                [
                    "app",
                    "events",
                    "--type",
                    "metric",
                    "--since",
                    "1h",
                    "--last",
                    "2",
                    "--format",
                    "json",
                ]
            )
            assert result.exit_code == 0, result.output
            records = json.loads(result.output)

        # Only the newest two records are kept, and --last is forwarded to the
        # manager as the record limit.
        assert [r["time"] for r in records] == [
            "1970-01-01T00:05:00Z",
            "1970-01-01T00:03:20Z",
        ]
        assert mock_mgr.get_event_table_data.call_args.kwargs["limit"] == 2

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_last_over_cap_forwards_paging_limit(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_event_table_data.return_value = json.dumps([])

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(
                [
                    "app",
                    "events",
                    "--type",
                    "lifecycle",
                    "--since",
                    "1h",
                    "--last",
                    "600",
                    "--format",
                    "json",
                ]
            )
            assert result.exit_code == 0, result.output

        # An over-cap --last is forwarded so the manager can page past the
        # inline 500-record cap.
        assert mock_mgr.get_event_table_data.call_args.kwargs["limit"] == 600

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_windowed_logs_last_keeps_newest_lines(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        # Log payload is newest-first, as the event table function returns it.
        mock_mgr.get_event_table_data.return_value = json.dumps(
            [
                ["300.0", "0", "runner", "line3", "{}"],
                ["200.0", "0", "runner", "line2", "{}"],
                ["100.0", "0", "runner", "line1", "{}"],
            ]
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "events", "--since", "6h", "--last", "2"])
            assert result.exit_code == 0, result.output

        # Only the newest two lines are printed, oldest-first.
        assert "line1" not in result.output
        assert result.output.index("line2") < result.output.index("line3")

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_windowed_logs_last_zero_returns_nothing(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_event_table_data.return_value = json.dumps(
            [["100.0", "0", "runner", "line1", "{}"]]
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "events", "--since", "6h", "--last", "0"])
            assert result.exit_code == 0, result.output

        # ``--last 0`` must yield no lines (not the whole log via ``[-0:]``).
        assert "line1" not in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_lifecycle_stream_maps_to_event_type(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_event_table_data.return_value = json.dumps(
            [
                [
                    "1784242528.0",
                    "INFO",
                    "SERVICE.STATUS_CHANGE",
                    json.dumps({"message": "Service is ready", "status": "RUNNING"}),
                    None,
                    None,
                    "{}",
                    None,
                ]
            ]
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(
                ["app", "events", "--type", "lifecycle", "--format", "json"]
            )
            assert result.exit_code == 0, result.output
            records = json.loads(result.output)
            assert records[0]["event"] == "SERVICE.STATUS_CHANGE"
            assert records[0]["status"] == "RUNNING"
            assert records[0]["message"] == "Service is ready"

        args = mock_mgr.get_event_table_data.call_args.args
        assert args[1] == "EVENT"

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_windowed_logs_use_event_table(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_event_table_data.return_value = json.dumps(
            [["1784242528.0", "0", "runner", "INFO: historical line", "{}"]]
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "events", "--since", "6h"])
            assert result.exit_code == 0, result.output
            assert "historical line" in result.output

        mock_mgr.get_service_logs.assert_not_called()
        args = mock_mgr.get_event_table_data.call_args.args
        assert args[1] == "LOG"

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_metric_flag_rejected_for_logs(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "events", "--metric", "cpu"])
            assert result.exit_code != 0
            assert "--metric can only be used with --type metric" in result.output

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_rejects_native_only_options(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "events", "--first", "5"])
            assert result.exit_code != 0
            assert "--first" in result.output


class TestEnsureUtf8Output:
    """Coverage for the Windows ``UnicodeEncodeError`` guard.

    On Windows the default console encoding is a legacy code page (cp1252),
    not UTF-8. Rendering a Snowflake App Runtime result table that contains a
    character outside the code page (emoji / box-drawing / accented text in
    application logs or the ``setup --dry-run`` plan) raised an uncaught
    ``UnicodeEncodeError`` after the command already did its real work. The
    entry points now reconfigure ``stdout``/``stderr`` to UTF-8 first.
    """

    def test_reconfigures_stdout_and_stderr_to_utf8(self):
        fake_out = Mock()
        fake_err = Mock()
        with patch.object(sys, "stdout", fake_out), patch.object(
            sys, "stderr", fake_err
        ):
            _ensure_utf8_output()
        fake_out.reconfigure.assert_called_once_with(encoding="utf-8", errors="replace")
        fake_err.reconfigure.assert_called_once_with(encoding="utf-8", errors="replace")

    def test_swallows_reconfigure_errors(self):
        """A stream that rejects reconfiguration must not abort the command."""
        fake_out = Mock()
        fake_out.reconfigure.side_effect = ValueError("cannot reconfigure")
        with patch.object(sys, "stdout", fake_out), patch.object(sys, "stderr", Mock()):
            _ensure_utf8_output()  # must not raise

    def test_skips_streams_without_reconfigure(self):
        """Streams lacking ``reconfigure`` (e.g. a plain buffer) are left alone."""

        class _NoReconfigure:
            pass

        with patch.object(sys, "stdout", _NoReconfigure()), patch.object(
            sys, "stderr", _NoReconfigure()
        ):
            _ensure_utf8_output()  # must not raise

    def test_decorator_forces_utf8_before_running_body(self):
        calls = []
        sentinel = object()
        with patch(
            "snowflake.cli._plugins.apps.commands._ensure_utf8_output",
            side_effect=lambda: calls.append("reconfigure"),
        ):

            @_utf8_output
            def fake_command():
                calls.append("body")
                return sentinel

            result = fake_command()

        assert calls == ["reconfigure", "body"]
        assert result is sentinel

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    @patch("snowflake.cli._plugins.apps.commands._ensure_utf8_output")
    def test_events_forces_utf8_output(
        self,
        mock_ensure_utf8,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity
        mock_manager_cls.return_value.get_service_logs.return_value = "line1"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "events"])
            assert result.exit_code == 0, result.output

        mock_ensure_utf8.assert_called()

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_events_renders_non_ascii_logs(
        self,
        mock_resolve,
        mock_get_entity,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        """Application logs containing emoji / box-drawing / accented text must
        render without crashing (the Windows ``UnicodeEncodeError`` regression)."""
        entity = Mock()
        entity.fqn = Mock(database="DB", schema="SCHEMA", name="MY_APP")
        mock_get_entity.return_value = entity
        non_ascii_logs = (
            "INFO: started \U0001f680\nINFO: caf\u00e9 \u2615 \u2550\u2550\u2550"
        )
        mock_manager_cls.return_value.get_service_logs.return_value = non_ascii_logs

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "events"])
            assert result.exit_code == 0, result.output
            assert "\U0001f680" in result.output


class TestResolveCodeStorage:
    """Unit coverage for the workspace-vs-stage backend selection.

    A personal database (``USER$<user>``) never supports stages, so the
    resolver must route every personal-database destination to a workspace —
    even when ``snowflake.yml`` explicitly configures a stage or omits code
    storage entirely.
    """

    @staticmethod
    def _entity(*, code_stage=None, code_workspace=None):
        entity = Mock()
        entity.code_stage = code_stage
        entity.code_workspace = code_workspace
        return entity

    def test_explicit_workspace_is_honored(self):
        ws = Mock(database="WS_DB", schema_="WS_SCHEMA")
        ws.name = "MY_WS"
        storage = _entity_code_storage(
            self._entity(code_workspace=ws),
            database="TEST_DB",
            schema="TEST_SCHEMA",
            app_name="MY_APP",
        )
        assert storage == _CodeStorage(
            type="workspace",
            name="MY_WS",
            database_override="WS_DB",
            schema_override="WS_SCHEMA",
            encryption_type="SNOWFLAKE_SSE",
        )

    def test_explicit_stage_on_regular_db_is_honored(self):
        stage = Mock(database=None, schema_=None, encryption_type="SNOWFLAKE_SSE")
        stage.name = "MY_STAGE"
        storage = _entity_code_storage(
            self._entity(code_stage=stage),
            database="TEST_DB",
            schema="TEST_SCHEMA",
            app_name="MY_APP",
        )
        assert storage.type == "stage"
        assert storage.name == "MY_STAGE"

    def test_explicit_stage_on_personal_db_is_honored_with_warning(self):
        """An explicit ``code_stage`` aimed at a personal database is honored
        (the user's choice wins); a warning is emitted because stages are
        generally unsupported in personal databases."""
        stage = Mock(database=None, schema_=None, encryption_type="SNOWFLAKE_SSE")
        stage.name = "MY_APP_CODE"
        with patch("snowflake.cli._plugins.apps.commands.cli_console") as mock_console:
            storage = _entity_code_storage(
                self._entity(code_stage=stage),
                database="USER$SNOTEBAERT",
                schema="PUBLIC",
                app_name="MY_APP",
            )
        assert storage == _CodeStorage(
            type="stage",
            name="MY_APP_CODE",
            database_override=None,
            schema_override=None,
            encryption_type="SNOWFLAKE_SSE",
        )
        mock_console.warning.assert_called_once()

    def test_explicit_stage_in_standard_db_on_personal_destination_no_warning(self):
        """A ``code_stage`` with its own standard-database FQN is honored without
        a warning even when the service is deployed to a personal database: the
        stage lives independently of the service, so it is only a problem when
        the stage itself resolves into a personal database."""
        stage = Mock(
            database="STD_DB", schema_="PUBLIC", encryption_type="SNOWFLAKE_SSE"
        )
        stage.name = "MY_APP_CODE"
        with patch("snowflake.cli._plugins.apps.commands.cli_console") as mock_console:
            storage = _entity_code_storage(
                self._entity(code_stage=stage),
                database="USER$SNOTEBAERT",
                schema="PUBLIC",
                app_name="MY_APP",
            )
        assert storage == _CodeStorage(
            type="stage",
            name="MY_APP_CODE",
            database_override="STD_DB",
            schema_override="PUBLIC",
            encryption_type="SNOWFLAKE_SSE",
        )
        mock_console.warning.assert_not_called()

    def test_no_code_storage_on_regular_db_defaults_to_temporary_stage(self):
        storage = _entity_code_storage(
            self._entity(),
            database="TEST_DB",
            schema="TEST_SCHEMA",
            app_name="MY_APP",
        )
        assert storage.type == "stage"
        assert storage.name == "MY_APP_CODE"
        assert storage.temporary is True

    def test_no_code_storage_on_personal_db_defaults_to_temporary_workspace(self):
        storage = _entity_code_storage(
            self._entity(),
            database="USER$SNOTEBAERT",
            schema="PUBLIC",
            app_name="MY_APP",
        )
        assert storage.type == "workspace"
        assert storage.name == "MY_APP_CODE"
        assert storage.temporary is True

    def test_explicit_backends_are_not_temporary(self):
        ws = Mock(database=None, schema_=None)
        ws.name = "MY_WS"
        storage = _entity_code_storage(
            self._entity(code_workspace=ws),
            database="TEST_DB",
            schema="TEST_SCHEMA",
            app_name="MY_APP",
        )
        assert storage.temporary is False

    def test_dict_stage_with_fully_qualified_name_targets_that_stage(self):
        """``code_stage: {name: DB.SCHEMA.STAGE}`` resolves to the stage
        ``STAGE`` in ``DB.SCHEMA``, not one stage named ``"DB.SCHEMA.STAGE"``."""
        from snowflake.cli._plugins.apps.commands import _storage_fqn
        from snowflake.cli._plugins.apps.snowflake_app_entity_model import (
            SnowflakeAppEntityModel,
        )

        entity = SnowflakeAppEntityModel(
            type="snowflake-app",
            identifier="MY_APP",
            artifacts=["app/*"],
            code_stage={"name": "STAGE_DB.STAGE_SCHEMA.MY_APP_CODE"},
        )
        storage = _entity_code_storage(
            entity, database="TEST_DB", schema="TEST_SCHEMA", app_name="MY_APP"
        )
        fqn = _storage_fqn(storage, database="TEST_DB", schema="TEST_SCHEMA")
        assert fqn.identifier == "STAGE_DB.STAGE_SCHEMA.MY_APP_CODE"


class TestAppYmlCodeStorageProbe:
    """``app.yml`` no longer bakes the code-storage backend into the manifest.

    When neither ``code_stage`` nor ``code_workspace`` is configured, the CLI
    provisions a *temporary* ``<app>_CODE`` backend for the deploy — a stage for
    a regular database, or a workspace when the destination is a personal
    database (stages are unsupported there) — and drops it after the build.
    """

    def test_regular_db_defaults_to_temporary_stage(self):
        storage = _app_yml_code_storage(
            code_stage=None,
            code_workspace=None,
            database="TEST_DB",
            schema="TEST_SCHEMA",
            app_name="MY_APP",
        )
        assert storage.type == "stage"
        assert storage.name == "MY_APP_CODE"
        assert storage.temporary is True

    def test_personal_db_defaults_to_temporary_workspace(self):
        storage = _app_yml_code_storage(
            code_stage=None,
            code_workspace=None,
            database="USER$SNOTEBAERT",
            schema="PUBLIC",
            app_name="MY_APP",
        )
        assert storage.type == "workspace"
        assert storage.name == "MY_APP_CODE"
        assert storage.temporary is True

    def test_explicit_stage_is_persisted(self):
        storage = _app_yml_code_storage(
            code_stage="SNOWFLAKE_APPS.PUBLIC.MY_STAGE",
            code_workspace=None,
            database="TEST_DB",
            schema="TEST_SCHEMA",
            app_name="MY_APP",
        )
        assert storage.type == "stage"
        assert storage.name == "MY_STAGE"
        assert storage.temporary is False

    def test_explicit_workspace_is_persisted(self):
        storage = _app_yml_code_storage(
            code_stage=None,
            code_workspace="MY_DB.PUBLIC.MY_WS",
            database="TEST_DB",
            schema="TEST_SCHEMA",
            app_name="MY_APP",
        )
        assert storage.type == "workspace"
        assert storage.name == "MY_WS"
        assert storage.temporary is False


# ── Deploy CLI command tests ──────────────────────────────────────────


RESOLVE_DEPLOY_DEFAULTS = (
    "snowflake.cli._plugins.apps.commands._resolve_deploy_defaults"
)

# Workspace builds use the committed ``last`` alias directly.
_WORKSPACE_BUILD_SOURCE_URI = (
    "snow://workspace/TEST_DB.TEST_SCHEMA.MY_APP_CODE/versions/last/MY_APP"
)


class TestDeployCommand:
    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": None,
            "service_compute_pool": "SVC_POOL",
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_promote_only_skips_upload_and_build_phase(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_poll,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_poll.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--promote-only"])
            assert result.exit_code == 0, result.output
            mock_mgr.build_app_artifact_repo.assert_not_called()
            mock_mgr.artifact_repo_exists.assert_not_called()
            mock_mgr.create_app_service.assert_called_once()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": None,
            "service_compute_pool": "SVC_POOL",
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_records_root_span(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_poll,
        runner,
        tmp_path,
    ):
        """``snow app deploy`` wraps the whole command in a top-level
        ``snowflake_app.deploy`` span; its command-specific step
        (``resolve_defaults``) and the shared deploy-pipeline phases
        (``deploy_service``) both nest under it."""
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_poll.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy", "--promote-only"])
            assert result.exit_code == 0, result.output

            root_span = _get_completed_span("snowflake_app.deploy")
            assert root_span[CLIMetricsSpan.ERROR_KEY] is None
            root_id = root_span[CLIMetricsSpan.ID_KEY]
            resolve_span = _get_completed_span("snowflake_app.deploy.resolve_defaults")
            assert resolve_span[CLIMetricsSpan.PARENT_ID_KEY] == root_id
            deploy_service_span = _get_completed_span("snowflake_app.deploy_service")
            assert deploy_service_span[CLIMetricsSpan.PARENT_ID_KEY] == root_id

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": None,
            "service_compute_pool": "SVC_POOL",
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_service_creation_error_includes_role_guidance(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_poll,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        create_error = ProgrammingError("not authorized")
        create_error.errno = 2043

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.create_app_service.side_effect = create_error
        mock_mgr.get_service_logs.return_value = (
            "create failed line1\ncreate failed line2"
        )
        mock_poll.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }

        with (
            change_directory(tmp_path),
            patch("snowflake.cli._plugins.apps.commands.log") as mock_log,
        ):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy", "--promote-only"])
            assert result.exit_code == 1
            output = _unwrapped(result.output)
            assert "Deployment failed while creating application service" in output
            assert "Verify privileges for CREATE" in output
            create_span = _get_completed_span("snowflake_app.deploy_service.create")
            assert create_span[CLIMetricsSpan.ERROR_KEY] == ProgrammingError.__name__
            # The deploy path wraps default resolution in its own span so the
            # server-defaults fetch is attributable to the deploy command.
            _get_completed_span("snowflake_app.deploy.resolve_defaults")
            mock_log.info.assert_any_call("create failed line1")
            mock_log.info.assert_any_call("create failed line2")

        mock_mgr.get_service_logs.assert_called_once()
        service_fqn = mock_mgr.get_service_logs.call_args.args[0]
        assert service_fqn.identifier == "TEST_DB.TEST_SCHEMA.MY_APP"

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": None,
            "service_compute_pool": "SVC_POOL",
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_service_upgrade_error_records_upgrade_span(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_poll,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        create_error = ProgrammingError("already exists")
        create_error.errno = 2002
        upgrade_error = ProgrammingError("permission denied")
        upgrade_error.errno = 2043

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.create_app_service.side_effect = create_error
        mock_mgr.upgrade_app_service.side_effect = upgrade_error
        mock_mgr.get_service_logs.return_value = (
            "upgrade failed line1\nupgrade failed line2"
        )
        mock_poll.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }

        with (
            change_directory(tmp_path),
            patch("snowflake.cli._plugins.apps.commands.log") as mock_log,
        ):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy", "--promote-only"])
            assert result.exit_code == 1
            assert (
                "Deployment failed while upgrading application service" in result.output
            )
            create_span = _get_completed_span("snowflake_app.deploy_service.create")
            upgrade_span = _get_completed_span("snowflake_app.deploy_service.upgrade")
            # The "already exists" ProgrammingError on CREATE is an
            # expected redeploy signal, not a failure of the Create step;
            # only the upgrade span should record the failure.
            assert create_span[CLIMetricsSpan.ERROR_KEY] is None
            assert upgrade_span[CLIMetricsSpan.ERROR_KEY] == ProgrammingError.__name__
            mock_log.info.assert_any_call("upgrade failed line1")
            mock_log.info.assert_any_call("upgrade failed line2")

        mock_mgr.get_service_logs.assert_called_once()
        service_fqn = mock_mgr.get_service_logs.call_args.args[0]
        assert service_fqn.identifier == "TEST_DB.TEST_SCHEMA.MY_APP"

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": None,
            "service_compute_pool": "SVC_POOL",
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_wait_does_not_stream_service_logs_on_success(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_poll,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_poll.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--promote-only"])
            assert result.exit_code == 0, result.output

        _, kwargs = mock_poll.call_args
        assert (
            kwargs["timeout_message"]
            == "Application service deployment timed out. Check application service state and logs:\n"
            "  DESCRIBE APPLICATION SERVICE TEST_DB.TEST_SCHEMA.MY_APP\n"
            "  CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS('TEST_DB.TEST_SCHEMA.MY_APP')"
        )
        assert "on_poll" not in kwargs
        mock_mgr.get_service_logs.assert_not_called()

    @patch("snowflake.cli._plugins.apps.manager.time.sleep")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": None,
            "service_compute_pool": "SVC_POOL",
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_service_failed_status_reports_deployment_failure(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_sleep,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.get_service_logs.return_value = "failed line1\nfailed line2"
        mock_mgr.resolve_application_service_url_from_describe.return_value = None
        mock_mgr.describe_app_service.return_value = {
            "status": "FAILED",
            "url": "provisioning in progress",
            "is_upgrading": "false",
        }

        with (
            change_directory(tmp_path),
            patch("snowflake.cli._plugins.apps.commands.log") as mock_log,
        ):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--promote-only"])

        assert result.exit_code == 1
        assert "Application service deployment failed." in result.output
        assert "Check application service state and" in result.output
        assert "logs:" in result.output
        assert (
            "DESCRIBE APPLICATION SERVICE TEST_DB.TEST_SCHEMA.MY_APP" in result.output
        )
        assert (
            "CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS('TEST_DB.TEST_SCHEMA.MY_APP')"
            in result.output
        )
        assert "timed out" not in result.output
        assert "Endpoint provisioning" not in result.output
        mock_log.info.assert_any_call("failed line1")
        mock_log.info.assert_any_call("failed line2")

        mock_mgr.get_service_logs.assert_called_once()
        service_fqn = mock_mgr.get_service_logs.call_args.args[0]
        assert service_fqn.identifier == "TEST_DB.TEST_SCHEMA.MY_APP"

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": None,
            "service_compute_pool": "SVC_POOL",
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_upgrade_wait_uses_fqn_service_log_hint(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_poll,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        already_exists = ProgrammingError("already exists")
        already_exists.errno = 2002

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.create_app_service.side_effect = already_exists
        mock_poll.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy", "--promote-only"])
            assert result.exit_code == 0, result.output
            create_span = _get_completed_span("snowflake_app.deploy_service.create")
            upgrade_span = _get_completed_span("snowflake_app.deploy_service.upgrade")
            assert create_span[CLIMetricsSpan.ERROR_KEY] is None
            assert upgrade_span[CLIMetricsSpan.ERROR_KEY] is None

        _, kwargs = mock_poll.call_args
        assert (
            kwargs["timeout_message"]
            == "Upgrade timed out. Check application service state and logs:\n"
            "  DESCRIBE APPLICATION SERVICE TEST_DB.TEST_SCHEMA.MY_APP\n"
            "  CALL SYSTEM$GET_APPLICATION_SERVICE_LOGS('TEST_DB.TEST_SCHEMA.MY_APP')"
        )
        assert "on_poll" not in kwargs
        mock_mgr.get_service_logs.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_artifact_repo_path(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """Deploy uses build/run artifact repo APIs."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(
            database=None,
            schema_=None,
        )
        entity.code_workspace.name = "MY_APP_CODE"
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        project_paths = ProjectPaths(project_root=tmp_path)
        mock_perform_bundle.return_value = project_paths

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = _WORKSPACE_BUILD_SOURCE_URI
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",  # build status poll
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },  # describe poll
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            assert "my-app.snowflakecomputing.app" in result.output

        mock_mgr.artifact_repo_exists.assert_called_once()
        mock_mgr.create_artifact_repo.assert_called_once()
        mock_mgr.create_workspace.assert_called_once()
        mock_mgr.clear_workspace_subdirectory.assert_called_once_with(
            FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_APP_CODE"),
            "MY_APP",
        )
        mock_mgr.create_stage.assert_not_called()
        mock_mgr.build_app_artifact_repo.assert_called_once_with(
            source_uri=mock_mgr.workspace_subdirectory_uri.return_value,
            artifact_repo_fqn="TEST_DB.TEST_SCHEMA.MY_APP_REPO",
            app_id="MY_APP",
            compute_pool="BUILD_POOL",
            database="TEST_DB",
            schema="TEST_SCHEMA",
            runtime_image="runtime:latest",
            build_eai="MY_EAI",
            project_type="",
            build_job_location=None,
        )
        mock_mgr.workspace_subdirectory_uri.assert_called_with(
            FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_APP_CODE"),
            "MY_APP",
        )
        mock_mgr.create_app_service.assert_called_once_with(
            service_fqn=FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_APP"),
            artifact_repo_fqn="TEST_DB.TEST_SCHEMA.MY_APP_REPO",
            package_name="MY_APP",
            compute_pool="SVC_POOL",
            version="LATEST",
            query_warehouse="WH",
            external_access_integrations=["MY_EAI"],
            comment='{"appId": "MY_APP"}',
        )
        assert mock_poll.call_count == 2

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "service_eai": "MY_SERVICE_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_uses_service_eai_for_application_service(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "MY_APP_CODE"
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        entity.service_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        project_paths = ProjectPaths(project_root=tmp_path)
        mock_perform_bundle.return_value = project_paths

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = _WORKSPACE_BUILD_SOURCE_URI
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {"url": "my-app.snowflakecomputing.app", "is_upgrading": "false"},
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output

        mock_mgr.build_app_artifact_repo.assert_called_once_with(
            source_uri=mock_mgr.workspace_subdirectory_uri.return_value,
            artifact_repo_fqn="TEST_DB.TEST_SCHEMA.MY_APP_REPO",
            app_id="MY_APP",
            compute_pool="BUILD_POOL",
            database="TEST_DB",
            schema="TEST_SCHEMA",
            runtime_image="runtime:latest",
            build_eai="MY_EAI",
            project_type="",
            build_job_location=None,
        )
        mock_mgr.create_app_service.assert_called_once_with(
            service_fqn=FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_APP"),
            artifact_repo_fqn="TEST_DB.TEST_SCHEMA.MY_APP_REPO",
            package_name="MY_APP",
            compute_pool="SVC_POOL",
            version="LATEST",
            query_warehouse="WH",
            external_access_integrations=["MY_SERVICE_EAI"],
            comment='{"appId": "MY_APP"}',
        )

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "USER$guy.bloom@snowflake.com",
            "schema": "APPS",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "USER$guy.bloom@snowflake.com",
            "artifact_repo_schema": "APPS",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_quotes_personal_database_in_artifact_repo_fqn(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """When the resolved deploy defaults point at a personal database
        (e.g. ``USER$first.last@domain.com``), the ``artifact_repo_fqn``
        string forwarded to ``build_app_artifact_repo`` and
        ``create_app_service`` must wrap the database in double quotes.
        ``SYSTEM$SPCS_TEST_BUILD_APP_ARTIFACT_REPO`` parses this string
        server-side as a Snowflake identifier; without quoting the dots
        in the email cause the parser to interpret it as a 5-part name.
        """
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "USER$guy.bloom@snowflake.com"
        fqn.schema = "APPS"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "MY_APP_CODE"
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        project_paths = ProjectPaths(project_root=tmp_path)
        mock_perform_bundle.return_value = project_paths

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = _WORKSPACE_BUILD_SOURCE_URI
        mock_mgr.artifact_repo_exists.return_value = True
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: DB.SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output

        expected_repo_fqn = '"USER$guy.bloom@snowflake.com".APPS.MY_APP_REPO'
        build_kwargs = mock_mgr.build_app_artifact_repo.call_args.kwargs
        assert build_kwargs["artifact_repo_fqn"] == expected_repo_fqn
        # The session DB/schema are still passed unquoted because
        # ``_use_database_and_schema`` quotes them itself before issuing
        # the ``USE`` statements.
        assert build_kwargs["database"] == "USER$guy.bloom@snowflake.com"
        assert build_kwargs["schema"] == "APPS"
        create_kwargs = mock_mgr.create_app_service.call_args.kwargs
        assert create_kwargs["artifact_repo_fqn"] == expected_repo_fqn

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_forwards_project_type_override(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "MY_APP_CODE"
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        entity.spcs_test_project_type = "nextjs"
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = _WORKSPACE_BUILD_SOURCE_URI
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output

        mock_mgr.build_app_artifact_repo.assert_called_once()
        assert mock_mgr.build_app_artifact_repo.call_args.kwargs["project_type"] == (
            "nextjs"
        )

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_legacy_stage_flow_when_code_stage_set(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """When only code_stage is set (and code_workspace is not), use the legacy stage flow."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output

        # The stage is dropped and recreated so the upload always starts from
        # an empty stage, never reusing files left over from a prior deploy,
        # then dropped again once the build has consumed it. The extra create
        # is the probe that checks the role could recreate the stage before the
        # drop removes it.
        stage_fqn = FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_STAGE")
        assert mock_mgr.drop_stage_if_exists.call_args_list == [
            call(stage_fqn),
            call(stage_fqn),
        ]
        assert mock_mgr.create_stage.call_count == 2
        mock_mgr.create_workspace.assert_not_called()
        mock_mgr.build_app_artifact_repo.assert_called_once_with(
            stage_fqn=FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_STAGE"),
            artifact_repo_fqn="TEST_DB.TEST_SCHEMA.MY_APP_REPO",
            app_id="MY_APP",
            compute_pool="BUILD_POOL",
            database="TEST_DB",
            schema="TEST_SCHEMA",
            runtime_image="runtime:latest",
            build_eai="MY_EAI",
            project_type="",
            build_job_location=None,
        )

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_drops_created_stage_after_build(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """A stage created during upload is dropped once the build consumes it."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output

        # The post-build cleanup drops the stage a second time, and it must run
        # only after the build has consumed the uploaded source.
        stage_fqn = FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_STAGE")
        method_calls = mock_mgr.method_calls
        build_index = next(
            i for i, c in enumerate(method_calls) if c[0] == "build_app_artifact_repo"
        )
        drop_indices = [
            i
            for i, c in enumerate(method_calls)
            if c[0] == "drop_stage_if_exists" and c.args == (stage_fqn,)
        ]
        assert len(drop_indices) == 2
        assert drop_indices[-1] > build_index

        # The cleanup is wrapped in its own telemetry span, recorded as
        # successful when the drop succeeds.
        drop_span = _get_completed_span("snowflake_app.build.drop_stage")
        assert drop_span is not None
        assert drop_span[CLIMetricsSpan.ERROR_KEY] is None

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_skips_drop_when_stage_absent(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """A first deploy has no stage to clear, so the pre-upload drop is
        skipped: the stage is only created, never dropped before create. This
        lets a role with only CREATE STAGE (no OWNERSHIP) deploy."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.stage_exists.return_value = False
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output

        stage_fqn = FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_STAGE")
        method_calls = mock_mgr.method_calls
        build_index = next(
            i for i, c in enumerate(method_calls) if c[0] == "build_app_artifact_repo"
        )
        drop_indices = [
            i
            for i, c in enumerate(method_calls)
            if c[0] == "drop_stage_if_exists" and c.args == (stage_fqn,)
        ]
        # The stage did not exist, so it is never dropped before create; the
        # only drop is the best-effort post-build cleanup of the stage this
        # invocation created.
        assert len(drop_indices) == 1
        assert drop_indices[0] > build_index
        mock_mgr.create_stage.assert_called_once()
        assert "Creating stage @" in result.output
        assert "Recreating stage @" not in result.output

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_build_only_does_not_drop_preexisting_stage(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_poll,
        runner,
        tmp_path,
    ):
        """``--build-only`` skips the upload phase, so it must not drop the
        pre-existing stage it did not create."""
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        mock_poll.return_value = "DONE"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--build-only"])
            assert result.exit_code == 0, result.output

        mock_mgr.build_app_artifact_repo.assert_called_once()
        mock_mgr.create_stage.assert_not_called()
        mock_mgr.drop_stage_if_exists.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_post_build_stage_drop_failure_warns_and_succeeds(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """A failure dropping the stage after a successful build only warns:
        the build already succeeded, so the deploy must still complete."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        # The first drop (recreate during upload) succeeds; the post-build
        # cleanup drop raises.
        mock_mgr.drop_stage_if_exists.side_effect = [
            None,
            ProgrammingError("Insufficient privileges to operate on stage"),
        ]
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output

        assert mock_mgr.drop_stage_if_exists.call_count == 2
        # The deploy still reached the service-creation phase despite the
        # cleanup failure.
        mock_mgr.create_app_service.assert_called_once()
        assert "Could not drop stage" in result.output
        # Telemetry must reflect the failure rather than reporting success.
        drop_span = _get_completed_span("snowflake_app.build.drop_stage")
        assert drop_span[CLIMetricsSpan.ERROR_KEY] == ProgrammingError.__name__

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_create_stage_privilege_error_includes_role_guidance(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
    ):
        """A privilege error while creating the code stage is rewrapped with
        the failed action, the stage object, the role, and a privileges hint."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        create_error = ProgrammingError("Insufficient privileges")
        create_error.errno = 3001

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.stage_exists.return_value = False
        mock_mgr.create_stage.side_effect = create_error
        mock_mgr.current_role.return_value = "APP_DEPLOYER"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 1, result.output
            output = _unwrapped(result.output)
            assert "Failed to create stage 'TEST_DB.TEST_SCHEMA.MY_STAGE'" in output
            # The failing statement was CREATE STAGE, so only that grant is
            # named — not every privilege the phase might use.
            assert "role 'APP_DEPLOYER' has CREATE STAGE on the schema" in output
            assert "OWNERSHIP" not in output
            prepare_span = _get_completed_span("snowflake_app.upload.prepare_stage")
            assert prepare_span[CLIMetricsSpan.ERROR_KEY] == UploadError.__name__
            assert prepare_span[CLIMetricsSpan.ERROR_CODE_KEY] == 3001

        mock_mgr.build_app_artifact_repo.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_unclassified_drop_stage_error_reports_the_drop_action(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
    ):
        """A drop failure the CLI cannot classify still names the drop action
        and the privilege that statement needs, and falls back to a generic
        role phrase when the role cannot be resolved. Only an explicit
        insufficient-privileges code takes the clear-contents path."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.drop_stage_if_exists.side_effect = ProgrammingError(
            "Insufficient privileges"
        )
        mock_mgr.current_role.return_value = None

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 1, result.output
            output = _unwrapped(result.output)
            assert "Failed to drop stage 'TEST_DB.TEST_SCHEMA.MY_STAGE'" in output
            assert "your role has OWNERSHIP on the stage" in output

        mock_mgr.remove_stage_contents.assert_not_called()
        # Only the create-stage probe ran; the stage was never recreated.
        assert mock_mgr.create_stage.call_count == 1
        mock_mgr.build_app_artifact_repo.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_recreates_an_existing_stage_when_the_role_owns_it(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """The owner path is unchanged: drop, recreate, and drop again once the
        build has consumed the stage."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = _stage_backed_entity()
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        stage_fqn = FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_STAGE")
        mock_mgr = mock_manager_cls.return_value
        mock_mgr.stage_exists.return_value = True
        mock_mgr.upload_to_stage.return_value = [{"source": "a.py", "target": "a.py"}]
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {"url": "my-app.snowflakecomputing.app", "is_upgrading": "false"},
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            assert "Recreating stage" in result.output

        mock_mgr.remove_stage_contents.assert_not_called()
        # Once to check the role may create stages at all, once to recreate the
        # stage the drop removed.
        assert mock_mgr.create_stage.call_args_list == [
            call(stage_fqn, "SNOWFLAKE_SSE"),
            call(stage_fqn, "SNOWFLAKE_SSE"),
        ]
        # Dropped once to recreate it, and again after the build consumed it.
        assert mock_mgr.drop_stage_if_exists.call_args_list == [
            call(stage_fqn),
            call(stage_fqn),
        ]

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_clears_an_existing_stage_the_role_does_not_own(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """A role with WRITE but not OWNERSHIP could never redeploy, because
        the stage was always dropped first. It now clears the contents instead
        and the deploy completes."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = _stage_backed_entity()
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        stage_fqn = FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_STAGE")
        mock_mgr = mock_manager_cls.return_value
        mock_mgr.stage_exists.return_value = True
        mock_mgr.drop_stage_if_exists.side_effect = ProgrammingError(
            "Insufficient privileges to operate on stage", errno=3001
        )
        mock_mgr.upload_to_stage.return_value = [{"source": "a.py", "target": "a.py"}]
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {"url": "my-app.snowflakecomputing.app", "is_upgrading": "false"},
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            output = _unwrapped(result.output)
            assert "Clearing stage @TEST_DB.TEST_SCHEMA.MY_STAGE" in output
            assert "because the deploying role cannot drop it" in output
            assert "Files deleted from the project" in output

        mock_mgr.remove_stage_contents.assert_called_once_with(stage_fqn)
        # Only the probe, which is a no-op on a stage that already exists.
        assert mock_mgr.create_stage.call_count == 1
        # The post-build cleanup drop is skipped: this deploy did not create
        # the stage, and dropping it would fail for the same reason.
        assert mock_mgr.drop_stage_if_exists.call_count == 1
        mock_mgr.build_app_artifact_repo.assert_called_once()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_keeps_a_stage_the_role_cannot_create_again(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """A role that may drop the stage but not create one must never lose
        it: the stage is cleared in place instead, and nothing is dropped."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = _stage_backed_entity()
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        stage_fqn = FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_STAGE")
        mock_mgr = mock_manager_cls.return_value
        mock_mgr.stage_exists.return_value = True
        mock_mgr.create_stage.side_effect = ProgrammingError(
            "Insufficient privileges to operate on schema", errno=3001
        )
        mock_mgr.upload_to_stage.return_value = [{"source": "a.py", "target": "a.py"}]
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {"url": "my-app.snowflakecomputing.app", "is_upgrading": "false"},
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            output = _unwrapped(result.output)
            assert "Clearing stage @TEST_DB.TEST_SCHEMA.MY_STAGE" in output
            assert "because the deploying role cannot create it again" in output

        mock_mgr.remove_stage_contents.assert_called_once_with(stage_fqn)
        # Nothing is dropped, before or after the build: the stage could not be
        # brought back.
        mock_mgr.drop_stage_if_exists.assert_not_called()
        mock_mgr.build_app_artifact_repo.assert_called_once()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_reports_a_failure_to_clear_a_stage_it_cannot_drop(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """When the role can neither drop nor clear the stage, the error names
        the clear action and the privilege it needs."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = _stage_backed_entity()
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.stage_exists.return_value = True
        mock_mgr.drop_stage_if_exists.side_effect = ProgrammingError(
            "Insufficient privileges to operate on stage", errno=3001
        )
        mock_mgr.remove_stage_contents.side_effect = ProgrammingError(
            "Insufficient privileges to operate on stage", errno=3001
        )
        mock_mgr.current_role.return_value = "APP_DEPLOYER"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 1, result.output
            output = _unwrapped(result.output)
            assert "Failed to clear stage 'TEST_DB.TEST_SCHEMA.MY_STAGE'" in output
            assert "role 'APP_DEPLOYER' has WRITE on the stage" in output

        # Only the probe, which is a no-op on a stage that already exists.
        assert mock_mgr.create_stage.call_count == 1
        mock_mgr.build_app_artifact_repo.assert_not_called()

    @pytest.mark.parametrize("errno", [2003, 2043])
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_missing_schema_error_points_at_the_database_and_schema(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
        errno,
    ):
        """These codes mean the object is missing or invisible, which in the
        prepare phase almost always means the database or schema does not
        exist. The message must not send the user hunting for a grant."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        # The SHOW STAGES probe is what fails when the schema is missing.
        probe_error = ProgrammingError("Schema 'TEST_DB.TEST_SCHEMA' does not exist")
        probe_error.errno = errno

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.stage_exists.side_effect = probe_error
        mock_mgr.current_role.return_value = "APP_DEPLOYER"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 1, result.output
            output = _unwrapped(result.output)
            assert "Failed to look up stage 'TEST_DB.TEST_SCHEMA.MY_STAGE'" in output
            assert "Database 'TEST_DB' or schema 'TEST_SCHEMA' does not exist" in output
            assert "Create the schema, or correct the database and schema" in output
            assert "OWNERSHIP" not in output
            prepare_span = _get_completed_span("snowflake_app.upload.prepare_stage")
            assert prepare_span[CLIMetricsSpan.ERROR_CODE_KEY] == errno

        mock_mgr.create_stage.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_unsupported_feature_error_names_the_encryption_type(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
    ):
        """The likely trigger for 60119 on CREATE STAGE is the requested
        encryption type, so the message says which one was asked for."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        create_error = ProgrammingError("Unsupported feature 'SNOWFLAKE_SSE'")
        create_error.errno = 60119

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.stage_exists.return_value = False
        mock_mgr.create_stage.side_effect = create_error
        mock_mgr.current_role.return_value = "APP_DEPLOYER"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 1, result.output
            output = _unwrapped(result.output)
            assert "does not support a stage with ENCRYPTION" in output
            assert "(TYPE = 'SNOWFLAKE_SSE')" in output
            assert "Set a different encryption_type on the code stage" in output
            prepare_span = _get_completed_span("snowflake_app.upload.prepare_stage")
            assert prepare_span[CLIMetricsSpan.ERROR_CODE_KEY] == 60119

        mock_mgr.build_app_artifact_repo.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "USER$DEV",
            "schema": "PUBLIC",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "USER$DEV",
            "artifact_repo_schema": "PUBLIC",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_create_workspace_privilege_error_includes_role_guidance(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
    ):
        """A privilege error while creating the workspace is rewrapped with the
        failed action, the workspace object, the role, and a privileges hint."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "USER$DEV"
        fqn.schema = "PUBLIC"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "SNOWFLAKE_APPS"
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        create_error = ProgrammingError("Insufficient privileges")
        create_error.errno = 3001

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = (
            "snow://workspace/USER$DEV.PUBLIC.SNOWFLAKE_APPS/versions/live/MY_APP"
        )
        mock_mgr.create_workspace.side_effect = create_error
        mock_mgr.current_role.return_value = "APP_DEPLOYER"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 1, result.output
            output = _unwrapped(result.output)
            assert (
                "Failed to create workspace 'USER$DEV.PUBLIC.SNOWFLAKE_APPS'" in output
            )
            assert "role 'APP_DEPLOYER' has CREATE WORKSPACE on the schema" in output
            prepare_span = _get_completed_span("snowflake_app.upload.prepare_workspace")
            assert prepare_span[CLIMetricsSpan.ERROR_KEY] == UploadError.__name__
            assert prepare_span[CLIMetricsSpan.ERROR_CODE_KEY] == 3001

        mock_mgr.clear_workspace_subdirectory.assert_not_called()
        mock_mgr.build_app_artifact_repo.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_regular_db_falls_back_to_stage_when_workspace_fails(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """On a regular (non-personal) database, a workspace failure at deploy
        time falls back to the stage flow: the code is uploaded to a
        ``<app>_CODE`` stage, the build consumes it, and it is dropped after the
        build. Mirrors the ``snow app setup`` privilege fallback for roles that
        cannot create a workspace."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "SNOWFLAKE_APPS"
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        workspace_error = ProgrammingError("Insufficient privileges")
        workspace_error.errno = 3001

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = (
            "snow://workspace/TEST_DB.TEST_SCHEMA.SNOWFLAKE_APPS/versions/live/MY_APP"
        )
        # The workspace cannot be created for this role; deploy must recover by
        # switching to a stage instead of failing.
        mock_mgr.create_workspace.side_effect = workspace_error
        mock_mgr.current_role.return_value = "APP_DEPLOYER"
        mock_mgr.stage_exists.return_value = False
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {"url": "my-app.snowflakecomputing.app", "is_upgrading": "false"},
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            assert "Falling back to a stage" in result.output
            # The workspace failure must reach the caller as the raw
            # ProgrammingError. Wrapping it in an UploadError would satisfy
            # no `except ProgrammingError` and silently kill this fallback.
            prepare_span = _get_completed_span("snowflake_app.upload.prepare_workspace")
            assert prepare_span[CLIMetricsSpan.ERROR_KEY] == ProgrammingError.__name__

        fallback_stage_fqn = FQN(
            database="TEST_DB", schema="TEST_SCHEMA", name="MY_APP_CODE"
        )
        mock_mgr.create_workspace.assert_called_once()
        mock_mgr.create_stage.assert_called_once_with(
            fallback_stage_fqn, "SNOWFLAKE_SSE"
        )
        # The build consumes the fallback stage (not a workspace URI) ...
        assert (
            mock_mgr.build_app_artifact_repo.call_args.kwargs["stage_fqn"]
            == fallback_stage_fqn
        )
        assert "source_uri" not in mock_mgr.build_app_artifact_repo.call_args.kwargs
        # ... and the created stage is dropped once the build completes.
        mock_mgr.drop_stage_if_exists.assert_called_once_with(fallback_stage_fqn)

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "USER$DEV",
            "schema": "PUBLIC",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "USER$DEV",
            "artifact_repo_schema": "PUBLIC",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_clear_workspace_privilege_error_includes_role_guidance(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
    ):
        """A privilege error while clearing existing workspace files reports the
        clear action and the WRITE privilege hint, and falls back to a generic
        role phrase when the role cannot be resolved."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "USER$DEV"
        fqn.schema = "PUBLIC"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "SNOWFLAKE_APPS"
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = (
            "snow://workspace/USER$DEV.PUBLIC.SNOWFLAKE_APPS/versions/live/MY_APP"
        )
        mock_mgr.clear_workspace_subdirectory.side_effect = ProgrammingError(
            "Insufficient privileges"
        )
        mock_mgr.current_role.return_value = None

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 1, result.output
            output = _unwrapped(result.output)
            assert (
                "Failed to clear workspace files 'USER$DEV.PUBLIC.SNOWFLAKE_APPS'"
                in output
            )
            assert "your role has WRITE on the workspace" in output

        mock_mgr.create_workspace.assert_called_once()
        mock_mgr.build_app_artifact_repo.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "USER$SNOTEBAERT",
            "schema": "PUBLIC",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "USER$SNOTEBAERT",
            "artifact_repo_schema": "PUBLIC",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_personal_db_with_code_stage_is_honored_with_warning(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """An explicit ``code_stage`` pointing at a personal database is honored
        (the stage flow runs), but the user is warned that stages are generally
        unsupported in personal databases."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "USER$SNOTEBAERT"
        fqn.schema = "PUBLIC"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_APP_CODE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: USER$SNOTEBAERT.PUBLIC.BUILD_JOB_123"
        )
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            assert "generally does not support stages" in result.output

        mock_mgr.create_workspace.assert_not_called()
        # Once to probe that the role may create stages, once to recreate the
        # stage after the drop.
        assert mock_mgr.create_stage.call_count == 2
        mock_mgr.build_app_artifact_repo.assert_called_once_with(
            stage_fqn=FQN(
                database="USER$SNOTEBAERT", schema="PUBLIC", name="MY_APP_CODE"
            ),
            artifact_repo_fqn="USER$SNOTEBAERT.PUBLIC.MY_APP_REPO",
            app_id="MY_APP",
            compute_pool="BUILD_POOL",
            database="USER$SNOTEBAERT",
            schema="PUBLIC",
            runtime_image="runtime:latest",
            build_eai="MY_EAI",
            project_type="",
            build_job_location=None,
        )

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_skips_create_when_artifact_repo_exists(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """Deploy skips CREATE ARTIFACT REPOSITORY when repo already exists."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        project_paths = ProjectPaths(project_root=tmp_path)
        mock_perform_bundle.return_value = project_paths

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = _WORKSPACE_BUILD_SOURCE_URI
        mock_mgr.artifact_repo_exists.return_value = True
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output

        mock_mgr.artifact_repo_exists.assert_called_once()
        mock_mgr.create_artifact_repo.assert_not_called()
        mock_mgr.build_app_artifact_repo.assert_called_once()

    # ── Phase flag tests ──────────────────────────────────────────────

    def test_mutually_exclusive_phase_flags(self, runner, tmp_path):
        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--upload-only", "--build-only"])
            assert result.exit_code == 1
            assert "Only one of" in result.output

            result = runner.invoke(["app", "deploy", "--upload-only", "--promote-only"])
            assert result.exit_code == 1
            assert "Only one of" in result.output

            result = runner.invoke(["app", "deploy", "--build-only", "--promote-only"])
            assert result.exit_code == 1
            assert "Only one of" in result.output

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_no_phase_flags_runs_all_phases(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """Deploy with no phase flags runs upload, build, and deploy."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "MY_APP_CODE"
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        entity.runtime_image = ""
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        project_paths = ProjectPaths(project_root=tmp_path)
        mock_perform_bundle.return_value = project_paths

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = _WORKSPACE_BUILD_SOURCE_URI
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        mock_poll.side_effect = [
            "DONE",  # build status poll
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },  # describe poll
        ]

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            assert "App ready at" in result.output

        mock_mgr.create_workspace.assert_called_once()
        mock_perform_bundle.assert_called_once()
        mock_mgr.artifact_repo_exists.assert_called_once()
        mock_mgr.create_artifact_repo.assert_called_once()
        mock_mgr.build_app_artifact_repo.assert_called_once()
        mock_mgr.create_app_service.assert_called_once()

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_upload_only_runs_upload_and_stops(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
    ):
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock(database="TEST_DB", schema="TEST_SCHEMA")
        fqn.name = "MY_APP"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "MY_APP_CODE"
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        project_paths = ProjectPaths(project_root=tmp_path)
        mock_perform_bundle.return_value = project_paths

        mock_mgr = mock_manager_cls.return_value

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--upload-only"])
            assert result.exit_code == 0, result.output
            assert "Artifacts uploaded" in result.output

        mock_mgr.create_workspace.assert_called_once()
        mock_perform_bundle.assert_called_once()
        mock_mgr.build_app_artifact_repo.assert_not_called()
        mock_mgr.create_app_service.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_build_only_runs_build_and_stops(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_poll,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        entity.runtime_image = ""
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = _WORKSPACE_BUILD_SOURCE_URI
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        mock_poll.return_value = "DONE"

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--build-only"])
            assert result.exit_code == 0, result.output
            assert "Build completed successfully" in result.output

        mock_mgr.artifact_repo_exists.assert_called_once()
        mock_mgr.create_artifact_repo.assert_called_once()
        mock_mgr.build_app_artifact_repo.assert_called_once()
        mock_mgr.create_app_service.assert_not_called()
        mock_mgr.create_stage.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": None,
            "service_compute_pool": "SVC_POOL",
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_promote_only_runs_deploy_and_stops(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_poll,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_poll.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--promote-only"])
            assert result.exit_code == 0, result.output
            assert "App ready at" in result.output

        mock_mgr.create_app_service.assert_called_once()
        mock_mgr.build_app_artifact_repo.assert_not_called()
        mock_mgr.create_stage.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": None,
            "service_compute_pool": "SVC_POOL",
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_only_alias_still_runs_promote_phase(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_poll,
        runner,
        tmp_path,
    ):
        # ``--deploy-only`` is a hidden, backward-compatible alias for
        # ``--promote-only`` and must behave identically.
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_poll.return_value = {
            "url": "my-app.snowflakecomputing.app",
            "is_upgrading": "false",
        }

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--deploy-only"])
            assert result.exit_code == 0, result.output
            assert "App ready at" in result.output

        mock_mgr.create_app_service.assert_called_once()
        mock_mgr.build_app_artifact_repo.assert_not_called()
        mock_mgr.create_stage.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": None,
            "build_compute_pool": None,
            "service_compute_pool": None,
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_upload_only_skips_build_and_deploy_validation(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
    ):
        """--upload-only should not require build_compute_pool, service_compute_pool, or query_warehouse."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock(database="TEST_DB", schema="TEST_SCHEMA")
        fqn.name = "MY_APP"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--upload-only"])
            assert result.exit_code == 0, result.output
            assert "build_compute_pool is required" not in result.output
            assert "service_compute_pool is required" not in result.output
            assert "query_warehouse is required" not in result.output

    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": None,
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": None,
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_build_only_skips_deploy_validation(
        self, mock_resolve, mock_get_entity, mock_defaults, runner, tmp_path
    ):
        """--build-only should not require service_compute_pool or query_warehouse."""
        entity = Mock()
        fqn = Mock(database="TEST_DB", schema="TEST_SCHEMA")
        fqn.name = "MY_APP"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        from tests_common import change_directory

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy", "--build-only"])
            assert "service_compute_pool is required" not in result.output
            assert "query_warehouse is required" not in result.output

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "YML_BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_compute_pools_passed_through_to_server(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """Resolved ``build_compute_pool`` / ``service_compute_pool`` values
        are forwarded to ``SYSTEM$SPCS_TEST_BUILD_APP_ARTIFACT_REPO`` and
        emitted as an ``IN COMPUTE POOL`` clause on
        ``CREATE APPLICATION SERVICE``, with no managed-pool warning."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "MY_APP_CODE"
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = Mock()
        entity.build_compute_pool.name = "YML_BUILD_POOL"
        entity.service_compute_pool = Mock()
        entity.service_compute_pool.name = "YML_SVC_POOL"
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = _WORKSPACE_BUILD_SOURCE_URI
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            assert "managed compute pools" not in result.output
            assert "may not honor this value" not in result.output

        _, build_kwargs = mock_mgr.build_app_artifact_repo.call_args
        assert build_kwargs["compute_pool"] == "YML_BUILD_POOL"

        _, create_kwargs = mock_mgr.create_app_service.call_args
        assert create_kwargs["compute_pool"] == "SVC_POOL"

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": None,
            "service_compute_pool": None,
            "build_eai": None,
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_no_compute_pools_lets_server_allocate(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """When neither ``snowflake.yml`` nor account parameters provide
        compute pools, deploy forwards ``None`` so the server allocates the
        pools itself (no ``IN COMPUTE POOL`` clause, empty 4th build arg)."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "MY_APP_CODE"
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = _WORKSPACE_BUILD_SOURCE_URI
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            assert "managed compute pools" not in result.output

        _, build_kwargs = mock_mgr.build_app_artifact_repo.call_args
        assert build_kwargs["compute_pool"] is None

        _, create_kwargs = mock_mgr.create_app_service.call_args
        assert create_kwargs["compute_pool"] is None

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_records_uploaded_file_count_for_workspace(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """The workspace upload records how many files were uploaded."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "MY_APP_CODE"
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = _WORKSPACE_BUILD_SOURCE_URI
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        mock_mgr.upload_to_workspace.return_value = [
            {"source": "a.py", "target": "a.py"},
            {"source": "pkg/b.py", "target": "pkg/b.py"},
            {"source": "pkg/c.py", "target": "pkg/c.py"},
        ]
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            metrics = get_cli_context_manager().metrics
            assert metrics.get_counter(FILES_UPLOADED_COUNTER) == 3

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_records_uploaded_file_count_for_stage(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """The legacy stage upload records how many files were uploaded."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        mock_mgr.upload_to_stage.return_value = [
            {"source": "a.py", "target": "a.py"},
            {"source": "pkg/b.py", "target": "pkg/b.py"},
        ]
        mock_poll.side_effect = [
            "DONE",
            {
                "url": "my-app.snowflakecomputing.app",
                "is_upgrading": "false",
            },
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            metrics = get_cli_context_manager().metrics
            assert metrics.get_counter(FILES_UPLOADED_COUNTER) == 2

    @pytest.mark.parametrize(
        "error, expected_phrases",
        [
            pytest.param(
                ProgrammingError("Stage does not exist or not authorized", errno=2003),
                [
                    "existed when the upload started and is gone now",
                    "concurrent deploys",
                ],
                id="stage-vanished-mid-upload",
            ),
            pytest.param(
                OperationalError("Failed to upload file", errno=253003),
                ["transfer to cloud storage failed", "transient network problem"],
                id="transfer-failure",
            ),
            pytest.param(
                ProgrammingError("SQL compilation error", errno=1003),
                ["could not compile the statement"],
                id="sql-compilation",
            ),
        ],
    )
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_stage_push_failure_reports_the_target_and_progress(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
        error,
        expected_phrases,
    ):
        """A failure mid-upload names the stage it was writing to, how far it
        got, and what to do — rather than surfacing a raw connector traceback.
        ``OperationalError`` counts: an ``except ProgrammingError`` misses it."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.stage_exists.return_value = False
        mock_mgr.current_role.return_value = "APP_DEPLOYER"
        mock_mgr.upload_to_stage.side_effect = _uploads_then_raises(
            [
                {"source": "a.py", "target": "a.py"},
                {"source": "pkg/b.py", "target": "pkg/b.py"},
            ],
            error,
        )

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 1, result.output
            output = _unwrapped(result.output)
            assert "Failed to upload files to @TEST_DB.TEST_SCHEMA.MY_STAGE" in output
            assert "after 2 files had already uploaded" in output
            for phrase in expected_phrases:
                assert phrase in output
            push_span = _get_completed_span("snowflake_app.upload.push_stage_files")
            assert push_span[CLIMetricsSpan.ERROR_KEY] == UploadError.__name__
            assert push_span[CLIMetricsSpan.ERROR_CODE_KEY] == error.errno
            # The progress counter is still recorded when the upload fails.
            metrics = get_cli_context_manager().metrics
            assert metrics.get_counter(FILES_UPLOADED_COUNTER) == 2

        mock_mgr.build_app_artifact_repo.assert_not_called()

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_push_failure_names_a_vanished_file(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
    ):
        """A local filesystem error identifies its own file, so the message
        can name it."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = Mock(
            encryption_type="SNOWFLAKE_SSE",
            database=None,
            schema_=None,
        )
        entity.code_stage.name = "MY_STAGE"
        entity.code_workspace = None
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        vanished = FileNotFoundError(2, "No such file or directory")
        vanished.filename = "pkg/gone.py"

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.stage_exists.return_value = False
        mock_mgr.current_role.return_value = "APP_DEPLOYER"
        mock_mgr.upload_to_stage.side_effect = _uploads_then_raises([], vanished)

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 1, result.output
            output = _unwrapped(result.output)
            assert "Failed to upload 'pkg/gone.py'" in output
            assert "@TEST_DB.TEST_SCHEMA.MY_STAGE" in output
            assert "removed from the bundle before it could be uploaded" in output
            # Nothing uploaded, so no progress clause.
            assert "had already uploaded" not in output

    @patch("snowflake.cli._plugins.apps.commands._poll_until")
    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_workspace_push_sql_error_still_falls_back_to_a_stage(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        mock_poll,
        runner,
        tmp_path,
    ):
        """On a regular database a SQL error during the workspace push must
        stay raw, so ``_upload_app_code`` can still fall back to a stage."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "SNOWFLAKE_APPS"
        entity.artifacts = []
        entity.meta = None
        entity.runtime_image = "runtime:latest"
        entity.query_warehouse = "WH"
        entity.artifact_repository = None
        entity.build_compute_pool = None
        entity.service_compute_pool = None
        entity.build_eai = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = (
            "snow://workspace/TEST_DB.TEST_SCHEMA.SNOWFLAKE_APPS/versions/live/MY_APP"
        )
        mock_mgr.upload_to_workspace.side_effect = _uploads_then_raises(
            [],
            ProgrammingError("Workspace not authorized", errno=3001),
        )
        mock_mgr.upload_to_stage.return_value = [{"source": "a.py", "target": "a.py"}]
        mock_mgr.current_role.return_value = "APP_DEPLOYER"
        mock_mgr.stage_exists.return_value = False
        mock_mgr.artifact_repo_exists.return_value = False
        mock_mgr.build_app_artifact_repo.return_value = (
            "Build job submitted: TEST_DB.TEST_SCHEMA.BUILD_JOB_123"
        )
        _real_manager = SnowflakeAppManager()
        mock_mgr.resolve_application_service_url_from_describe.side_effect = (
            _real_manager.resolve_application_service_url_from_describe
        )
        mock_poll.side_effect = [
            "DONE",
            {"url": "my-app.snowflakecomputing.app", "is_upgrading": "false"},
        ]

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 0, result.output
            assert "Falling back to a stage" in result.output
            push_span = _get_completed_span("snowflake_app.upload.push_workspace_files")
            assert push_span[CLIMetricsSpan.ERROR_KEY] == ProgrammingError.__name__

        mock_mgr.create_stage.assert_called_once_with(
            FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_APP_CODE"),
            "SNOWFLAKE_SSE",
        )

    @patch("snowflake.cli._plugins.apps.commands.perform_bundle")
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "query_warehouse": "WH",
            "build_compute_pool": "BUILD_POOL",
            "service_compute_pool": "SVC_POOL",
            "build_eai": "MY_EAI",
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
            "artifact_repository": "MY_APP_REPO",
            "artifact_repo_database": "TEST_DB",
            "artifact_repo_schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_deploy_workspace_push_transfer_failure_is_reported(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_perform_bundle,
        runner,
        tmp_path,
    ):
        """A transfer failure is not something the stage fallback can fix, so
        it is reported rather than left raw."""
        from snowflake.cli.api.project.project_paths import ProjectPaths

        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = Mock(database=None, schema_=None)
        entity.code_workspace.name = "SNOWFLAKE_APPS"
        entity.artifacts = []
        entity.meta = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        bundle_dir = tmp_path / "output" / "bundle"
        bundle_dir.mkdir(parents=True)
        mock_perform_bundle.return_value = ProjectPaths(project_root=tmp_path)

        workspace_uri = (
            "snow://workspace/TEST_DB.TEST_SCHEMA.SNOWFLAKE_APPS/versions/live/MY_APP"
        )
        mock_mgr = mock_manager_cls.return_value
        mock_mgr.workspace_subdirectory_uri.return_value = workspace_uri
        mock_mgr.upload_to_workspace.side_effect = _uploads_then_raises(
            [{"source": "a.py", "target": "a.py"}],
            OperationalError("Failed to upload file", errno=253003),
        )
        mock_mgr.current_role.return_value = "APP_DEPLOYER"

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "deploy"])
            assert result.exit_code == 1, result.output
            output = _unwrapped(result.output)
            assert f"Failed to upload files to {workspace_uri}" in output
            assert "after 1 file had already uploaded" in output
            assert "transfer to cloud storage failed" in output
            push_span = _get_completed_span("snowflake_app.upload.push_workspace_files")
            assert push_span[CLIMetricsSpan.ERROR_CODE_KEY] == 253003

        # No stage fallback was attempted for a non-SQL failure.
        mock_mgr.create_stage.assert_not_called()


class TestTeardownCommand:
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_teardown_detects_application_service_and_drops_it(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.describe_app_service.return_value = {}

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            result = runner.invoke(["app", "teardown", "--force"])

        assert result.exit_code == 0, result.output
        assert (
            "Successfully dropped application service TEST_DB.TEST_SCHEMA.MY_APP."
            in result.output
        )
        mock_mgr.drop_app_service_if_exists.assert_called_once_with(
            FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_APP")
        )
        mock_mgr.drop_stage_if_exists.assert_called_once_with(
            FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_APP_CODE")
        )

    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_teardown_fails_when_application_service_still_exists(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        runner,
        tmp_path,
    ):
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.describe_app_service.return_value = {"status": "READY"}

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "teardown", "--force"])

        assert result.exit_code == 1
        assert (
            "Failed to drop application service TEST_DB.TEST_SCHEMA.MY_APP."
            in result.output
        )
        assert "Successfully dropped" not in result.output
        mock_mgr.drop_app_service_if_exists.assert_called_once_with(
            FQN(database="TEST_DB", schema="TEST_SCHEMA", name="MY_APP")
        )
        mock_mgr.drop_stage_if_exists.assert_not_called()
        span = _get_completed_span("snowflake_app.teardown.drop_service")
        assert span[CLIMetricsSpan.ERROR_KEY] == CliError.__name__

    @patch("snowflake.cli._plugins.apps.commands.typer.confirm", return_value=True)
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_teardown_records_confirm_span_when_not_forced(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_confirm,
        runner,
        tmp_path,
    ):
        """Without ``--force`` the interactive prompt is wrapped in a
        ``snowflake_app.teardown.confirm`` span so the user-input wait is
        attributable rather than untracked."""
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.describe_app_service.return_value = {}

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "teardown"])

        assert result.exit_code == 0, result.output
        mock_confirm.assert_called_once()
        span = _get_completed_span("snowflake_app.teardown.confirm")
        assert span[CLIMetricsSpan.ERROR_KEY] is None

    @patch("snowflake.cli._plugins.apps.commands.typer.confirm", return_value=False)
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_teardown_records_confirm_span_when_cancelled(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_confirm,
        runner,
        tmp_path,
    ):
        """Declining the prompt still records the confirm span and drops
        nothing."""
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "teardown"])

        assert result.exit_code == 0, result.output
        assert "Teardown cancelled." in result.output
        mock_mgr.drop_app_service_if_exists.assert_not_called()
        span = _get_completed_span("snowflake_app.teardown.confirm")
        assert span[CLIMetricsSpan.ERROR_KEY] is None

    @patch("snowflake.cli._plugins.apps.commands.typer.confirm", return_value=True)
    @patch("snowflake.cli._plugins.apps.commands.SnowflakeAppManager")
    @patch(
        RESOLVE_DEPLOY_DEFAULTS,
        return_value={
            "database": "TEST_DB",
            "schema": "TEST_SCHEMA",
        },
    )
    @patch("snowflake.cli._plugins.apps.commands._get_entity")
    @patch(
        "snowflake.cli._plugins.apps.commands._resolve_entity_id",
        return_value="my_app",
    )
    def test_teardown_records_root_span(
        self,
        mock_resolve,
        mock_get_entity,
        mock_defaults,
        mock_manager_cls,
        mock_confirm,
        runner,
        tmp_path,
    ):
        """``snow app teardown`` wraps the whole command in a top-level
        ``snowflake_app.teardown`` span; its instrumented steps (default
        resolution, the confirm prompt, and the service drop) nest under it."""
        entity = Mock()
        fqn = Mock()
        fqn.name = "MY_APP"
        fqn.database = "TEST_DB"
        fqn.schema = "TEST_SCHEMA"
        entity.fqn = fqn
        entity.code_stage = None
        entity.code_workspace = None
        entity.artifact_repository = None
        mock_get_entity.return_value = entity

        mock_mgr = mock_manager_cls.return_value
        mock_mgr.describe_app_service.return_value = {}

        with change_directory(tmp_path):
            _write_snowflake_app_yml(tmp_path)
            _reset_command_metrics()
            result = runner.invoke(["app", "teardown"])

        assert result.exit_code == 0, result.output
        root_span = _get_completed_span("snowflake_app.teardown")
        assert root_span[CLIMetricsSpan.ERROR_KEY] is None
        root_id = root_span[CLIMetricsSpan.ID_KEY]
        for child in (
            "snowflake_app.teardown.resolve_defaults",
            "snowflake_app.teardown.confirm",
            "snowflake_app.teardown.drop_service",
        ):
            assert _get_completed_span(child)[CLIMetricsSpan.PARENT_ID_KEY] == root_id
