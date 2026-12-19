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

from __future__ import annotations

import base64
import json
import signal
from typing import Dict, List, Optional
from unittest import mock

import pytest
import requests
from snowflake.cli._plugins.dbt.constants import OUTPUT_COLUMN_NAME, RESULT_COLUMN_NAME
from snowflake.cli._plugins.dbt.manager import DBTManager
from snowflake.cli._plugins.dbt.run_logs import (
    DbtRunLogsClient,
    RunEndedWithoutLogError,
    ServerSentEvent,
    parse_server_sent_events,
)
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.connector.errors import ProgrammingError

from tests_common.feature_flag_utils import with_feature_flags

QUERY_ID = "01b2c3d4-0000-1111-0000-000123456789"
SERVER_URL = "https://account.snowflakecomputing.com"
LOGS_URL = f"{SERVER_URL}/api/v2/dbt/runs/{QUERY_ID}/logs"
RUN_FINISHED = (
    "A completed dbt run cannot be streamed. "
    "Read its log with Accept: text/plain or SYSTEM$GET_DBT_LOG."
)
LIVE_LOG_NOT_AVAILABLE = (
    "The live log of this dbt run is not available. "
    "Read its log with SYSTEM$GET_DBT_LOG after the run finishes."
)


class FakeResponse:
    def __init__(
        self,
        status_code: int = 200,
        content_type: str = "text/plain;charset=UTF-8",
        body: bytes = b"",
        lines: Optional[List[bytes]] = None,
        headers: Optional[Dict[str, str]] = None,
        fail_after_lines: Optional[Exception] = None,
    ):
        self.status_code = status_code
        self.headers = {"Content-Type": content_type, **(headers or {})}
        self.content = body
        self._lines = lines or []
        self._fail_after_lines = fail_after_lines

    @property
    def ok(self) -> bool:
        return self.status_code < 400

    @property
    def text(self) -> str:
        return self.content.decode("utf-8")

    def json(self):
        return json.loads(self.content)

    def iter_lines(self, chunk_size=None):
        yield from self._lines
        if self._fail_after_lines is not None:
            raise self._fail_after_lines

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def error_response(status: int, code: str = "", message: str = "", **kwargs):
    body = json.dumps({"code": code, "message": message}).encode() if message else b""
    return FakeResponse(
        status_code=status, content_type="application/json", body=body, **kwargs
    )


def sse(*events: tuple) -> List[bytes]:
    """Encodes (event, data, id) tuples as SSE lines, starting with a keep-alive."""
    lines = [b":", b""]
    for event, data, event_id in events:
        lines += [f"event: {event}".encode(), f"id: {event_id}".encode()]
        if data:
            lines.append(f"data: {data}".encode())
        lines.append(b"")
    return lines


def log_event(content: bytes, offset: int) -> tuple:
    return "log", base64.b64encode(content).decode(), offset


def cursor(run_id: str, offset: int) -> str:
    """An event id positioned in one run, as the server encodes it."""
    raw = f"{run_id}:{offset}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def stream_response(*events: tuple, **kwargs) -> FakeResponse:
    return FakeResponse(
        content_type="text/event-stream;charset=UTF-8", lines=sse(*events), **kwargs
    )


@pytest.fixture
def connection():
    conn = mock.Mock()
    conn.rest.server_url = SERVER_URL
    conn.rest.token = "session-token"
    conn.is_still_running.return_value = True
    return conn


@pytest.fixture
def sleep():
    return mock.Mock()


@pytest.fixture
def mock_get():
    with mock.patch("snowflake.cli._plugins.dbt.run_logs.requests.get") as get:
        yield get


def client(connection, sleep) -> DbtRunLogsClient:
    return DbtRunLogsClient(connection, sleep=sleep)


class TestParseServerSentEvents:
    def test_parses_named_events_and_skips_comments(self):
        lines = [":", "", "event: log", "id: 5", "data: aGVsbG8=", "", ": ping", ""]

        assert list(parse_server_sent_events(lines)) == [
            ServerSentEvent("log", "aGVsbG8=", "5")
        ]

    def test_dispatches_a_named_event_without_data(self):
        assert list(parse_server_sent_events(["event: done", "id: 9", ""])) == [
            ServerSentEvent("done", "", "9")
        ]

    def test_joins_multi_line_data(self):
        lines = ["event: error", "data: {", 'data: "code": "1"}', ""]

        assert list(parse_server_sent_events(lines)) == [
            ServerSentEvent("error", '{\n"code": "1"}', None)
        ]

    def test_drops_an_event_cut_off_by_the_end_of_the_stream(self):
        assert list(parse_server_sent_events(["event: log", "data: x"])) == []


class TestRead:
    def test_returns_the_log_and_sends_the_session_token(
        self, connection, sleep, mock_get
    ):
        mock_get.return_value = FakeResponse(body="line 1\nline 2 ✓".encode())

        assert client(connection, sleep).read(QUERY_ID) == "line 1\nline 2 ✓"

        url = mock_get.call_args.args[0]
        headers = mock_get.call_args.kwargs["headers"]
        assert url == LOGS_URL
        assert headers["Accept"] == "text/plain"
        assert headers["Authorization"] == 'Snowflake Token="session-token"'
        assert "Last-Event-ID" not in headers

    def test_quotes_the_query_id_in_the_path(self, connection, sleep, mock_get):
        mock_get.return_value = FakeResponse(body=b"")

        client(connection, sleep).read("a/b")

        assert mock_get.call_args.args[0].endswith("/api/v2/dbt/runs/a%2Fb/logs")

    @pytest.mark.parametrize(
        "status, code, message",
        [
            (406, "513368", RUN_FINISHED),
            (404, "513364", "dbt run not found or access denied"),
            (
                404,
                "513311",
                "Operation not supported for WORKSPACE DBT runs. "
                "View details in the workspace.",
            ),
            (
                429,
                "513360",
                "Too many dbt live log streams are open. "
                "Retry after the time in the Retry-After header.",
            ),
        ],
    )
    def test_error_shows_the_server_message(
        self, connection, sleep, mock_get, status, code, message
    ):
        mock_get.return_value = error_response(status, code=code, message=message)

        with pytest.raises(CliError) as error:
            client(connection, sleep).read(QUERY_ID)

        assert error.value.message == message
        assert error.value.errno == int(code)

    def test_running_run_points_to_follow(self, connection, sleep, mock_get):
        mock_get.return_value = error_response(
            406,
            code="513371",
            message="The log of a running dbt run cannot be read as plain text. "
            "Stream it with Accept: text/event-stream.",
        )

        with pytest.raises(CliError) as error:
            client(connection, sleep).read(QUERY_ID)

        assert error.value.message == (
            f"dbt run {QUERY_ID} is still running. Stream its log with "
            f"snow dbt logs {QUERY_ID} --follow."
        )
        assert error.value.errno == 513371

    @pytest.mark.parametrize("status", [401, 404])
    def test_error_without_a_message_shows_the_status(
        self, connection, sleep, mock_get, status
    ):
        mock_get.return_value = error_response(status)

        with pytest.raises(CliError, match=f"failed with HTTP {status}"):
            client(connection, sleep).read(QUERY_ID)

    def test_closed_session_is_refused_before_any_request(
        self, connection, sleep, mock_get
    ):
        connection.rest.token = None

        with pytest.raises(CliError, match="session is closed"):
            client(connection, sleep).read(QUERY_ID)
        mock_get.assert_not_called()


class TestReadRetries:
    def test_retries_a_server_error_then_returns_the_log(
        self, connection, sleep, mock_get
    ):
        mock_get.side_effect = [
            error_response(500, code="", message="Unavailable."),
            FakeResponse(body=b"one\ntwo"),
        ]

        assert client(connection, sleep).read(QUERY_ID) == "one\ntwo"
        sleep.assert_called_once_with(2)

    def test_server_error_that_keeps_failing_shows_the_server_message(
        self, connection, sleep, mock_get
    ):
        mock_get.return_value = error_response(500, message="Unavailable.")

        with pytest.raises(CliError, match="Unavailable."):
            client(connection, sleep).read(QUERY_ID)
        assert mock_get.call_count == 5
        assert [c.args[0] for c in sleep.call_args_list] == [2, 4, 8, 16]


class TestFollow:
    def test_streams_whole_lines_across_split_events(self, connection, sleep, mock_get):
        # A line, and the bytes of "✓", are split across events.
        content = "first line\nsecond ✓ line\nlast".encode()
        mock_get.return_value = stream_response(
            log_event(content[:5], 5),
            log_event(content[5:19], 19),
            log_event(content[19:], len(content)),
            ("done", "", len(content)),
        )

        lines = list(client(connection, sleep).follow(QUERY_ID, from_offset=None))

        assert lines == ["first line", "second ✓ line", "last"]
        headers = mock_get.call_args.kwargs["headers"]
        assert headers["Accept"] == "text/event-stream, text/plain"
        assert mock_get.call_args.kwargs["stream"] is True

    def test_prints_a_line_longer_than_the_buffer_limit_in_pieces(
        self, connection, sleep, mock_get
    ):
        mock_get.return_value = stream_response(
            log_event(b"abcdef", 6),
            log_event(b"gh\nij", 11),
            ("done", "", 11),
        )

        with mock.patch(
            "snowflake.cli._plugins.dbt.run_logs._MAX_PENDING_LINE_BYTES", 4
        ):
            lines = list(client(connection, sleep).follow(QUERY_ID, from_offset=None))

        assert lines == ["abcdef", "gh", "ij"]

    def test_starts_from_the_offset(self, connection, sleep, mock_get):
        mock_get.return_value = stream_response(("done", "", 100))

        list(client(connection, sleep).follow(QUERY_ID, from_offset="100"))

        assert mock_get.call_args.args[0] == f"{LOGS_URL}?fromOffset=100"

    def test_resumes_from_the_last_event_id_when_the_stream_ends_early(
        self, connection, sleep, mock_get
    ):
        mock_get.side_effect = [
            stream_response(log_event(b"a\nb", 3)),
            stream_response(log_event(b"c\n", 5), ("done", "", 5)),
        ]

        lines = list(client(connection, sleep).follow(QUERY_ID, from_offset="0"))

        assert lines == ["a", "bc"]
        first, second = mock_get.call_args_list
        assert first.args[0] == f"{LOGS_URL}?fromOffset=0"
        assert "Last-Event-ID" not in first.kwargs["headers"]
        assert second.args[0] == LOGS_URL
        assert second.kwargs["headers"]["Last-Event-ID"] == "3"
        sleep.assert_not_called()

    def test_finished_run_is_printed_whole(self, connection, sleep, mock_get):
        mock_get.return_value = FakeResponse(body=b"done 1\ndone 2")

        lines = list(client(connection, sleep).follow(QUERY_ID, from_offset=None))

        assert lines == ["done 1", "done 2"]

    def test_finished_run_from_an_offset_is_not_printed_whole(
        self, connection, sleep, mock_get
    ):
        mock_get.return_value = FakeResponse(body=b"done 1\ndone 2")

        stream = client(connection, sleep).follow(QUERY_ID, from_offset="100")

        with pytest.raises(CliError, match=f"snow dbt logs {QUERY_ID}"):
            next(stream)

    def test_resuming_a_run_finished_too_long_ago_points_to_the_whole_log(
        self, connection, sleep, mock_get
    ):
        mock_get.return_value = error_response(406, code="513368", message=RUN_FINISHED)

        stream = client(connection, sleep).follow(
            QUERY_ID, from_offset=cursor("results", 120)
        )

        with pytest.raises(CliError, match=f"snow dbt logs {QUERY_ID}") as raised:
            next(stream)

        assert raised.value.errno == 513368

    def test_error_event_for_a_finished_run_points_to_the_whole_log(
        self, connection, sleep, mock_get
    ):
        # A newer attempt of the run finished, so the stream cannot be resumed.
        error = json.dumps({"code": "513368", "message": RUN_FINISHED})
        mock_get.return_value = stream_response(
            log_event(b"one\n", 4), ("error", error, 4)
        )

        stream = client(connection, sleep).follow(QUERY_ID, from_offset=None)

        assert next(stream) == "one"
        with pytest.raises(CliError, match=f"snow dbt logs {QUERY_ID}") as raised:
            next(stream)

        assert "--from-offset" not in raised.value.message
        assert raised.value.errno == 513368

    def test_invalid_offset_shows_the_server_message(self, connection, sleep, mock_get):
        message = (
            "Invalid dbt live log position. fromOffset and Last-Event-ID must be an "
            "event id received from the stream. Reconnect without them to start "
            "from the beginning, or read the log with SYSTEM$GET_DBT_LOG after the "
            "run finishes."
        )
        mock_get.return_value = error_response(400, code="513367", message=message)

        with pytest.raises(CliError) as error:
            list(client(connection, sleep).follow(QUERY_ID, from_offset="100"))

        assert error.value.message == message

    def test_run_finishing_during_a_reconnect_is_not_printed_twice(
        self, connection, sleep, mock_get
    ):
        mock_get.side_effect = [
            stream_response(
                log_event(b"one\n", 4),
                fail_after_lines=requests.ConnectionError("reset"),
            ),
            FakeResponse(body=b"one\ntwo\n"),
        ]

        stream = client(connection, sleep).follow(QUERY_ID, from_offset=None)

        assert next(stream) == "one"
        with pytest.raises(CliError, match=f"snow dbt logs {QUERY_ID}"):
            next(stream)

    def test_restart_drops_the_partial_line_and_starts_over(
        self, connection, sleep, mock_get
    ):
        # The server ends the stream at `restart`; resuming from its id reads
        # the new attempt from its start.
        mock_get.side_effect = [
            stream_response(
                log_event(b"old\npart", 8),
                ("restart", "{}", cursor("1", 0)),
            ),
            stream_response(
                log_event(b"new\n", cursor("1", 4)),
                ("done", "", cursor("1", 4)),
            ),
        ]

        with mock.patch(
            "snowflake.cli._plugins.dbt.run_logs.cli_console.stderr_warning"
        ) as warning:
            lines = list(client(connection, sleep).follow(QUERY_ID, from_offset=None))

        assert lines == ["old", "new"]
        assert "log starts over" in warning.call_args.args[0]
        resumed = mock_get.call_args_list[1]
        assert resumed.args[0] == LOGS_URL
        assert resumed.kwargs["headers"]["Last-Event-ID"] == cursor("1", 0)
        sleep.assert_not_called()

    def test_error_event_stops_with_its_message(self, connection, sleep, mock_get):
        error = json.dumps({"code": "513369", "message": LIVE_LOG_NOT_AVAILABLE})
        mock_get.return_value = stream_response(
            log_event(b"partial\n", 8), ("error", error, 8)
        )

        stream = client(connection, sleep).follow(QUERY_ID, from_offset=None)

        assert next(stream) == "partial"
        with pytest.raises(
            CliError, match="stopped: The live log of this dbt run is not available."
        ) as raised:
            next(stream)

        assert raised.value.errno == 513369

    def test_error_event_prints_the_partial_line_before_it(
        self, connection, sleep, mock_get
    ):
        error = json.dumps({"code": "513369", "message": LIVE_LOG_NOT_AVAILABLE})
        mock_get.return_value = stream_response(
            log_event(b"line\ntail", 9), ("error", error, 9)
        )

        stream = client(connection, sleep).follow(QUERY_ID, from_offset=None)

        assert next(stream) == "line"
        assert next(stream) == "tail"
        with pytest.raises(CliError) as error:
            next(stream)

        assert error.value.message == (
            f"The log stream of dbt run {QUERY_ID} stopped: {LIVE_LOG_NOT_AVAILABLE}"
            " To continue where it stopped, add --from-offset 9."
        )

    def test_invalid_base64_stops_instead_of_printing_wrong_bytes(
        self, connection, sleep, mock_get
    ):
        # Without validation, the "*" would be dropped and "aGk=" decoded to "hi".
        mock_get.return_value = stream_response(("log", "aG*k=", 3))

        with pytest.raises(CliError, match="not valid base64"):
            list(client(connection, sleep).follow(QUERY_ID, from_offset=None))

    def test_stream_of_only_keep_alives_is_resumed_without_a_failure(
        self, connection, sleep, mock_get
    ):
        mock_get.side_effect = [
            # A quiet run: the server sends keep-alives until its time limit.
            FakeResponse(
                content_type="text/event-stream;charset=UTF-8",
                lines=[b": keep-alive", b"", b": keep-alive", b""],
            ),
            stream_response(log_event(b"ok\n", 3), ("done", "", 3)),
        ]

        lines = list(client(connection, sleep).follow(QUERY_ID, from_offset=None))

        assert lines == ["ok"]
        sleep.assert_not_called()

    def test_retries_a_server_error_then_streams(self, connection, sleep, mock_get):
        mock_get.side_effect = [
            error_response(500),
            stream_response(log_event(b"ok\n", 3), ("done", "", 3)),
        ]

        lines = list(client(connection, sleep).follow(QUERY_ID, from_offset=None))

        assert lines == ["ok"]
        sleep.assert_called_once_with(2)

    def test_server_error_that_keeps_failing_shows_the_server_message(
        self, connection, sleep, mock_get
    ):
        mock_get.return_value = error_response(500, message="Service unavailable.")

        with pytest.raises(CliError, match="Service unavailable."):
            list(client(connection, sleep).follow(QUERY_ID, from_offset=None))
        # Five tries: four waits between them.
        assert [c.args[0] for c in sleep.call_args_list] == [2, 4, 8, 16]

    def test_waits_out_a_stream_limit_then_streams(self, connection, sleep, mock_get):
        mock_get.side_effect = [
            error_response(429, headers={"Retry-After": "7"}),
            stream_response(log_event(b"ok\n", 3), ("done", "", 3)),
        ]

        lines = list(client(connection, sleep).follow(QUERY_ID, from_offset=None))

        assert lines == ["ok"]
        sleep.assert_called_once_with(7)

    def test_reconnects_after_a_dropped_connection(self, connection, sleep, mock_get):
        mock_get.side_effect = [
            stream_response(
                log_event(b"one\n", 4),
                fail_after_lines=requests.ConnectionError("reset"),
            ),
            stream_response(log_event(b"two\n", 8), ("done", "", 8)),
        ]

        lines = list(client(connection, sleep).follow(QUERY_ID, from_offset=None))

        assert lines == ["one", "two"]
        assert mock_get.call_args.kwargs["headers"]["Last-Event-ID"] == "4"

    def test_gives_up_with_the_event_id_to_resume_from(
        self, connection, sleep, mock_get
    ):
        # "tail" has no newline yet, so it is printed before giving up.
        event_id = cursor("1", 9)
        mock_get.side_effect = [
            stream_response(
                log_event(b"line\ntail", event_id),
                fail_after_lines=requests.ConnectionError("reset"),
            ),
            *[requests.ConnectionError("refused")] * 4,
        ]

        stream = client(connection, sleep).follow(QUERY_ID, from_offset=None)

        assert next(stream) == "line"
        assert next(stream) == "tail"
        with pytest.raises(CliError, match=f"add --from-offset {event_id}"):
            next(stream)
        # Five failures in a row: four waits between them, then it gives up.
        assert [c.args[0] for c in sleep.call_args_list] == [2, 4, 8, 16]

    def test_waits_for_a_run_it_started_to_be_found(self, connection, sleep, mock_get):
        mock_get.side_effect = [
            error_response(404, message="not found"),
            error_response(404, message="not found"),
            stream_response(log_event(b"ok\n", 3), ("done", "", 3)),
        ]

        lines = list(
            client(connection, sleep).follow(
                QUERY_ID, from_offset=None, wait_for_run=True
            )
        )

        assert lines == ["ok"]
        assert [c.args[0] for c in sleep.call_args_list] == [2, 4]

    def test_a_run_it_started_that_is_never_found_stops_with_the_server_message(
        self, connection, sleep, mock_get
    ):
        mock_get.return_value = error_response(404, message="Run not found.")

        with pytest.raises(CliError, match="Run not found."):
            list(
                client(connection, sleep).follow(
                    QUERY_ID, from_offset=None, wait_for_run=True
                )
            )
        # Five tries: four waits between them.
        assert [c.args[0] for c in sleep.call_args_list] == [2, 4, 8, 16]

    def test_a_run_it_started_that_already_ended_is_not_waited_for(
        self, connection, sleep, mock_get
    ):
        mock_get.return_value = error_response(404, message="Run not found.")
        connection.get_query_status.return_value = "FAILED_WITH_ERROR"
        connection.is_still_running.return_value = False

        with pytest.raises(RunEndedWithoutLogError, match=f"dbt run {QUERY_ID} ended"):
            list(
                client(connection, sleep).follow(
                    QUERY_ID, from_offset=None, wait_for_run=True
                )
            )
        assert mock_get.call_count == 1
        connection.is_still_running.assert_called_once_with("FAILED_WITH_ERROR")
        sleep.assert_not_called()

    def test_a_run_not_found_is_not_waited_for_unless_asked(
        self, connection, sleep, mock_get
    ):
        mock_get.return_value = error_response(404, message="Run not found.")

        with pytest.raises(CliError, match="Run not found."):
            list(client(connection, sleep).follow(QUERY_ID, from_offset=None))
        sleep.assert_not_called()

    def test_a_run_not_found_after_it_was_found_is_not_waited_for(
        self, connection, sleep, mock_get
    ):
        mock_get.side_effect = [
            stream_response(log_event(b"one\n", 4)),
            error_response(404, message="Run not found."),
        ]

        stream = client(connection, sleep).follow(
            QUERY_ID, from_offset=None, wait_for_run=True
        )

        assert next(stream) == "one"
        with pytest.raises(CliError, match="Run not found."):
            next(stream)
        sleep.assert_not_called()

    def test_resumes_from_an_event_id(self, connection, sleep, mock_get):
        event_id = cursor("1", 9)
        mock_get.return_value = stream_response(("done", "", event_id))

        list(client(connection, sleep).follow(QUERY_ID, from_offset=event_id))

        assert mock_get.call_args.args[0] == LOGS_URL
        assert mock_get.call_args.kwargs["headers"]["Last-Event-ID"] == event_id


class TestLogsCommand:
    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    @mock.patch("snowflake.cli._plugins.dbt.commands.DBTManager.get_run_log")
    def test_prints_the_log(self, mock_get_run_log, mock_connect, runner):
        mock_get_run_log.return_value = "line 1\nline 2"

        result = runner.invoke(["dbt", "logs", QUERY_ID])

        assert result.exit_code == 0, result.output
        assert result.output == "line 1\nline 2\n"
        mock_get_run_log.assert_called_once_with(QUERY_ID)

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    @mock.patch("snowflake.cli._plugins.dbt.commands.DBTManager.follow_run_log")
    def test_follow_prints_each_line(self, mock_follow, mock_connect, runner):
        mock_follow.return_value = iter(["a", "b"])

        result = runner.invoke(
            ["dbt", "logs", QUERY_ID, "--follow", "--from-offset", "15861"]
        )

        assert result.exit_code == 0, result.output
        assert result.output == "a\nb\n"
        mock_follow.assert_called_once_with(QUERY_ID, "15861")

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_from_offset_requires_follow(self, mock_connect, runner):
        result = runner.invoke(["dbt", "logs", QUERY_ID, "--from-offset", "10"])

        assert result.exit_code != 0
        assert "--from-offset requires --follow" in result.output

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_from_offset_must_not_be_negative(self, mock_connect, runner):
        result = runner.invoke(
            ["dbt", "logs", QUERY_ID, "--follow", "--from-offset", "-1"]
        )

        assert result.exit_code != 0
        assert "must not be negative" in result.output


EXECUTE = ["dbt", "execute", "pipeline_name", "run"]
FOLLOW_HINT = (
    f"dbt query id: {QUERY_ID}.\n"
    f"You can run snow dbt logs {QUERY_ID} --follow in another session\n"
)


@pytest.fixture
def mock_execute():
    with mock.patch(
        "snowflake.cli._plugins.dbt.commands.DBTManager.execute"
    ) as execute:
        execute.return_value.sfqid = QUERY_ID
        yield execute


@pytest.fixture
def mock_follow():
    with mock.patch(
        "snowflake.cli._plugins.dbt.commands.DBTManager.follow_run_log"
    ) as follow:
        yield follow


@pytest.fixture
def mock_wait_for_result():
    with mock.patch(
        "snowflake.cli._plugins.dbt.commands.DBTManager.wait_for_result"
    ) as wait:
        yield wait


@pytest.fixture
def mock_warning():
    with mock.patch(
        "snowflake.cli._plugins.dbt.commands.cli_console.stderr_warning"
    ) as warning:
        yield warning


@pytest.fixture
def mock_raw_line():
    with mock.patch("snowflake.cli._plugins.dbt.commands.write_raw_line") as write:
        yield write


@pytest.fixture
def mock_cancel():
    with mock.patch("snowflake.cli._plugins.dbt.commands.DBTManager.cancel") as cancel:
        yield cancel


def interrupt(*_args, **_kwargs):
    signal.raise_signal(signal.SIGINT)


def outcome(mock_cursor, success: bool, output: str = "dbt output"):
    return mock_cursor(
        rows=[(success, output)], columns=[RESULT_COLUMN_NAME, OUTPUT_COLUMN_NAME]
    )


def failing_log(*lines: str, error: Exception):
    yield from lines
    raise error


class TestExecuteWithLiveLog:
    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_prints_the_log_as_it_runs_instead_of_the_output(
        self,
        mock_connect,
        runner,
        mock_cursor,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_warning,
    ):
        mock_follow.return_value = iter(["line 1", "line 2"])
        mock_wait_for_result.return_value = outcome(mock_cursor, True)

        result = runner.invoke(EXECUTE)

        assert result.exit_code == 0, result.output
        # The hint comes first, so it shows before a long run's log.
        assert result.output == FOLLOW_HINT + "line 1\nline 2\n"
        # Submitted asynchronously, so the log can be read while it runs.
        assert mock_execute.call_args.args[2] is True
        mock_follow.assert_called_once_with(QUERY_ID, None, wait_for_run=True)
        mock_wait_for_result.assert_called_once_with(QUERY_ID)
        mock_warning.assert_not_called()

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_failed_run_whose_log_was_printed_points_at_the_log(
        self,
        mock_connect,
        runner,
        mock_cursor,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_warning,
    ):
        mock_follow.return_value = iter(["line 1"])
        mock_wait_for_result.return_value = outcome(mock_cursor, False, "dbt failed")

        result = runner.invoke(EXECUTE)

        assert result.exit_code == 1
        assert result.output.startswith(FOLLOW_HINT + "line 1\n")
        assert "dbt run failed. See the log above" in result.output
        assert "dbt failed" not in result.output

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(CliError("Lost the log stream."), id="stream-lost"),
            pytest.param(ValueError("bad event"), id="unexpected"),
        ],
    )
    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_log_that_fails_warns_and_prints_the_output_when_the_run_finishes(
        self,
        mock_connect,
        runner,
        mock_cursor,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_warning,
        error,
    ):
        mock_follow.return_value = failing_log("line 1", error=error)
        mock_wait_for_result.return_value = outcome(mock_cursor, True)

        result = runner.invoke(EXECUTE)

        assert result.exit_code == 0, result.output
        assert result.output.removeprefix(FOLLOW_HINT).split() == [
            "line",
            "1",
            "dbt",
            "output",
        ]
        mock_warning.assert_called_once()
        warning = mock_warning.call_args.args[0]
        assert f"Stopped showing the log of dbt run {QUERY_ID}" in warning
        assert str(error).rstrip(".") in warning
        mock_wait_for_result.assert_called_once_with(QUERY_ID)

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_failed_run_whose_log_failed_shows_its_output(
        self,
        mock_connect,
        runner,
        mock_cursor,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_warning,
    ):
        mock_follow.return_value = failing_log(error=CliError("Run not found."))
        mock_wait_for_result.return_value = outcome(mock_cursor, False, "dbt failed")

        result = runner.invoke(EXECUTE)

        assert result.exit_code == 1
        assert "dbt failed" in result.output
        mock_warning.assert_called_once()

    @pytest.mark.parametrize(
        "success, expected",
        [pytest.param(True, "dbt output", id="success"), (False, "dbt failed")],
    )
    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_empty_log_shows_the_run_output_instead(
        self,
        mock_connect,
        runner,
        mock_cursor,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_warning,
        success,
        expected,
    ):
        mock_follow.return_value = iter([])
        mock_wait_for_result.return_value = outcome(mock_cursor, success, expected)

        result = runner.invoke(EXECUTE)

        assert result.exit_code == (0 if success else 1), result.output
        assert expected in result.output
        assert "See the log above" not in result.output
        mock_warning.assert_not_called()

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_unsupported_command_is_a_usage_error_as_without_the_log(
        self,
        mock_connect,
        runner,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_warning,
    ):
        # An asynchronous run is rejected with its result, not when submitted.
        mock_follow.return_value = failing_log(error=RunEndedWithoutLogError("ended"))
        mock_wait_for_result.side_effect = ProgrammingError(
            msg="DBT command init is not supported.",
            errno=513300,
            sqlstate="0A000",
            sfqid=QUERY_ID,
        )

        result = runner.invoke(["dbt", "execute", "pipeline_name", "init"])

        assert result.exit_code == 2, result.output
        assert "For the commands Snowflake supports, see" in result.output
        mock_warning.assert_not_called()

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_command_with_rich_markup_does_not_break_the_spinner(
        self,
        mock_connect,
        runner,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
    ):
        mock_follow.return_value = failing_log(error=RunEndedWithoutLogError("ended"))
        mock_wait_for_result.side_effect = ProgrammingError(
            msg="DBT command [/x] is not supported.",
            errno=513300,
            sqlstate="0A000",
            sfqid=QUERY_ID,
        )

        result = runner.invoke(["dbt", "execute", "pipeline_name", "[/x]"])

        assert result.exit_code == 2, result.output
        assert "An unexpected exception occurred" not in result.output
        assert "For the commands Snowflake supports, see" in result.output

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_run_that_ended_before_its_log_shows_its_error_without_a_warning(
        self,
        mock_connect,
        runner,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_warning,
    ):
        mock_follow.return_value = failing_log(error=RunEndedWithoutLogError("ended"))
        mock_wait_for_result.side_effect = ProgrammingError(
            msg="DBT Project 'X' does not exist.",
            errno=2003,
            sqlstate="02000",
            sfqid=QUERY_ID,
        )

        result = runner.invoke(EXECUTE)

        assert result.exit_code == 1
        assert f"002003 (02000): {QUERY_ID}: DBT Project 'X'" in result.output
        mock_warning.assert_not_called()

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_run_that_ended_before_its_log_prints_its_output(
        self,
        mock_connect,
        runner,
        mock_cursor,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_warning,
    ):
        mock_follow.return_value = failing_log(error=RunEndedWithoutLogError("ended"))
        mock_wait_for_result.return_value = outcome(mock_cursor, True)

        result = runner.invoke(EXECUTE)

        assert result.exit_code == 0, result.output
        assert result.output.startswith(FOLLOW_HINT)
        assert result.output.removeprefix(FOLLOW_HINT).strip() == "dbt output"
        mock_warning.assert_not_called()

    @pytest.mark.parametrize(
        "args",
        [
            pytest.param(
                ["dbt", "execute", "--format", "json", "pipeline_name", "run"],
                id="json",
            ),
            pytest.param(
                ["dbt", "execute", "--run-async", "pipeline_name", "run"], id="async"
            ),
        ],
    )
    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_json_output_and_async_runs_do_not_stream(
        self, mock_connect, runner, mock_cursor, mock_follow, args
    ):
        mock_connect.mocked_ctx.cs = outcome(mock_cursor, True)

        result = runner.invoke(args)

        assert result.exit_code == 0, result.output
        mock_follow.assert_not_called()

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_json_output_says_why_in_the_debug_log(
        self, mock_connect, runner, mock_cursor
    ):
        mock_connect.mocked_ctx.cs = outcome(mock_cursor, True)

        with mock.patch("snowflake.cli._plugins.dbt.commands.log") as log:
            result = runner.invoke(
                ["dbt", "execute", "--format", "json", "pipeline_name", "run"]
            )

        assert result.exit_code == 0, result.output
        log.debug.assert_any_call(
            "Not printing the dbt log: the %s format prints only the result", "JSON"
        )

    @pytest.mark.parametrize("flag", [True, False])
    def test_async_run_points_at_its_log_only_with_the_flag(
        self, mock_connect, runner, mock_cursor, flag
    ):
        mock_connect.mocked_ctx.cs = outcome(mock_cursor, True)

        with with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: flag}):
            result = runner.invoke(
                ["dbt", "execute", "--run-async", "pipeline_name", "run"]
            )

        assert result.exit_code == 0, result.output
        assert result.output.startswith("Command submitted")
        assert ("--follow to stream its log" in result.output) is flag

    def test_without_the_flag_the_run_is_not_streamed(
        self, mock_connect, runner, mock_cursor, mock_follow
    ):
        mock_connect.mocked_ctx.cs = outcome(mock_cursor, True)

        result = runner.invoke(EXECUTE)

        assert result.exit_code == 0, result.output
        assert result.output.strip() == "dbt output"
        assert mock_connect.mocked_ctx.kwargs[0]["_exec_async"] is False
        mock_follow.assert_not_called()


class TestCancelOnInterrupt:
    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_during_the_stream_cancels_the_run(
        self,
        mock_connect,
        runner,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_cancel,
        mock_warning,
    ):
        mock_follow.side_effect = interrupt
        reply = f"query [{QUERY_ID}] terminated."
        mock_cancel.return_value.fetchone.return_value = (reply,)

        result = runner.invoke(EXECUTE)

        assert result.exit_code != 0
        mock_cancel.assert_called_once_with(QUERY_ID)
        # Snowflake's reply says whether the run was cancelled or had ended.
        mock_warning.assert_called_once_with(
            f"Requested cancellation of dbt run {QUERY_ID}. Snowflake replied: {reply}"
        )
        mock_wait_for_result.assert_not_called()

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_between_log_lines_cancels_the_run(
        self,
        mock_connect,
        runner,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_cancel,
        mock_warning,
    ):
        def log_then_interrupt():
            yield "line 1"
            interrupt()
            yield "line 2"

        mock_follow.return_value = log_then_interrupt()

        result = runner.invoke(EXECUTE)

        assert result.exit_code != 0
        assert "line 2" not in result.output
        mock_cancel.assert_called_once_with(QUERY_ID)

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_while_waiting_for_the_result_cancels_the_run(
        self,
        mock_connect,
        runner,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_cancel,
        mock_warning,
    ):
        mock_follow.return_value = iter(["line 1"])
        mock_wait_for_result.side_effect = interrupt

        result = runner.invoke(EXECUTE)

        assert result.exit_code != 0
        mock_cancel.assert_called_once_with(QUERY_ID)

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_while_waiting_after_the_log_failed_cancels_the_run(
        self,
        mock_connect,
        runner,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_cancel,
        mock_warning,
    ):
        mock_follow.return_value = failing_log(error=CliError("Lost the log stream."))
        mock_wait_for_result.side_effect = interrupt

        result = runner.invoke(EXECUTE)

        assert result.exit_code != 0
        mock_cancel.assert_called_once_with(QUERY_ID)

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_failed_cancel_warns_how_to_cancel_by_hand_and_still_exits(
        self,
        mock_connect,
        runner,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_cancel,
        mock_warning,
        mock_raw_line,
    ):
        mock_follow.side_effect = interrupt
        mock_cancel.side_effect = ProgrammingError("no privilege")

        result = runner.invoke(EXECUTE)

        assert result.exit_code != 0
        mock_raw_line.assert_called_once()
        mock_warning.assert_not_called()
        warning = mock_raw_line.call_args.args[0]
        assert QUERY_ID in warning
        assert f"SELECT SYSTEM$CANCEL_QUERY('{QUERY_ID}')" in warning

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_failed_cancel_warns_even_when_silent(
        self,
        mock_connect,
        runner,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_cancel,
        mock_raw_line,
    ):
        mock_follow.side_effect = interrupt
        mock_cancel.side_effect = ProgrammingError("no privilege")

        result = runner.invoke(["dbt", "execute", "--silent", "pipeline_name", "run"])

        assert result.exit_code != 0
        mock_raw_line.assert_called_once()
        assert QUERY_ID in mock_raw_line.call_args.args[0]

    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_second_interrupt_exits_without_waiting_for_the_cancel(
        self,
        mock_connect,
        runner,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_cancel,
        mock_warning,
    ):
        mock_follow.side_effect = interrupt
        mock_cancel.side_effect = interrupt

        result = runner.invoke(EXECUTE)

        assert result.exit_code != 0
        mock_cancel.assert_called_once_with(QUERY_ID)
        mock_warning.assert_not_called()

    @pytest.mark.parametrize("error", [None, CliError("Lost the log stream.")])
    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_restores_the_previous_handler(
        self,
        mock_connect,
        runner,
        mock_cursor,
        mock_execute,
        mock_follow,
        mock_wait_for_result,
        mock_cancel,
        error,
    ):
        before = signal.getsignal(signal.SIGINT)
        mock_follow.return_value = failing_log("line 1", error=error or ValueError())
        mock_wait_for_result.return_value = outcome(mock_cursor, True)
        runner.invoke(EXECUTE)
        assert signal.getsignal(signal.SIGINT) is before

        mock_follow.side_effect = interrupt
        runner.invoke(EXECUTE)
        assert signal.getsignal(signal.SIGINT) is before

    @pytest.mark.parametrize(
        "args",
        [
            pytest.param(
                ["dbt", "execute", "--format", "json", "pipeline_name", "run"],
                id="json",
            ),
            pytest.param(
                ["dbt", "execute", "--run-async", "pipeline_name", "run"], id="async"
            ),
        ],
    )
    @with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True})
    def test_no_handler_for_json_output_and_async_runs(
        self, mock_connect, runner, mock_cursor, mock_cancel, args
    ):
        mock_connect.mocked_ctx.cs = outcome(mock_cursor, True)
        seen = []
        with mock.patch(
            "snowflake.cli._plugins.dbt.commands.signal.signal",
            side_effect=lambda *a: seen.append(a),
        ):
            result = runner.invoke(args)

        assert result.exit_code == 0, result.output
        assert seen == []

    def test_no_handler_without_the_flag(
        self, mock_connect, runner, mock_cursor, mock_cancel
    ):
        mock_connect.mocked_ctx.cs = outcome(mock_cursor, True)
        with mock.patch("snowflake.cli._plugins.dbt.commands.signal.signal") as sig:
            result = runner.invoke(EXECUTE)

        assert result.exit_code == 0, result.output
        sig.assert_not_called()


class TestCancel:
    def test_cancels_the_query_with_a_bound_id(self):
        with mock.patch.object(DBTManager, "execute_query_with_params") as execute:
            result = DBTManager(connection=mock.Mock()).cancel(QUERY_ID)

        assert result is execute.return_value
        execute.assert_called_once_with("SELECT SYSTEM$CANCEL_QUERY(?)", (QUERY_ID,))

    def test_requires_a_query_id(self):
        with pytest.raises(CliError, match="Query ID is required"):
            DBTManager(connection=mock.Mock()).cancel("")


class TestWaitForResult:
    @mock.patch("snowflake.cli._plugins.dbt.manager.time.sleep")
    def test_waits_until_the_run_ends_then_reads_its_result(self, mock_sleep):
        conn = mock.Mock()
        conn.get_query_status.side_effect = ["RUNNING", "RUNNING", "RUNNING", "SUCCESS"]
        conn.is_still_running.side_effect = lambda status: status == "RUNNING"

        result = DBTManager(connection=conn).wait_for_result(QUERY_ID)

        assert result is conn.cursor.return_value
        result.query_result.assert_called_once_with(QUERY_ID)
        # Soon at first, then less often.
        assert [c.args[0] for c in mock_sleep.call_args_list] == [0.5, 1, 2]

    @mock.patch("snowflake.cli._plugins.dbt.manager.time.sleep")
    def test_a_failed_run_raises_its_error(self, mock_sleep):
        conn = mock.Mock()
        conn.get_query_status.return_value = "FAILED_WITH_ERROR"
        conn.is_still_running.return_value = False
        conn.cursor.return_value.query_result.side_effect = ProgrammingError("boom")

        with pytest.raises(ProgrammingError, match="boom"):
            DBTManager(connection=conn).wait_for_result(QUERY_ID)
        # The result, not the status, carries the error's SQLSTATE and query ID.
        conn.get_query_status_throw_if_error.assert_not_called()
        conn.cursor.return_value.query_result.assert_called_once_with(QUERY_ID)
