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
from typing import Dict, List, Optional
from unittest import mock

import pytest
import requests
from snowflake.cli._plugins.dbt.run_logs import (
    DbtRunLogsClient,
    ServerSentEvent,
    parse_server_sent_events,
)
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.feature_flags import FeatureFlag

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
