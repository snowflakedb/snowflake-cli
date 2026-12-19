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

"""Client for the dbt run log endpoint, ``GET /api/v2/dbt/runs/{queryId}/logs``.

The endpoint answers ``text/plain`` with the log of a finished run and
``text/event-stream`` with the log of a running one, or of one that finished a
moment ago. Requests go through
``requests`` rather than the connector's REST client, which on the Universal
Driver parses every body as JSON and buffers it whole.
"""

from __future__ import annotations

import base64
import binascii
import json
import logging
import time
from dataclasses import dataclass
from typing import Callable, Generator, Iterable, Iterator, List, Optional
from urllib.parse import quote, urlencode

import requests
from snowflake.cli.api.connector_errors import get_user_agent
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.sanitizers import sanitize_for_terminal
from snowflake.connector import SnowflakeConnection

log = logging.getLogger(__name__)

_LOGS_PATH = "/api/v2/dbt/runs/{query_id}/logs"
_EVENT_STREAM = "text/event-stream"
_PLAIN_TEXT = "text/plain"
_CONNECT_TIMEOUT_SECONDS = 30
_READ_TIMEOUT_SECONDS = 90
_MAX_CONSECUTIVE_FAILURES = 5
_DEFAULT_RETRY_AFTER_SECONDS = 10
_MAX_RETRY_AFTER_SECONDS = 60
_MAX_PENDING_LINE_BYTES = 1024 * 1024
# The server's code for a run that finished, so its log can no longer be streamed.
_RUN_FINISHED_ERRNO = 513368
# The server's code for a running run, whose log cannot be read as plain text.
_RUN_RUNNING_ERRNO = 513371


@dataclass(frozen=True)
class ServerSentEvent:
    event: str
    data: str
    event_id: Optional[str]


def parse_server_sent_events(lines: Iterable[str]) -> Iterator[ServerSentEvent]:
    """Parses a ``text/event-stream`` body, given line by line, into events.

    Comments, which the server sends to keep the connection alive, are
    skipped. An event the stream ends in the middle of is dropped.
    """
    event = "message"
    data: List[str] = []
    event_id: Optional[str] = None
    for line in lines:
        if not line:
            if data or event != "message":
                yield ServerSentEvent(event, "\n".join(data), event_id)
            event, data, event_id = "message", [], None
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        value = value[1:] if value.startswith(" ") else value
        if field == "event":
            event = value
        elif field == "data":
            data.append(value)
        elif field == "id":
            event_id = value


class DbtRunLogError(CliError):
    """A dbt run log failure that keeps the server's Snowflake error code.

    :class:`~snowflake.cli.api.metrics.CLIMetricsSpan` records ``error.errno``
    on the span, so the code reaches telemetry without being printed.
    """

    def __init__(self, message: str, *, errno: Optional[int] = None):
        super().__init__(message)
        self.errno = errno


class RunEndedWithoutLogError(CliError):
    """The run ended before its log could be found, such as a run that failed to compile."""


class _LineAssembler:
    """Turns log bytes, which can split a line anywhere, into whole lines."""

    def __init__(self) -> None:
        self._pending = b""

    def feed(self, data: bytes) -> Iterator[str]:
        *complete, self._pending = (self._pending + data).split(b"\n")
        for line in complete:
            yield line.decode("utf-8", errors="replace")
        if len(self._pending) > _MAX_PENDING_LINE_BYTES:
            yield self._pending.decode("utf-8", errors="replace")
            self._pending = b""

    def finish(self) -> Iterator[str]:
        if self._pending:
            yield self._pending.decode("utf-8", errors="replace")
            self._pending = b""


def _finished_while_streaming(
    query_id: str, errno: Optional[int] = None
) -> DbtRunLogError:
    run = sanitize_for_terminal(query_id) or ""
    return DbtRunLogError(
        f"dbt run {run} finished, so its log can no longer be streamed from "
        f"an offset. Print the whole log with snow dbt logs {run}.",
        errno=errno,
    )


class DbtRunLogsClient:
    def __init__(
        self,
        connection: SnowflakeConnection,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._conn = connection
        self._rest = connection.rest
        self._sleep = sleep

    def read(self, query_id: str) -> str:
        """Returns the log of a finished run.

        Raises:
            CliError: if the run is still running, cannot be seen, or has no log.
        """
        failures = 0
        while True:
            with self._get(query_id, accept=_PLAIN_TEXT, stream=False) as response:
                if (
                    response.status_code >= 500
                    and failures + 1 < _MAX_CONSECUTIVE_FAILURES
                ):
                    failures += 1
                    self._sleep(2**failures)
                    continue
                _raise_for_status(response, query_id)
                return response.text

    def follow(
        self, query_id: str, from_offset: Optional[str], wait_for_run: bool = False
    ) -> Iterator[str]:
        """Yields the log of a run line by line until the run ends.

        An ongoing run's log is streamed, from ``from_offset`` if given: a byte
        offset, or the event id a lost stream reported; a finished run's log is
        returned whole. A stream the server ends before the run does is resumed
        where it stopped. When a retry replaces the run, its log starts over.

        Raises:
            CliError: if the run cannot be seen, its log is not available, or the
                stream keeps failing.
        """
        lines = _LineAssembler()
        offset: Optional[int] = None
        last_event_id: Optional[str] = None
        if from_offset is not None and from_offset.isdigit():
            offset = int(from_offset)
        else:
            last_event_id = from_offset
        failures = 0

        # it's possible after submission, we might need to wait for XP to begin exec
        # of dbt, in that case, logs obviously won't be available yet
        found = False
        while True:
            received_any = False
            try:
                response = self._get(
                    query_id,
                    accept=f"{_EVENT_STREAM}, {_PLAIN_TEXT}",
                    stream=True,
                    from_offset=offset if last_event_id is None else None,
                    last_event_id=last_event_id,
                )
            except requests.RequestException as error:
                failures = yield from self._back_off(
                    failures, error, query_id, last_event_id, lines
                )
                continue

            with response:
                if (
                    response.status_code == 429
                    and failures + 1 < _MAX_CONSECUTIVE_FAILURES
                ):
                    failures += 1
                    self._sleep(_retry_after_seconds(response))
                    continue
                if (
                    response.status_code >= 500
                    and failures + 1 < _MAX_CONSECUTIVE_FAILURES
                ):
                    failures = yield from self._back_off(
                        failures,
                        requests.HTTPError(f"HTTP {response.status_code}"),
                        query_id,
                        last_event_id,
                        lines,
                    )
                    continue
                if (
                    response.status_code == 404
                    and wait_for_run
                    and not found
                    and failures + 1 < _MAX_CONSECUTIVE_FAILURES
                ):
                    if not self._conn.is_still_running(
                        self._conn.get_query_status(query_id)
                    ):
                        raise RunEndedWithoutLogError(
                            f"dbt run {sanitize_for_terminal(query_id)} ended "
                            "before its log could be found."
                        )
                    failures += 1
                    self._sleep(2**failures)
                    continue
                _raise_for_status(
                    response,
                    query_id,
                    resuming=last_event_id is not None or bool(offset),
                )
                found = True

                if not _content_type(response).startswith(_EVENT_STREAM):
                    yield from lines.feed(response.content)
                    yield from lines.finish()
                    return

                def body_lines() -> Iterator[str]:
                    nonlocal received_any
                    for raw in response.iter_lines(chunk_size=None):
                        received_any = True
                        yield raw.decode("utf-8")

                try:
                    for event in parse_server_sent_events(body_lines()):
                        failures = 0
                        if event.event_id is not None:
                            last_event_id = event.event_id
                        if event.event == "log":
                            yield from lines.feed(_decode_log(event.data, query_id))
                        elif event.event == "done":
                            yield from lines.finish()
                            return
                        elif event.event == "restart":
                            lines = _LineAssembler()
                            cli_console.stderr_warning(
                                f"dbt run {sanitize_for_terminal(query_id)} was "
                                "retried; its log starts over."
                            )
                        elif event.event == "error":
                            yield from lines.finish()
                            raise _stream_error(event.data, query_id, last_event_id)
                except requests.RequestException as error:
                    failures = yield from self._back_off(
                        failures, error, query_id, last_event_id, lines
                    )
                    continue

            # The server ends a stream at its maximum duration without `done`;
            # the run is still going, so the stream is resumed. A stream that
            # ends having sent nothing at all counts as a failure.
            if received_any:
                failures = 0
            else:
                failures = yield from self._back_off(
                    failures, None, query_id, last_event_id, lines
                )
            log.debug("dbt run log stream ended early; resuming at %s", last_event_id)

    def _get(
        self,
        query_id: str,
        accept: str,
        stream: bool,
        from_offset: Optional[int] = None,
        last_event_id: Optional[str] = None,
    ) -> requests.Response:
        token = self._rest.token
        if not token:
            raise CliError(
                "The Snowflake session is closed, so the dbt run log cannot be read. "
                "Run the command again."
            )
        url = self._rest.server_url + _LOGS_PATH.format(
            query_id=quote(query_id, safe="")
        )
        if from_offset is not None:
            url = f"{url}?{urlencode({'fromOffset': from_offset})}"
        # Never log the headers: they hold the session token.
        headers = {
            "Accept": accept,
            "Authorization": f'Snowflake Token="{token}"',
        }
        if user_agent := get_user_agent(self._rest):
            headers["User-Agent"] = user_agent
        if last_event_id is not None:
            headers["Last-Event-ID"] = last_event_id
        log.debug("Requesting dbt run log from %s, accepting %s", url, accept)
        return requests.get(
            url,
            headers=headers,
            stream=stream,
            timeout=(_CONNECT_TIMEOUT_SECONDS, _READ_TIMEOUT_SECONDS),
        )

    def _back_off(
        self,
        failures: int,
        error: Optional[Exception],
        query_id: str,
        last_event_id: Optional[str],
        lines: _LineAssembler,
    ) -> Generator[str, None, int]:
        """Waits before the next attempt, or gives up after too many in a row."""
        failures += 1
        log.debug("dbt run log stream failed (%s in a row): %s", failures, error)
        if failures >= _MAX_CONSECUTIVE_FAILURES:
            yield from lines.finish()
            raise CliError(
                f"Lost the log stream of dbt run {sanitize_for_terminal(query_id)}."
                f"{_resume_hint(last_event_id)}"
            )
        self._sleep(2**failures)
        return failures


def _content_type(response: requests.Response) -> str:
    return response.headers.get("Content-Type", "").lower()


def _error_body(response: requests.Response) -> object:
    """The JSON body of an error response, or None if it has none."""
    try:
        return response.json()
    except ValueError:
        return None


def _error_message(body: object) -> str:
    """The ``message`` of an error body, which may be absent."""
    if not isinstance(body, dict):
        return ""
    return sanitize_for_terminal(str(body.get("message") or "")) or ""


def _error_code(body: object) -> Optional[int]:
    """The Snowflake error code of an error body, which may be absent."""
    code = str(body.get("code") or "") if isinstance(body, dict) else ""
    return int(code) if code.isdigit() else None


def _retry_after_seconds(response: requests.Response) -> int:
    try:
        seconds = int(response.headers.get("Retry-After", ""))
    except ValueError:
        seconds = _DEFAULT_RETRY_AFTER_SECONDS
    return min(max(seconds, 1), _MAX_RETRY_AFTER_SECONDS)


def _raise_for_status(
    response: requests.Response, query_id: str, resuming: bool = False
) -> None:
    """Raises the server's error, or for a resumed stream sent the whole log.

    ``resuming`` is set when the request starts partway into the log.
    """
    if response.ok:
        if resuming and not _content_type(response).startswith(_EVENT_STREAM):
            raise _finished_while_streaming(query_id)
        return
    body = _error_body(response)
    if resuming and _error_code(body) == _RUN_FINISHED_ERRNO:
        raise _finished_while_streaming(query_id, errno=_RUN_FINISHED_ERRNO)
    if _error_code(body) == _RUN_RUNNING_ERRNO:
        # The server's message names an Accept header, which users cannot set.
        run = sanitize_for_terminal(query_id) or ""
        raise DbtRunLogError(
            f"dbt run {run} is still running. Stream its log with "
            f"snow dbt logs {run} --follow.",
            errno=_RUN_RUNNING_ERRNO,
        )
    if message := _error_message(body):
        raise DbtRunLogError(message, errno=_error_code(body))
    raise DbtRunLogError(
        f"Reading the log of dbt run {sanitize_for_terminal(query_id)} failed "
        f"with HTTP {response.status_code}.",
        errno=_error_code(body),
    )


def _decode_log(data: str, query_id: str) -> bytes:
    """The log bytes of a ``log`` event, which are base64."""
    try:
        return base64.b64decode(data, validate=True)
    except binascii.Error as error:
        raise CliError(
            f"The log stream of dbt run {sanitize_for_terminal(query_id)} sent an "
            "event that is not valid base64."
        ) from error


def _resume_hint(last_event_id: Optional[str]) -> str:
    """How to continue from the last event received, or nothing if none was."""
    if last_event_id is None:
        return ""
    return (
        " To continue where it stopped, add --from-offset "
        f"{sanitize_for_terminal(last_event_id)}."
    )


def _stream_error(
    data: str, query_id: str, last_event_id: Optional[str]
) -> DbtRunLogError:
    try:
        body = json.loads(data)
    except ValueError:
        body = None
    if _error_code(body) == _RUN_FINISHED_ERRNO:
        # A newer attempt of the run finished, so resuming the stream cannot work.
        return _finished_while_streaming(query_id, errno=_RUN_FINISHED_ERRNO)
    message = _error_message(body) or sanitize_for_terminal(data)
    return DbtRunLogError(
        f"The log stream of dbt run {sanitize_for_terminal(query_id)} stopped: "
        f"{message}{_resume_hint(last_event_id)}",
        errno=_error_code(body),
    )
