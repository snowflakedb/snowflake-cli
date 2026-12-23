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

import codecs
import io
import logging
import os
import shutil
from contextlib import contextmanager
from pathlib import Path
from typing import Optional

import pytest
import tomlkit
from snowflake.cli._app import loggers
from snowflake.cli.api.config import config_init
from snowflake.cli.api.exceptions import InvalidLogsConfigurationError

from tests.conftest import clean_logging_handlers
from tests.testing_utils.files_and_dirs import assert_file_permissions_are_strict
from tests_common import IS_WINDOWS

LOGGING_ERROR = "--- Logging error ---"

# Lines like the ones `snow app deploy` logs for the remote build output. Neither
# U+2713 (check mark) nor U+00B5 (micro sign) can be encoded in cp932.
BUILD_LOG_LINES = (
    "#12 DONE 4.1s \u2713 dependencies installed",
    "Time reading from stream: 9.87\u00b5s",
)


@pytest.fixture
def ansi_code_page(monkeypatch):
    """Make the default text encoding cp932, as on Japanese Windows."""
    # The stdlib resolves `encoding=None` with `io.text_encoding()`, which gives the
    # ANSI code page on Windows. Patching it makes the tests fail the same way on
    # every OS.
    monkeypatch.setattr(
        io, "text_encoding", lambda encoding, stacklevel=2: encoding or "cp932"
    )


@pytest.fixture
def setup_config_and_logs(snowflake_home):
    @contextmanager
    def _setup_config_and_logs(
        *,
        save_logs: Optional[bool] = None,
        level: Optional[str] = None,
        verbose: bool = False,
        debug: bool = False,
        use_custom_logs_path=False,
    ):
        logs_path = snowflake_home / "logs"
        if use_custom_logs_path:
            logs_path = snowflake_home / "custom" / "logs"

        config_path = snowflake_home / "config.toml"
        log_config_data: dict[str, str | bool] = {}
        config_data = dict(connections={}, cli=dict(logs=log_config_data))
        if use_custom_logs_path:
            log_config_data["path"] = str(logs_path)
        if save_logs is not None:
            log_config_data["save_logs"] = save_logs
        if level:
            log_config_data["level"] = level
        tomlkit.dump(config_data, config_path.open("w"))

        config_path.chmod(0o700)

        # Make sure we start without any leftovers
        clean_logging_handlers()
        shutil.rmtree(logs_path, ignore_errors=True)

        # Setup loggers
        config_init(config_path)
        loggers.create_loggers(verbose=verbose, debug=debug)
        assert len(_list_handlers()) == (2 if save_logs else 1)

        yield logs_path

        # After the test, logging handlers still have open file handles
        # Close everything so we can delete the log file
        clean_logging_handlers()
        shutil.rmtree(logs_path, ignore_errors=True)

    return _setup_config_and_logs


def print_log_messages():
    logger = logging.getLogger("snowflake.cli")
    logger.debug("debug message")
    logger.info("info message")
    logger.warning("warning message")
    logger.error("error message")
    logger.critical("critical message")
    _flush_logs()


def _flush_logs() -> None:
    for handler in logging.getLogger("snowflake.cli").handlers:
        handler.flush()


def _list_handlers():
    return logging.getLogger("snowflake.cli").handlers


def get_logs_file(logs_path: Path) -> Path:
    return next(logs_path.iterdir())


def assert_log_level(log_messages: str, expected_level: str) -> None:
    all_levels = ["debug", "info", "warning", "error", "critical"]
    assert expected_level in all_levels

    expected_in_logs = False
    for level in all_levels:
        if level == expected_level:
            expected_in_logs = True
        assert expected_in_logs == (level.upper() in log_messages)


def assert_file_log_level(logs_path: Path, expected_level: str) -> None:
    assert_log_level(get_logs_file(logs_path).read_text(), expected_level)


def assert_log_is_empty(logs_path: Path) -> None:
    assert get_logs_file(logs_path).read_text() == ""


def log_build_lines(*lines: str) -> None:
    # The logger used by `snow app deploy` for the remote build output
    logger = logging.getLogger("snowflake.cli._plugins.apps.commands")
    for line in lines:
        logger.info(line)
    _flush_logs()


def read_utf8_logs(logs_path: Path) -> str:
    # The platform default encoding would misread non-ASCII text (e.g. cp1252)
    return get_logs_file(logs_path).read_text(encoding="utf-8")


def test_logs_section_appears_in_fresh_config_file(temporary_directory):
    config_file = Path(temporary_directory) / "sub" / "config.toml"
    assert config_file.exists() is False
    config_init(config_file)
    assert config_file.exists() is True
    assert '[cli.logs]\nsave_logs = true\npath = "' in config_file.read_text()
    assert f'{os.sep}logs"\nlevel = "info"' in config_file.read_text()


def test_logs_saved_by_default(setup_config_and_logs):
    with setup_config_and_logs(save_logs=True) as logs_path:
        print_log_messages()
        assert_file_log_level(logs_path, expected_level="info")


def test_default_logs_location_is_created_automatically(setup_config_and_logs):
    with setup_config_and_logs(save_logs=True) as logs_path:
        print_log_messages()
        assert logs_path.exists()


def test_logs_can_be_turned_off_by_config(setup_config_and_logs):
    with setup_config_and_logs(save_logs=False) as logs_path:
        print_log_messages()
        assert not logs_path.exists()


def test_logs_path_is_configurable(setup_config_and_logs):
    with setup_config_and_logs(save_logs=True, use_custom_logs_path=True) as logs_path:
        print_log_messages()
        assert_file_log_level(logs_path, expected_level="info")


def test_logs_default_level_is_info(setup_config_and_logs):
    with setup_config_and_logs(save_logs=True) as logs_path:
        print_log_messages()
        assert_file_log_level(logs_path, expected_level="info")


def test_log_level_is_configurable(setup_config_and_logs):
    for level in ["debug", "info", "warning", "error", "critical"]:
        with setup_config_and_logs(save_logs=True, level=level) as logs_path:
            print_log_messages()
            assert_file_log_level(logs_path, expected_level=level)


def test_log_level_is_overriden_by_debug_flag(capsys, setup_config_and_logs):
    with setup_config_and_logs(
        save_logs=True, level="warning", debug=True
    ) as logs_path:
        print_log_messages()
        assert_file_log_level(logs_path, expected_level="debug")
        captured = capsys.readouterr()
        assert_log_level(captured.out + captured.err, expected_level="debug")
        assert_file_log_level(logs_path, expected_level="debug")


def test_log_level_is_not_overriden_by_verbose_flag(capsys, setup_config_and_logs):
    with setup_config_and_logs(
        save_logs=True, verbose=True, level="warning"
    ) as logs_path:
        print_log_messages()
        captured = capsys.readouterr()
        assert_log_level(captured.out + captured.err, expected_level="info")
        assert_file_log_level(logs_path, expected_level="warning")


def test_stdout_log_level_remains_error(capsys, setup_config_and_logs):
    with setup_config_and_logs(save_logs=True, level="debug"):
        print_log_messages()
        captured = capsys.readouterr()
        assert_log_level(captured.out + captured.err, expected_level="error")


def test_incorrect_log_level_in_config(setup_config_and_logs):
    try:
        with setup_config_and_logs(save_logs=True, level="funny_level"):
            assert False, "Bug: below error should be thrown"
    except InvalidLogsConfigurationError as e:
        assert (
            e.message == "Invalid 'level' value set in [logs] section: funny_level."
            " 'level' should be one of: DEBUG / INFO / WARNING / ERROR / CRITICAL"
        )


@pytest.mark.skipif(
    IS_WINDOWS, reason="Permissions for new files aren't strict in Windows"
)
def test_log_files_permissions(setup_config_and_logs):
    with setup_config_and_logs(save_logs=True) as logs_path:
        print_log_messages()
        assert_file_permissions_are_strict(get_logs_file(logs_path))


def test_disabled_logs_with_debug_flag(setup_config_and_logs):
    with setup_config_and_logs(save_logs=False, debug=True):
        print_log_messages()
    # Should not raise exception


@pytest.mark.parametrize("debug", [False, True], ids=["default", "debug"])
def test_logs_keep_characters_outside_of_ansi_code_page(
    debug, ansi_code_page, capsys, setup_config_and_logs
):
    with setup_config_and_logs(save_logs=True, debug=debug) as logs_path:
        log_build_lines(*BUILD_LOG_LINES)
        logs = read_utf8_logs(logs_path)

    for line in BUILD_LOG_LINES:
        assert line in logs
    assert LOGGING_ERROR not in capsys.readouterr().err


def test_logs_file_is_utf8_without_bom(ansi_code_page, setup_config_and_logs):
    with setup_config_and_logs(save_logs=True) as logs_path:
        log_build_lines(*BUILD_LOG_LINES)
        logs = get_logs_file(logs_path).read_bytes()

    assert "\u2713".encode("utf-8") in logs
    assert not logs.startswith(codecs.BOM_UTF8)


def test_logs_escape_lone_surrogates(ansi_code_page, capsys, setup_config_and_logs):
    with setup_config_and_logs(save_logs=True) as logs_path:
        log_build_lines("before \ud800 after")
        logs = read_utf8_logs(logs_path)

    assert "before \\ud800 after" in logs
    assert LOGGING_ERROR not in capsys.readouterr().err


def test_initial_loggers_write_logs_file_as_utf8(
    ansi_code_page, capsys, snowflake_home
):
    clean_logging_handlers()
    # Creates the loggers used until the command sets up its own
    config_init(snowflake_home / "config.toml")
    assert len(_list_handlers()) == 1

    log_build_lines(*BUILD_LOG_LINES)

    logs_path = snowflake_home / "logs"
    logs = read_utf8_logs(logs_path)
    for line in BUILD_LOG_LINES:
        assert line in logs
    assert not get_logs_file(logs_path).read_bytes().startswith(codecs.BOM_UTF8)
    assert LOGGING_ERROR not in capsys.readouterr().err


def test_log_file_override_writes_to_specified_path_and_creates_parents(
    snowflake_home, tmp_path
):
    config_path = snowflake_home / "config.toml"
    default_logs_dir = snowflake_home / "logs"
    config_data = dict(
        connections={},
        cli=dict(logs=dict(save_logs=True, path=str(default_logs_dir), level="info")),
    )
    tomlkit.dump(config_data, config_path.open("w"))
    config_path.chmod(0o700)
    original_config = config_path.read_text(encoding="utf-8")

    clean_logging_handlers()
    shutil.rmtree(default_logs_dir, ignore_errors=True)
    config_init(config_path)
    loggers.create_loggers(verbose=False, debug=False)

    custom_log = tmp_path / "nested" / "dir" / "run.log"
    loggers.create_loggers(verbose=False, debug=False, log_file=custom_log)

    logging.getLogger("snowflake.cli").info("custom log marker")
    _flush_logs()

    assert custom_log.is_file()
    contents = custom_log.read_text(encoding="utf-8")
    assert "custom log marker" in contents
    assert config_path.read_text(encoding="utf-8") == original_config

    file_handlers = [h for h in _list_handlers() if isinstance(h, logging.FileHandler)]
    assert len(file_handlers) == 1
    assert type(file_handlers[0]) is logging.FileHandler

    default_log_file = default_logs_dir / "snowflake-cli.log"
    if default_log_file.exists():
        assert "custom log marker" not in default_log_file.read_text(encoding="utf-8")


def test_log_file_override_enables_logging_when_save_logs_is_false(
    snowflake_home, tmp_path
):
    config_path = snowflake_home / "config.toml"
    default_logs_dir = snowflake_home / "logs"
    config_data = dict(
        connections={},
        cli=dict(logs=dict(save_logs=False, path=str(default_logs_dir), level="info")),
    )
    tomlkit.dump(config_data, config_path.open("w"))
    config_path.chmod(0o700)
    original_config = config_path.read_text(encoding="utf-8")

    clean_logging_handlers()
    shutil.rmtree(default_logs_dir, ignore_errors=True)
    config_init(config_path)

    custom_log = tmp_path / "per-run.log"
    loggers.create_loggers(verbose=False, debug=False, log_file=custom_log)

    print_log_messages()

    assert not default_logs_dir.exists()
    assert_log_level(custom_log.read_text(encoding="utf-8"), expected_level="info")
    assert config_path.read_text(encoding="utf-8") == original_config


def test_log_file_override_respects_config_level_and_debug_flag(
    snowflake_home, tmp_path
):
    config_path = snowflake_home / "config.toml"
    config_data = dict(
        connections={},
        cli=dict(logs=dict(save_logs=False, level="warning")),
    )
    tomlkit.dump(config_data, config_path.open("w"))
    config_path.chmod(0o700)

    clean_logging_handlers()
    config_init(config_path)

    warning_log = tmp_path / "warning.log"
    loggers.create_loggers(verbose=False, debug=False, log_file=warning_log)
    print_log_messages()
    assert_log_level(warning_log.read_text(encoding="utf-8"), expected_level="warning")

    debug_log = tmp_path / "debug.log"
    loggers.create_loggers(verbose=False, debug=True, log_file=debug_log)
    print_log_messages()
    logging.getLogger("snowflake.connector").debug("connector debug line")
    _flush_logs()
    debug_contents = debug_log.read_text(encoding="utf-8")
    assert_log_level(debug_contents, expected_level="debug")
    assert "connector debug line" in debug_contents


def test_log_file_override_appends_to_existing_file(snowflake_home, tmp_path):
    custom_log = tmp_path / "existing.log"
    custom_log.write_text("prior line\n", encoding="utf-8")

    loggers.create_loggers(verbose=False, debug=False, log_file=custom_log)
    logging.getLogger("snowflake.cli").info("appended line")
    _flush_logs()

    contents = custom_log.read_text(encoding="utf-8")
    assert contents.startswith("prior line\n")
    assert "appended line" in contents


@pytest.mark.skipif(
    IS_WINDOWS, reason="Permissions for new files aren't strict in Windows"
)
def test_log_file_override_creates_strict_permissions(snowflake_home, tmp_path):
    custom_log = tmp_path / "strict.log"
    loggers.create_loggers(verbose=False, debug=False, log_file=custom_log)
    print_log_messages()
    assert_file_permissions_are_strict(custom_log)


def test_log_file_override_utf8_and_surrogates(ansi_code_page, capsys, tmp_path):
    # Detach pytest's root LogCaptureHandler before emitting a lone surrogate:
    # pytest-xdist serializes captured logs as UTF-8 over execnet and crashes
    # with DumpError if a surrogate reaches the TestReport.
    clean_logging_handlers()
    custom_log = tmp_path / "utf8.log"
    loggers.create_loggers(verbose=False, debug=False, log_file=custom_log)
    log_build_lines(*BUILD_LOG_LINES, "before \ud800 after")

    raw = custom_log.read_bytes()
    assert not raw.startswith(codecs.BOM_UTF8)
    text = custom_log.read_text(encoding="utf-8")
    for line in BUILD_LOG_LINES:
        assert line in text
    assert "before \\ud800 after" in text
    assert LOGGING_ERROR not in capsys.readouterr().err


def test_log_file_override_rejects_directory(tmp_path):
    from snowflake.cli.api.exceptions import CliError

    with pytest.raises(CliError, match="Cannot write log file.*path is a directory"):
        loggers.create_loggers(verbose=False, debug=False, log_file=tmp_path)


def test_log_file_override_rejects_trailing_slash(tmp_path):
    from snowflake.cli.api.exceptions import CliError

    trailing = f"{tmp_path / 'newdir'}/"
    with pytest.raises(CliError, match="Cannot write log file.*path is a directory"):
        loggers.create_loggers(verbose=False, debug=False, log_file=trailing)
    assert not (tmp_path / "newdir").exists()


def test_log_file_override_rejects_unwritable_parent(tmp_path):
    from snowflake.cli.api.exceptions import CliError

    blocking_file = tmp_path / "not_a_dir"
    blocking_file.write_text("x", encoding="utf-8")
    with pytest.raises(CliError, match="Cannot write log file"):
        loggers.create_loggers(
            verbose=False, debug=False, log_file=blocking_file / "run.log"
        )


@pytest.mark.skipif(
    IS_WINDOWS or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="chmod 0o400 is not enforced on Windows or for root",
)
def test_log_file_override_rejects_readonly_existing_file(tmp_path):
    from snowflake.cli.api.exceptions import CliError

    readonly = tmp_path / "readonly.log"
    readonly.write_text("locked\n", encoding="utf-8")
    readonly.chmod(0o400)
    try:
        with pytest.raises(CliError, match="Cannot write log file"):
            loggers.create_loggers(verbose=False, debug=False, log_file=readonly)
    finally:
        readonly.chmod(0o600)


def test_log_file_override_preserves_deferred_console_buffer(tmp_path):
    from snowflake.cli.api.cli_global_context import get_cli_context_manager
    from snowflake.cli.api.output.formats import OutputFormat

    get_cli_context_manager().output_format = OutputFormat.JSON
    loggers.create_loggers(verbose=False, debug=True)
    logging.getLogger("snowflake.cli").debug("buffered before override")

    custom_log = tmp_path / "json.log"
    loggers.create_loggers(verbose=False, debug=True, log_file=custom_log)

    deferred = list(loggers._deferred_console_handlers())  # noqa: SLF001
    assert len(deferred) == 1
    assert any(r.getMessage() == "buffered before override" for r in deferred[0].buffer)
    loggers.discard_deferred_console_logs()
