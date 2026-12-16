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
import base64
import glob
import json
import os
import re
import sys
import threading
import types
from io import StringIO
from pathlib import Path
from typing import Optional
from unittest import mock
from unittest.mock import MagicMock

import pytest
from snowflake.cli._plugins.git.manager import GitManager
from snowflake.cli._plugins.stage.manager import (
    PYTHON_EXECUTION_BASE_PACKAGES,
    PYTHON_EXECUTION_HANDLER,
    PYTHON_EXECUTION_PROCEDURE_NAME_PREFIX,
    PYTHON_EXECUTION_RUNTIME_VERSION,
    STAGE_UPLOAD_WORKERS_ENV_VAR,
    StageManager,
    TemporaryDirectory,
    _resolve_upload_workers,
)
from snowflake.cli.api.errno import (
    DOES_NOT_EXIST_OR_CANNOT_BE_PERFORMED,
    DOES_NOT_EXIST_OR_NOT_AUTHORIZED,
    INSUFFICIENT_PRIVILEGES,
)
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.identifiers import FQN
from snowflake.cli.api.project.util import to_string_literal, unquote_identifier
from snowflake.cli.api.stage_path import StagePath
from snowflake.connector import ProgrammingError
from snowflake.connector.cursor import DictCursor, SnowflakeCursor
from snowflake.connector.util_text import split_statements

from tests_common import IS_WINDOWS

if IS_WINDOWS:
    pytest.skip("Requires further refactor to work on Windows", allow_module_level=True)


STAGE_MANAGER = "snowflake.cli._plugins.stage.manager.StageManager"
GIT_MANAGER = "snowflake.cli._plugins.git.manager.GitManager"


@pytest.mark.parametrize(
    "stage_name, expected_stage_name",
    [("stageName", "@stageName"), ("@stageName", "@stageName")],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_list(mock_execute, runner, mock_cursor, stage_name, expected_stage_name):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(["stage", "list-files", "-c", "empty", stage_name])
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        f"ls {expected_stage_name}", cursor_class=DictCursor
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_list_pattern(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(
        ["stage", "list-files", "-c", "empty", "--pattern", "REGEX", "stageName"]
    )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        "ls @stageName pattern = 'REGEX'", cursor_class=DictCursor
    )


def test_stage_list_pattern_error(runner):
    result = runner.invoke(
        ["stage", "list-files", "--pattern", "REGEX without escaped '", "stageName"]
    )
    assert result.exit_code == 1, result.output
    assert "Error" in result.output
    assert 'All "\'" characters in PATTERN must be escaped: "\\\'"' in result.output


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_list_pattern_neutralizes_stacked_query_injection(
    mock_execute, runner, mock_cursor
):
    # SNOW-3649693: a crafted `--pattern` must stay inside the string literal
    # instead of becoming a second statement.
    mock_execute.return_value = mock_cursor(["row"], [])
    malicious_pattern = r"\\\\'; GRANT ROLE ACCOUNTADMIN TO USER attacker; --"
    result = runner.invoke(
        ["stage", "list-files", "-c", "empty", "--pattern", malicious_pattern, "x"]
    )
    assert result.exit_code == 0, result.output

    sent_query = mock_execute.call_args.args[0]
    assert sent_query == "ls @x pattern = " + to_string_literal(malicious_pattern)
    # The escaped pattern parses as a single statement.
    statements = [stmt for stmt, _ in split_statements(StringIO(sent_query))]
    assert len(statements) == 1, statements
    assert statements[0].lower().startswith("ls @x pattern = ")
    assert "GRANT ROLE ACCOUNTADMIN" in statements[0]


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_list_quoted(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(["stage", "list-files", "-c", "empty", '"stage name"'])
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        "ls '@\"stage name\"'", cursor_class=DictCursor
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_copy_remote_to_local(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    with TemporaryDirectory() as tmp_dir:
        result = runner.invoke(
            ["stage", "copy", "-c", "empty", "@stageName", str(tmp_dir)]
        )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        f"get @stageName file://{Path(tmp_dir).resolve()}/ parallel=4"
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_copy_remote_to_local_quoted_stage(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    with TemporaryDirectory() as tmp_dir:
        result = runner.invoke(
            ["stage", "copy", "-c", "empty", '@"stage name"', str(tmp_dir)]
        )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        f"get '@\"stage name\"' file://{Path(tmp_dir).resolve()}/ parallel=4"
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_copy_remote_to_local_quoted_stage_recursive(
    mock_execute, runner, mock_cursor
):
    mock_execute.side_effect = [
        mock_cursor([{"name": '"stage name"/file'}], []),
        mock_cursor(["file"], ["file"]),
    ]
    with TemporaryDirectory() as tmp_dir:
        result = runner.invoke(
            [
                "stage",
                "copy",
                "-c",
                "empty",
                '@"stage name"',
                str(tmp_dir),
                "--recursive",
            ]
        )
    assert result.exit_code == 0, result.output
    assert mock_execute.mock_calls == [
        mock.call("ls '@\"stage name\"'", cursor_class=DictCursor),
        mock.call(
            f"get '@\"stage name\"/' file://{Path(tmp_dir).resolve()}/ parallel=4"
        ),
    ]


@pytest.mark.parametrize(
    "raw_path,expected_uri",
    [
        ("{}/dest", "file://{}/dest/"),
        ("{}/dest.dir", "file://{}/dest.dir/"),
        ("{}/dest0", "file://{}/dest0/"),
        ("{}/dest dir", "'file://{}/dest dir/'"),
        ("{}/dest#dir", "file://{}/dest#dir/"),
        ("{}/dest*dir", "file://{}/dest*dir/"),
        ("{}/dest_?dir", "file://{}/dest_?dir/"),
        ("{}/dest%dir", "file://{}/dest%dir/"),
        ('{}/dest"dir', 'file://{}/dest"dir/'),
        ("{}/dest'dir", "'file://{}/dest''dir/'"),
        ("{}/dest\tdir", "'file://{}/dest\tdir/'"),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_copy_remote_to_local_quoted_uri(
    mock_execute, runner, mock_cursor, raw_path, expected_uri
):
    mock_execute.return_value = mock_cursor(["row"], [])
    with TemporaryDirectory() as tmp_dir:
        tmp_dir = Path(tmp_dir).resolve()
        local_path = raw_path.replace("{}", str(tmp_dir))
        file_uri = expected_uri.replace("{}", str(tmp_dir))
        result = runner.invoke(
            ["stage", "copy", "-c", "empty", "@stageName", local_path]
        )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(f"get @stageName {file_uri} parallel=4")


@pytest.mark.parametrize(
    "raw_path,expected_uri",
    [
        ("{}/dest", "file://{}/dest/"),
        ("{}/dest.dir", "file://{}/dest.dir/"),
        ("{}/dest0", "file://{}/dest0/"),
        ("{}/dest dir", "'file://{}/dest dir/'"),
        ("{}/dest#dir", "file://{}/dest#dir/"),
        ("{}/dest*dir", "file://{}/dest*dir/"),
        ("{}/dest_?dir", "file://{}/dest_?dir/"),
        ("{}/dest%dir", "file://{}/dest%dir/"),
        ('{}/dest"dir', 'file://{}/dest"dir/'),
        ("{}/dest'dir", "'file://{}/dest''dir/'"),
        ("{}/dest\tdir", "'file://{}/dest\tdir/'"),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_copy_remote_to_local_quoted_uri_recursive(
    mock_execute, runner, mock_cursor, raw_path, expected_uri
):
    mock_execute.side_effect = [
        mock_cursor([{"name": "stageName/file.py"}], []),
        mock_cursor([raw_path], ["file"]),
    ]
    with TemporaryDirectory() as tmp_dir:
        tmp_dir = Path(tmp_dir).resolve()
        local_path = raw_path.replace("{}", str(tmp_dir))
        file_uri = expected_uri.replace("{}", str(tmp_dir))
        result = runner.invoke(
            [
                "stage",
                "copy",
                "-c",
                "empty",
                "@stageName",
                local_path,
                "--recursive",
            ]
        )
    assert result.exit_code == 0, result.output
    assert mock_execute.mock_calls == [
        mock.call("ls @stageName", cursor_class=DictCursor),
        mock.call(f"get @stageName/ {file_uri} parallel=4"),
    ]


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_copy_local_to_remote(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    with TemporaryDirectory() as tmp_dir:
        result = runner.invoke(
            [
                "stage",
                "copy",
                "-c",
                "empty",
                "--overwrite",
                "--parallel",
                42,
                "--auto-compress",
                str(tmp_dir),
                "@stageName",
            ]
        )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        f"put file://{Path(tmp_dir).resolve()}/* @stageName auto_compress=true parallel=42 overwrite=True",
        cursor_class=SnowflakeCursor,
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_copy_local_to_remote_quoted_stage(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    with TemporaryDirectory() as tmp_dir:
        result = runner.invoke(
            [
                "stage",
                "copy",
                "-c",
                "empty",
                "--overwrite",
                "--parallel",
                42,
                str(tmp_dir),
                '@"stage name"',
            ]
        )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        f"put file://{Path(tmp_dir).resolve()}/* '@\"stage name\"' auto_compress=false parallel=42 overwrite=True",
        cursor_class=SnowflakeCursor,
    )


@pytest.mark.parametrize(
    "raw_path,expected_uri",
    [
        ("{}/readme.md", "file://{}/readme.md"),
        ("{}/readme0.md", "file://{}/readme0.md"),
        ("{}/read me.md", "'file://{}/read me.md'"),
        ("{}/read#me.md", "file://{}/read#me.md"),
        ("{}/read*.md", "file://{}/read*.md"),
        ("{}/read_?me.md", "file://{}/read_?me.md"),
        ("{}/read%me.md", "file://{}/read%me.md"),
        ('{}/read"me.md', 'file://{}/read"me.md'),
        ("{}/read'me.md", "'file://{}/read''me.md'"),
        ("{}/read\tme.md", "'file://{}/read\tme.md'"),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_copy_local_to_remote_quoted_path(
    mock_execute, runner, mock_cursor, raw_path, expected_uri
):
    mock_execute.return_value = mock_cursor(["row"], [])
    with TemporaryDirectory() as tmp_dir:
        tmp_dir = Path(tmp_dir).resolve()
        local_path = raw_path.replace("{}", str(tmp_dir))
        file_uri = expected_uri.replace("{}", str(tmp_dir))

        result = runner.invoke(
            [
                "stage",
                "copy",
                "-c",
                "empty",
                "--overwrite",
                "--parallel",
                42,
                local_path,
                "@stageName",
            ]
        )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        f"put {file_uri} @stageName auto_compress=false parallel=42 overwrite=True",
        cursor_class=SnowflakeCursor,
    )


@pytest.mark.parametrize(
    "local_path,expected_uri",
    [
        # Simple Windows path (no chars requiring a quoted literal) — backslashes
        # are allowed by UNQUOTED_FILE_URI_REGEX, so returned bare.
        ("C:\\Users\\dev\\tmp", "file://C:\\Users\\dev\\tmp"),
        # Path with `~` forces a quoted literal. Backslashes must be doubled so
        # Snowflake's file-URI parser sees the original path.
        (
            "C:\\Users\\RUNNER~1\\AppData\\Local\\Temp\\tmp4r6z_9uw",
            "'file://C:\\\\Users\\\\RUNNER~1\\\\AppData\\\\Local\\\\Temp\\\\tmp4r6z_9uw'",
        ),
        # Space also forces a quoted literal; backslashes still need doubling.
        ("C:\\My Files\\x", "'file://C:\\\\My Files\\\\x'"),
    ],
)
def test_stage_manager_to_uri_escapes_backslashes(local_path, expected_uri):
    assert StageManager()._to_uri(local_path) == expected_uri  # noqa: SLF001


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_copy_local_to_remote_star(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    with TemporaryDirectory() as tmp_dir:
        result = runner.invoke(
            [
                "stage",
                "copy",
                "-c",
                "empty",
                "--overwrite",
                "--parallel",
                42,
                str(tmp_dir) + "/*.py",
                "@stageName",
            ]
        )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        f"put file://{Path(tmp_dir).resolve()}/*.py @stageName auto_compress=false parallel=42 overwrite=True",
        cursor_class=SnowflakeCursor,
    )


@pytest.mark.parametrize(
    "source, dest",
    [
        ("local/path", "other/local/path"),
        ("@~/dir1", "@~/dir2"),
    ],
)
def test_copy_throws_error_for_same_platform_operation(
    runner, source, dest, os_agnostic_snapshot
):
    result = runner.invoke(["stage", "copy", source, dest])
    assert result.exit_code == 1
    assert result.output == os_agnostic_snapshot


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_copy_stage_to_stage(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(["stage", "copy", "@snow/stage", "@stage/snow"])
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        "copy files into @stage/snow/ from @snow/stage"
    )


def test_copy_files_quotes_source_and_destination_paths():
    mgr = StageManager()
    with mock.patch.object(mgr, "execute_query") as mock_execute:
        mgr.copy_files("@repo/foo;bar", '@dst/"dir;x"')
        query = mock_execute.call_args[0][0]
        dest = to_string_literal('@dst/"dir;x"/')
        source = to_string_literal("@repo/foo;bar")
        assert query == f"copy files into {dest} from {source}"
        assert len([s for s, _ in split_statements(StringIO(query))]) == 1


def test_copy_files_quotes_git_source_path():
    mgr = GitManager()
    with mock.patch.object(mgr, "execute_query") as mock_execute:
        mgr.copy_files("@repo/branches/main/x;payload", "@dst")
        query = mock_execute.call_args[0][0]
        source = to_string_literal("@repo/branches/main/x;payload")
        assert query == f"copy files into @dst/ from {source}"
        assert len([s for s, _ in split_statements(StringIO(query))]) == 1


@pytest.mark.parametrize(
    "stage_path, files_on_stage, expected_stage_path, expected_calls",
    [
        (
            "@exe",
            ["a/s2.sql", "a/b/s3.sql", "s1.sql"],
            "@exe",
            [
                "get @exe/ file://{}/ parallel=4 pattern='(?:^|.*/)(?:s1\\.sql)$'",
                "get @exe/a/ file://{}/a/ parallel=4 pattern='(?:^|.*/)a/[^/]+$'",
                "get @exe/a/b/ file://{}/a/b/ parallel=4",
            ],
        ),
        (
            "@exe/",
            ["a/s2.sql", "a/b/s3.sql", "s1.sql"],
            "@exe/",
            [
                "get @exe/ file://{}/ parallel=4 pattern='(?:^|.*/)(?:s1\\.sql)$'",
                "get @exe/a/ file://{}/a/ parallel=4 pattern='(?:^|.*/)a/[^/]+$'",
                "get @exe/a/b/ file://{}/a/b/ parallel=4",
            ],
        ),
        (
            "@exe/a",
            ["a/s2.sql", "a/b/s3.sql"],
            "@exe/a",
            [
                "get @exe/a/ file://{}/ parallel=4 pattern='(?:^|.*/)(?:s2\\.sql)$'",
                "get @exe/a/b/ file://{}/b/ parallel=4",
            ],
        ),
        (
            "@exe/a/",
            ["a/s2.sql", "a/b/s3.sql"],
            "@exe/a/",
            [
                "get @exe/a/ file://{}/ parallel=4 pattern='(?:^|.*/)(?:s2\\.sql)$'",
                "get @exe/a/b/ file://{}/b/ parallel=4",
            ],
        ),
        (
            "@exe/a/b",
            ["a/b/s3.sql"],
            "@exe/a/b",
            [
                "get @exe/a/b/ file://{}/ parallel=4",
            ],
        ),
        (
            "@exe/a/b/",
            ["a/b/s3.sql"],
            "@exe/a/b/",
            [
                "get @exe/a/b/ file://{}/ parallel=4",
            ],
        ),
        (
            "@exe/a/b/s3.sql",
            ["a/b/s3.sql"],
            "@exe/a/b/s3.sql",
            [
                "get @exe/a/b/s3.sql file://{}/ parallel=4",
            ],
        ),
        (
            "@exe/s1.sql",
            ["s1.sql"],
            "@exe/s1.sql",
            [
                "get @exe/s1.sql file://{}/ parallel=4",
            ],
        ),
        (
            "@db.schema.exe",
            ["a/s2.sql", "a/b/s3.sql", "s1.sql"],
            "@db.schema.exe",
            [
                "get @db.schema.exe/ file://{}/ parallel=4 pattern='(?:^|.*/)(?:s1\\.sql)$'",
                "get @db.schema.exe/a/ file://{}/a/ parallel=4 pattern='(?:^|.*/)a/[^/]+$'",
                "get @db.schema.exe/a/b/ file://{}/a/b/ parallel=4",
            ],
        ),
        (
            "@db.schema.exe/",
            ["a/s2.sql", "a/b/s3.sql", "s1.sql"],
            "@db.schema.exe/",
            [
                "get @db.schema.exe/ file://{}/ parallel=4 pattern='(?:^|.*/)(?:s1\\.sql)$'",
                "get @db.schema.exe/a/ file://{}/a/ parallel=4 pattern='(?:^|.*/)a/[^/]+$'",
                "get @db.schema.exe/a/b/ file://{}/a/b/ parallel=4",
            ],
        ),
        (
            "@db.schema.exe/a/",
            ["a/s2.sql", "a/b/s3.sql"],
            "@db.schema.exe/a/",
            [
                "get @db.schema.exe/a/ file://{}/ parallel=4 pattern='(?:^|.*/)(?:s2\\.sql)$'",
                "get @db.schema.exe/a/b/ file://{}/b/ parallel=4",
            ],
        ),
        (
            "@db.schema.exe/a/b/s3.sql",
            ["a/b/s3.sql"],
            "@db.schema.exe/a/b/s3.sql",
            [
                "get @db.schema.exe/a/b/s3.sql file://{}/ parallel=4",
            ],
        ),
        (
            "@schema.exe",
            ["a/s2.sql", "s1.sql"],
            "@schema.exe",
            [
                "get @schema.exe/ file://{}/ parallel=4 pattern='(?:^|.*/)(?:s1\\.sql)$'",
                "get @schema.exe/a/ file://{}/a/ parallel=4",
            ],
        ),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_copy_get_recursive(
    mock_execute,
    mock_cursor,
    temporary_directory,
    stage_path,
    files_on_stage,
    expected_stage_path,
    expected_calls,
):
    mock_execute.return_value = mock_cursor(
        [{"name": f"exe/{file}"} for file in files_on_stage], []
    )

    StageManager().get_recursive(stage_path, Path(temporary_directory))

    ls_call, *copy_calls = mock_execute.mock_calls
    assert ls_call == mock.call(f"ls {expected_stage_path}", cursor_class=DictCursor)
    assert sorted(call.args[0] for call in copy_calls) == sorted(
        c.format(temporary_directory) for c in expected_calls
    )


@pytest.mark.parametrize(
    "stage_path, files_on_stage, expected_stage_path, expected_calls",
    [
        (
            "@~",
            ["a/s2.sql", "a/b/s3.sql", "s1.sql"],
            "@~",
            [
                "get '@~/' file://{}/ parallel=4 pattern='(?:^|.*/)(?:s1\\.sql)$'",
                "get '@~/a/' file://{}/a/ parallel=4 pattern='(?:^|.*/)a/[^/]+$'",
                "get '@~/a/b/' file://{}/a/b/ parallel=4",
            ],
        ),
        (
            "@~/a",
            ["a/s2.sql", "a/b/s3.sql"],
            "@~/a",
            [
                "get '@~/a/' file://{}/ parallel=4 pattern='(?:^|.*/)(?:s2\\.sql)$'",
                "get '@~/a/b/' file://{}/b/ parallel=4",
            ],
        ),
        (
            "@~/a/b/s3.sql",
            ["a/b/s3.sql"],
            "@~/a/b/s3.sql",
            [
                "get '@~/a/b/s3.sql' file://{}/ parallel=4",
            ],
        ),
        (
            "@~/s1.sql",
            ["s1.sql"],
            "@~/s1.sql",
            [
                "get '@~/s1.sql' file://{}/ parallel=4",
            ],
        ),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_copy_get_recursive_from_user_stage(
    mock_execute,
    mock_cursor,
    temporary_directory,
    stage_path,
    files_on_stage,
    expected_stage_path,
    expected_calls,
):
    mock_execute.return_value = mock_cursor(
        [{"name": file} for file in files_on_stage], []
    )

    StageManager().get_recursive(stage_path, Path(temporary_directory))

    ls_call, *copy_calls = mock_execute.mock_calls
    assert ls_call == mock.call(f"ls '{expected_stage_path}'", cursor_class=DictCursor)
    assert sorted(call.args[0] for call in copy_calls) == sorted(
        c.format(temporary_directory) for c in expected_calls
    )


@pytest.mark.parametrize(
    "stage_path, files_on_stage, expected_stage_path, expected_calls",
    [
        (
            "@repo/tags/v3.6.0/Casks",
            [
                "repo/tags/v3.6.0/Casks/snowcli.rb",
                "repo/tags/v3.6.0/Casks/snowcli.tmpl.rb",
            ],
            "@repo/tags/v3.6.0/Casks",
            [
                "get @repo/tags/v3.6.0/Casks/ file://{}/ parallel=4",
            ],
        ),
        (
            "@repo/branches/main/",
            ["repo/branches/main/README.md", "repo/branches/main/dir/file.txt"],
            "@repo/branches/main/",
            [
                "get @repo/branches/main/ file://{}/ parallel=4 pattern='(?:^|.*/)(?:README\\.md)$'",
                "get @repo/branches/main/dir/ file://{}/dir/ parallel=4",
            ],
        ),
        (
            "@repo/tags/v3.6.0/README.md",
            ["repo/tags/v3.6.0/README.md"],
            "@repo/tags/v3.6.0/README.md",
            [
                "get @repo/tags/v3.6.0/README.md file://{}/ parallel=4",
            ],
        ),
    ],
)
@mock.patch(f"{GIT_MANAGER}.execute_query")
def test_copy_get_recursive_from_git_repo(
    mock_execute,
    mock_cursor,
    temporary_directory,
    stage_path,
    files_on_stage,
    expected_stage_path,
    expected_calls,
):
    mock_execute.return_value = mock_cursor(
        [{"name": file} for file in files_on_stage], []
    )

    GitManager().get_recursive(stage_path, Path(temporary_directory))

    ls_call, *copy_calls = mock_execute.mock_calls
    assert ls_call == mock.call(f"ls {expected_stage_path}", cursor_class=DictCursor)
    assert sorted(call.args[0] for call in copy_calls) == sorted(
        c.format(temporary_directory) for c in expected_calls
    )


@pytest.mark.parametrize(
    "stage_path, files_on_stage, expected_stage_path, expected_calls",
    [
        (
            "snow://project/DCM_DEMO.PROJECTS.DCM_PROJECT_DEV/deployments/DEPLOYMENT$3/",
            [
                "deployments/DEPLOYMENT$3/manifest.yml",
                "deployments/DEPLOYMENT$3/scripts/setup.sql",
            ],
            "'snow://project/DCM_DEMO.PROJECTS.DCM_PROJECT_DEV/deployments/DEPLOYMENT$3/'",
            [
                "get 'snow://project/DCM_DEMO.PROJECTS.DCM_PROJECT_DEV/deployments/DEPLOYMENT$3/' file://{}/ parallel=4 pattern='(?:^|.*/)(?:manifest\\.yml)$'",
                "get 'snow://project/DCM_DEMO.PROJECTS.DCM_PROJECT_DEV/deployments/DEPLOYMENT$3/scripts/' file://{}/scripts/ parallel=4",
            ],
        ),
        (
            "snow://project/MY_DB.MY_SCHEMA.MY_PROJECT/deployments/deploy_v1/",
            [
                "deployments/deploy_v1/app.py",
                "deployments/deploy_v1/lib/utils.py",
            ],
            "'snow://project/MY_DB.MY_SCHEMA.MY_PROJECT/deployments/deploy_v1/'",
            [
                "get 'snow://project/MY_DB.MY_SCHEMA.MY_PROJECT/deployments/deploy_v1/' file://{}/ parallel=4 pattern='(?:^|.*/)(?:app\\.py)$'",
                "get 'snow://project/MY_DB.MY_SCHEMA.MY_PROJECT/deployments/deploy_v1/lib/' file://{}/lib/ parallel=4",
            ],
        ),
        (
            "snow://streamlit/DB.SCHEMA.MY_APP/",
            [
                "streamlit_app.py",
                "pages/page1.py",
            ],
            "'snow://streamlit/DB.SCHEMA.MY_APP/'",
            [
                "get 'snow://streamlit/DB.SCHEMA.MY_APP/' file://{}/ parallel=4 pattern='(?:^|.*/)(?:streamlit_app\\.py)$'",
                "get 'snow://streamlit/DB.SCHEMA.MY_APP/pages/' file://{}/pages/ parallel=4",
            ],
        ),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_copy_get_recursive_from_vstage(
    mock_execute,
    mock_cursor,
    temporary_directory,
    stage_path,
    files_on_stage,
    expected_stage_path,
    expected_calls,
):
    mock_execute.return_value = mock_cursor(
        [{"name": file} for file in files_on_stage], []
    )

    StageManager().get_recursive(stage_path, Path(temporary_directory))

    ls_call, *copy_calls = mock_execute.mock_calls
    assert ls_call == mock.call(f"ls {expected_stage_path}", cursor_class=DictCursor)
    assert sorted(call.args[0] for call in copy_calls) == sorted(
        c.format(temporary_directory) for c in expected_calls
    )


@pytest.mark.parametrize(
    "stage_path, files_on_stage, expected_stage_path, expected_calls",
    [
        # Snowflake returns lowercase identifiers in ls output (DEPLOYMENT$1 -> deployment$1)
        (
            "snow://project/TEMP.DEV_PLATFORM_MAA.DEVPLATFORM_MAA_PROJECT/deployments/DEPLOYMENT$1/",
            [
                "deployments/deployment$1/deploy_metadata.json",
                "deployments/deployment$1/scripts/setup.sql",
            ],
            "'snow://project/TEMP.DEV_PLATFORM_MAA.DEVPLATFORM_MAA_PROJECT/deployments/DEPLOYMENT$1/'",
            [
                "get 'snow://project/TEMP.DEV_PLATFORM_MAA.DEVPLATFORM_MAA_PROJECT/deployments/deployment$1/' file://{}/ parallel=4 pattern='(?:^|.*/)(?:deploy_metadata\\.json)$'",
                "get 'snow://project/TEMP.DEV_PLATFORM_MAA.DEVPLATFORM_MAA_PROJECT/deployments/deployment$1/scripts/' file://{}/scripts/ parallel=4",
            ],
        ),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_copy_get_recursive_from_vstage_case_mismatch(
    mock_execute,
    mock_cursor,
    temporary_directory,
    stage_path,
    files_on_stage,
    expected_stage_path,
    expected_calls,
):
    mock_execute.return_value = mock_cursor(
        [{"name": file} for file in files_on_stage], []
    )

    StageManager().get_recursive(stage_path, Path(temporary_directory))

    ls_call, *copy_calls = mock_execute.mock_calls
    assert ls_call == mock.call(f"ls {expected_stage_path}", cursor_class=DictCursor)
    assert sorted(call.args[0] for call in copy_calls) == sorted(
        c.format(temporary_directory) for c in expected_calls
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_create(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(["stage", "create", "-c", "empty", "stageName"])
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        "create stage if not exists IDENTIFIER('stageName') encryption = (type = 'SNOWFLAKE_FULL')"
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_create_encryption(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    for encryption in ["SNOWFLAKE_SSE", "SNOWFLAKE_FULL"]:
        result = runner.invoke(
            ["stage", "create", '"stage name"', "--encryption", encryption]
        )
        assert result.exit_code == 0, result.output
        mock_execute.assert_called_once_with(
            f"""create stage if not exists IDENTIFIER('"stage name"') encryption = (type = '{encryption}')"""
        )
        mock_execute.reset_mock()

    result = runner.invoke(
        ["stage", "create", '"stage name"', "--encryption", "incorrect_encryption"]
    )
    assert result.exit_code == 2, result.output
    assert (
        "Invalid value for '--encryption': 'incorrect_encryption' is not one of"
        in result.output
    )
    assert "'SNOWFLAKE_FULL', 'SNOWFLAKE_SSE'." in result.output


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_create_quoted(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(["stage", "create", "-c", "empty", '"stage name"'])
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        """create stage if not exists IDENTIFIER('"stage name"') encryption = (type = 'SNOWFLAKE_FULL')"""
    )


@pytest.mark.parametrize(
    "fqn, expected_query",
    [
        (FQN.from_string("stagename"), "show stages like 'STAGENAME'"),
        (
            FQN.from_string("myschema.stagename"),
            "show stages like 'STAGENAME' in schema myschema",
        ),
        (
            FQN.from_string("mydb.myschema.stagename"),
            "show stages like 'STAGENAME' in schema mydb.myschema",
        ),
        (
            FQN.from_string('"Mixed Case"'),
            "show stages like 'Mixed Case'",
        ),
        # underscores in the name must be escaped so LIKE treats them literally
        (
            FQN.from_string("stage_name"),
            r"show stages like 'STAGE\\_NAME'",
        ),
        (
            FQN.from_string('"My DB"."My Schema".stage_name'),
            'show stages like \'STAGE\\\\_NAME\' in schema "My DB"."My Schema"',
        ),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_exists_returns_true_when_row_found(
    mock_execute, mock_cursor, fqn, expected_query
):
    mock_execute.return_value = mock_cursor(
        [{"name": unquote_identifier(fqn.name)}], ["name"]
    )
    assert StageManager().stage_exists(fqn) is True
    mock_execute.assert_called_once_with(expected_query, cursor_class=DictCursor)


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_exists_returns_false_when_no_rows(mock_execute, mock_cursor):
    mock_execute.return_value = mock_cursor([], [])
    assert StageManager().stage_exists(FQN.from_string("stageName")) is False


@pytest.mark.parametrize(
    "stage_name, returned_name",
    [
        ('"foo"', "FOO"),
        ("foo", "foo"),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_exists_returns_false_when_show_name_case_differs(
    mock_execute, mock_cursor, stage_name, returned_name
):
    """SHOW LIKE is case-insensitive, so a different-case row is not this stage."""
    mock_execute.return_value = mock_cursor([{"name": returned_name}], ["name"])
    assert StageManager().stage_exists(FQN.from_string(stage_name)) is False


@pytest.mark.parametrize(
    "errno", [DOES_NOT_EXIST_OR_CANNOT_BE_PERFORMED, INSUFFICIENT_PRIVILEGES]
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_exists_returns_false_on_expected_errors(mock_execute, errno):
    mock_execute.side_effect = ProgrammingError(msg="boom", errno=errno)
    assert StageManager().stage_exists(FQN.from_string("stageName")) is False


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_exists_reraises_unexpected_errors(mock_execute):
    mock_execute.side_effect = ProgrammingError(msg="boom", errno=999)
    with pytest.raises(ProgrammingError):
        StageManager().stage_exists(FQN.from_string("stageName"))


@mock.patch("snowflake.cli._plugins.object.commands.ObjectManager.execute_query")
def test_stage_drop(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(["object", "drop", "stage", "stageName", "-c", "empty"])
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with("drop stage IDENTIFIER('stageName')")


@mock.patch("snowflake.cli._plugins.object.commands.ObjectManager.execute_query")
def test_stage_drop_quoted(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(["object", "drop", "stage", '"stage name"', "-c", "empty"])
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with("""drop stage IDENTIFIER('"stage name"')""")


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_remove(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(
        ["stage", "remove", "-c", "empty", "stageName", "my/file/foo.csv"]
    )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with("remove @stageName/my/file/foo.csv")


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_remove_quoted(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(
        ["stage", "remove", "-c", "empty", '"stage name"', "my/file/foo.csv"]
    )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with("remove '@\"stage name\"/my/file/foo.csv'")


@pytest.mark.parametrize("stage", ["@~", "~"])
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_remove_user_stage(mock_execute, stage, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(["stage", "remove", "-c", "empty", stage, "file.csv"])
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with("remove '@~/file.csv'")


@pytest.mark.parametrize("stage", ["@~/dir", "~/dir"])
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_remove_user_stage_with_directory_is_rejected(
    mock_execute, stage, runner, mock_cursor
):
    result = runner.invoke(["stage", "remove", "-c", "empty", stage, "file.csv"])
    assert result.exit_code == 1, result.output
    assert "Specified name '~/dir' is not valid name." in result.output
    mock_execute.assert_not_called()


@pytest.mark.parametrize("file_name", ["it's.csv", "my file.csv"])
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_remove_user_stage_quotes_file_name(
    mock_execute, file_name, runner, mock_cursor
):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(["stage", "remove", "-c", "empty", "@~", file_name])
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        "remove " + to_string_literal(f"@~/{file_name}")
    )


@pytest.mark.parametrize(
    "command",
    [
        ["stage", "create"],
        ["stage", "describe"],
        ["stage", "drop"],
    ],
)
@pytest.mark.parametrize("stage", ["@~", "~"])
@mock.patch("snowflake.cli._plugins.object.commands.ObjectManager.execute_query")
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_commands_reject_user_stage(
    mock_stage_execute, mock_object_execute, stage, command, runner
):
    result = runner.invoke([*command, stage, "-c", "empty"])
    assert result.exit_code == 1, result.output
    assert (
        "The user stage '@~' is not supported by this command. Use a named stage."
        in " ".join(result.output.split())
    )
    mock_stage_execute.assert_not_called()
    mock_object_execute.assert_not_called()


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_print_result_for_put_directory(
    mock_execute, mock_cursor, runner, os_agnostic_snapshot
):
    mock_execute.return_value = mock_cursor(
        rows=[
            ["file1.txt", "file1.txt", 10, 8, "NONE", "NONE", "UPLOADED", ""],
            ["file2.txt", "file2.txt", 10, 8, "NONE", "NONE", "UPLOADED", ""],
            ["file3.txt", "file3.txt", 10, 8, "NONE", "NONE", "UPLOADED", ""],
        ],
        columns=[
            "source",
            "target",
            "source_size",
            "target_size",
            "source_compression",
            "target_compression",
            "status",
            "message",
        ],
    )

    with TemporaryDirectory() as tmp_dir:
        tmp_dir_path = Path(tmp_dir)
        (tmp_dir_path / "file1.txt").touch()
        (tmp_dir_path / "file2.txt").touch()
        (tmp_dir_path / "file3.txt").touch()
        result = runner.invoke(["stage", "copy", tmp_dir, "@stageName"])

    assert result.exit_code == 0, result.output
    assert result.output == os_agnostic_snapshot


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_print_result_for_get_all_files_from_stage(
    mock_execute, mock_cursor, runner, os_agnostic_snapshot
):
    mock_execute.return_value = mock_cursor(
        rows=[
            ["file1.txt", 10, "DOWNLOADED", ""],
            ["file2.txt", 10, "DOWNLOADED", ""],
            ["file3.txt", 10, "DOWNLOADED", ""],
        ],
        columns=[
            "file",
            "size",
            "status",
            "message",
        ],
    )

    with TemporaryDirectory() as tmp_dir:
        result = runner.invoke(["stage", "copy", "@stageName", tmp_dir])

    assert result.exit_code == 0, result.output
    assert result.output == os_agnostic_snapshot


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_print_result_for_get_all_files_from_stage_recursive(
    mock_execute, mock_cursor, runner, os_agnostic_snapshot
):
    columns = ["file", "size", "status", "message"]
    mock_execute.side_effect = [
        mock_cursor(
            [
                {"name": "file1.txt"},
                {"name": "file2.txt"},
                {"name": "file3.txt"},
            ],
            [],
        ),
        mock_cursor([("file1.txt", 10, "DOWNLOADED", "")], columns),
        mock_cursor([("file2.txt", 10, "DOWNLOADED", "")], columns),
        mock_cursor([("file3.txt", 10, "DOWNLOADED", "")], columns),
    ]

    with TemporaryDirectory() as tmp_dir:
        result = runner.invoke(["stage", "copy", "@stageName", tmp_dir, "--recursive"])

    assert result.exit_code == 0, result.output
    assert result.output == os_agnostic_snapshot


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_internal_remove(mock_execute, mock_cursor):
    mock_execute.return_value = mock_cursor([("old_role",)], [])
    sm = StageManager()
    sm.remove("stageName", "my/file/foo.csv", "new_role")
    expected = [
        mock.call("select current_role()"),
        mock.call("use role new_role"),
        mock.call("remove @stageName/my/file/foo.csv"),
        mock.call("use role old_role"),
    ]
    assert mock_execute.mock_calls == expected


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_internal_remove_quoted(mock_execute, mock_cursor):
    mock_execute.return_value = mock_cursor([("old_role",)], [])
    sm = StageManager()
    sm.remove('"stage name"', "my/file/foo.csv", "new_role")
    expected = [
        mock.call("select current_role()"),
        mock.call("use role new_role"),
        mock.call("remove '@\"stage name\"/my/file/foo.csv'"),
        mock.call("use role old_role"),
    ]
    assert mock_execute.mock_calls == expected


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_internal_remove_no_role_change(mock_execute, mock_cursor):
    mock_execute.return_value = mock_cursor([("old_role",)], [])
    sm = StageManager()
    sm.remove("stageName", "my/file/foo.csv", "old_role")
    expected = [
        mock.call("select current_role()"),
        mock.call("remove @stageName/my/file/foo.csv"),
    ]
    assert mock_execute.mock_calls == expected


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_internal_put(mock_execute, mock_cursor):
    mock_execute.return_value = mock_cursor([("old_role",)], [])
    with TemporaryDirectory() as tmp_dir:
        sm = StageManager()
        sm.put(Path(tmp_dir).resolve(), "stageName", role="new_role")
        expected = [
            mock.call("select current_role()"),
            mock.call("use role new_role"),
            mock.call(
                f"put file://{Path(tmp_dir).resolve()}/* @stageName auto_compress=false parallel=4 overwrite=False",
                cursor_class=SnowflakeCursor,
            ),
            mock.call("use role old_role"),
        ]
        assert mock_execute.mock_calls == expected


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_internal_put_quoted_stage(mock_execute, mock_cursor):
    mock_execute.return_value = mock_cursor([("old_role",)], [])
    with TemporaryDirectory() as tmp_dir:
        sm = StageManager()
        sm.put(Path(tmp_dir).resolve(), '"stage name"', role="new_role")
        expected = [
            mock.call("select current_role()"),
            mock.call("use role new_role"),
            mock.call(
                f"put file://{Path(tmp_dir).resolve()}/* '@\"stage name\"' auto_compress=false parallel=4 overwrite=False",
                cursor_class=SnowflakeCursor,
            ),
            mock.call("use role old_role"),
        ]
        assert mock_execute.mock_calls == expected


@pytest.mark.parametrize(
    "raw_path,expected_uri",
    [
        ("{}/readme.md", "file://{}/readme.md"),
        ("{}/readme0.md", "file://{}/readme0.md"),
        ("{}/read me.md", "'file://{}/read me.md'"),
        ("{}/read#me.md", "file://{}/read#me.md"),
        ("{}/read*.md", "file://{}/read*.md"),
        ("{}/read_?me.md", "file://{}/read_?me.md"),
        ("{}/read%me.md", "file://{}/read%me.md"),
        ('{}/read"me.md', 'file://{}/read"me.md'),
        ("{}/read'me.md", "'file://{}/read''me.md'"),
        ("{}/read\tme.md", "'file://{}/read\tme.md'"),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_internal_put_quoted_path(
    mock_execute, mock_cursor, raw_path, expected_uri
):
    mock_execute.return_value = mock_cursor([("old_role",)], [])
    with TemporaryDirectory() as tmp_dir:
        sm = StageManager()
        tmp_dir = Path(tmp_dir).resolve()
        src_path = raw_path.replace("{}", str(tmp_dir))
        src_uri = expected_uri.replace("{}", str(tmp_dir))
        sm.put(src_path, "stageName", role="new_role")
        expected = [
            mock.call("select current_role()"),
            mock.call("use role new_role"),
            mock.call(
                f"put {src_uri} @stageName auto_compress=false parallel=4 overwrite=False",
                cursor_class=SnowflakeCursor,
            ),
            mock.call("use role old_role"),
        ]
        assert mock_execute.mock_calls == expected


@pytest.mark.parametrize(
    "stage_path, expected_stage, expected_files",
    [
        ("@exe", "@exe", ["@exe/s1.sql", "@exe/a/S3.sql", "@exe/a/b/s4.sql"]),
        ("exe", "@exe", ["@exe/s1.sql", "@exe/a/S3.sql", "@exe/a/b/s4.sql"]),
        ("exe/", "@exe", ["@exe/s1.sql", "@exe/a/S3.sql", "@exe/a/b/s4.sql"]),
        ("exe/*", "@exe", ["@exe/s1.sql", "@exe/a/S3.sql", "@exe/a/b/s4.sql"]),
        ("exe/*.sql", "@exe", ["@exe/s1.sql", "@exe/a/S3.sql", "@exe/a/b/s4.sql"]),
        ("exe/a", "@exe", ["@exe/a/S3.sql", "@exe/a/b/s4.sql"]),
        ("exe/a/", "@exe", ["@exe/a/S3.sql", "@exe/a/b/s4.sql"]),
        ("exe/a/*", "@exe", ["@exe/a/S3.sql", "@exe/a/b/s4.sql"]),
        ("exe/a/*.sql", "@exe", ["@exe/a/S3.sql", "@exe/a/b/s4.sql"]),
        ("exe/a/b", "@exe", ["@exe/a/b/s4.sql"]),
        ("exe/a/b/", "@exe", ["@exe/a/b/s4.sql"]),
        ("exe/a/b/*", "@exe", ["@exe/a/b/s4.sql"]),
        ("exe/a/b/*.sql", "@exe", ["@exe/a/b/s4.sql"]),
        ("exe/s?.sql", "@exe", ["@exe/s1.sql"]),
        ("exe/s1.sql", "@exe", ["@exe/s1.sql"]),
        (
            "@db.schema.exe",
            "@db.schema.exe",
            [
                "@db.schema.exe/s1.sql",
                "@db.schema.exe/a/S3.sql",
                "@db.schema.exe/a/b/s4.sql",
            ],
        ),
        (
            "db.schema.exe",
            "@db.schema.exe",
            [
                "@db.schema.exe/s1.sql",
                "@db.schema.exe/a/S3.sql",
                "@db.schema.exe/a/b/s4.sql",
            ],
        ),
        ("@db.schema.exe/s1.sql", "@db.schema.exe", ["@db.schema.exe/s1.sql"]),
        ("@db.schema.exe/a/S3.sql", "@db.schema.exe", ["@db.schema.exe/a/S3.sql"]),
        ("@DB.SCHEMA.EXE/s1.sql", "@DB.SCHEMA.EXE", ["@DB.SCHEMA.EXE/s1.sql"]),
        ("@DB.schema.EXE/a/S3.sql", "@DB.schema.EXE", ["@DB.schema.EXE/a/S3.sql"]),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_execute(
    mock_execute,
    mock_cursor,
    runner,
    stage_path,
    expected_stage,
    expected_files,
    os_agnostic_snapshot,
    caplog,
):
    mock_execute.return_value = mock_cursor(
        [
            {"name": "exe/a/S3.sql"},
            {"name": "exe/a/b/s4.sql"},
            {"name": "exe/s1.sql"},
            {"name": "exe/s2"},
        ],
        [],
    )

    result = runner.invoke(["stage", "execute", stage_path])

    assert result.exit_code == 0, result.output
    ls_call, *execute_calls = mock_execute.mock_calls
    assert ls_call == mock.call(f"ls {expected_stage}", cursor_class=DictCursor)
    assert execute_calls == [
        mock.call(f"execute immediate from {p}") for p in expected_files
    ]
    assert result.output == os_agnostic_snapshot
    for expected_file in expected_files:
        assert f"Executing SQL file: {expected_file}" in caplog.messages


@pytest.mark.parametrize(
    "stage_path, listed_names, expected_files",
    [
        (
            "@exe/dev",
            [
                "exe/dev/run.sql",
                "exe/developer/extra.sql",
                "exe/dev.sql",
                "exe/dev_extra.sql",
            ],
            ["@exe/dev/run.sql"],
        ),
        (
            "@exe/dev/",
            [
                "exe/dev/run.sql",
                "exe/developer/extra.sql",
            ],
            ["@exe/dev/run.sql"],
        ),
        (
            "@exe/a",
            [
                "exe/a/S3.sql",
                "exe/a/b/s4.sql",
                "exe/ab/extra.sql",
                "exe/aa.sql",
            ],
            ["@exe/a/S3.sql", "@exe/a/b/s4.sql"],
        ),
        (
            "@exe/dev*",
            [
                "exe/dev/run.sql",
                "exe/developer/extra.sql",
            ],
            ["@exe/dev/run.sql", "@exe/developer/extra.sql"],
        ),
        (
            "@exe/dev.sql",
            [
                "exe/dev.sql",
                "exe/dev/run.sql",
            ],
            ["@exe/dev.sql"],
        ),
        (
            "@exe///",
            [
                "exe/dev/run.sql",
                "exe/developer/extra.sql",
            ],
            ["@exe/dev/run.sql", "@exe/developer/extra.sql"],
        ),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_execute_directory_match_is_path_component(
    mock_execute,
    mock_cursor,
    runner,
    stage_path,
    listed_names,
    expected_files,
):
    mock_execute.return_value = mock_cursor(
        [{"name": name} for name in listed_names],
        [],
    )

    result = runner.invoke(["stage", "execute", stage_path])

    assert result.exit_code == 0, result.output
    ls_call, *execute_calls = mock_execute.mock_calls
    assert ls_call == mock.call("ls @exe", cursor_class=DictCursor)
    assert execute_calls == [
        mock.call(f"execute immediate from {path}") for path in expected_files
    ]


@pytest.mark.parametrize(
    "file_path, directory, expected",
    [
        ("dev/run.sql", "dev", True),
        ("dev/run.sql", "dev/", True),
        ("developer/extra.sql", "dev", False),
        ("dev.sql", "dev", False),
        ("dev/run.sql", "", False),
        ("dev/run.sql", "//", False),
        ("dev/run.sql", "/", False),
    ],
)
def test_is_directory_or_descendant(file_path, directory, expected):
    assert (
        StageManager._is_directory_or_descendant(file_path, directory)  # noqa: SLF001
        is expected
    )


@pytest.mark.parametrize(
    "stage_path, expected_files",
    [
        ("@~", ["@~/s1.sql", "@~/a/s3.sql", "@~/a/b/s4.sql"]),
        ("@~/s1.sql", ["@~/s1.sql"]),
        ("@~/a", ["@~/a/s3.sql", "@~/a/b/s4.sql"]),
        ("@~/a/s3.sql", ["@~/a/s3.sql"]),
        ("@~/a/b", ["@~/a/b/s4.sql"]),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_execute_from_user_stage(
    mock_execute,
    mock_cursor,
    runner,
    stage_path,
    expected_files,
    snapshot,
    caplog,
):
    mock_execute.return_value = mock_cursor(
        [
            {"name": "a/s3.sql"},
            {"name": "a/b/s4.sql"},
            {"name": "s1.sql"},
            {"name": "s2"},
        ],
        [],
    )

    result = runner.invoke(["stage", "execute", stage_path])

    assert result.exit_code == 0, result.output
    ls_call, *execute_calls = mock_execute.mock_calls
    assert ls_call == mock.call(f"ls '@~'", cursor_class=DictCursor)
    assert execute_calls == [
        mock.call(f"execute immediate from '{p}'") for p in expected_files
    ]
    assert result.output == snapshot
    for expected_file in expected_files:
        assert f"Executing SQL file: {expected_file}" in caplog.messages


PYTHON_PROCEDURE_NAME = f"{PYTHON_EXECUTION_PROCEDURE_NAME_PREFIX}_test"
# the real generator, captured before the autouse fixture below patches it
_new_python_procedure_name = StageManager._new_python_procedure_name  # noqa: SLF001


@pytest.fixture(autouse=True)
def _fixed_python_procedure_name():
    """The real procedure name has a random suffix; pin it for stable assertions."""
    with mock.patch.object(
        StageManager, "_new_python_procedure_name", return_value=PYTHON_PROCEDURE_NAME
    ):
        yield


def _python_call(
    file_path: str,
    variables: Optional[dict] = None,
    packages: Optional[list] = None,
):
    """Expected `execute_query` call for executing a Python file on a stage."""
    return mock.call(
        StageManager._build_python_execution_query(  # noqa: SLF001
            file_path,
            variables or {},
            packages or list(PYTHON_EXECUTION_BASE_PACKAGES),
            PYTHON_PROCEDURE_NAME,
        )
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._check_for_requirements_file", return_value=[])
def test_execute_with_variables(mock_requirements, mock_execute, mock_cursor, runner):
    mock_execute.return_value = mock_cursor(
        [{"name": "exe/s1.sql"}, {"name": "exe/s2.py"}], []
    )

    result = runner.invoke(
        [
            "stage",
            "execute",
            "@exe",
            "-D",
            "key1='string value'",
            "-D",
            "key2=1",
            "-D",
            "KEY3=TRUE",
            "-D",
            "key4=NULL",
            "-D",
            "key5='var=value'",
        ]
    )

    assert result.exit_code == 0
    assert mock_execute.mock_calls == [
        mock.call("ls @exe", cursor_class=DictCursor),
        mock.call(
            f"execute immediate from @exe/s1.sql using (key1=>'string value', key2=>1, KEY3=>TRUE, key4=>NULL, key5=>'var=value')"
        ),
        _python_call(
            "@exe/s2.py",
            variables={
                "key1": "string value",
                "key2": "1",
                "KEY3": "TRUE",
                "key4": "NULL",
                "key5": "var=value",
            },
        ),
    ]


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_execute_raise_invalid_variables_error(
    mock_execute, mock_cursor, runner, os_agnostic_snapshot
):
    mock_execute.return_value = mock_cursor([{"name": "exe/s1.sql"}], [])

    result = runner.invoke(
        [
            "stage",
            "execute",
            "@exe",
            "-D",
            "variable",
        ]
    )

    assert result.exit_code == 1
    assert result.output == os_agnostic_snapshot


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_execute_raise_invalid_file_extension_error(
    mock_execute, mock_cursor, runner, os_agnostic_snapshot
):
    mock_execute.return_value = mock_cursor([{"name": "exe/s1.txt"}], [])

    result = runner.invoke(
        [
            "stage",
            "execute",
            "@exe/s1.txt",
        ]
    )

    assert result.exit_code == 1
    assert result.output == os_agnostic_snapshot


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_execute_not_existing_stage(mock_execute, mock_cursor, runner):
    stage_name = "not_existing_stage"
    mock_execute.side_effect = [
        ProgrammingError(
            f"Stage '{stage_name}' does not exist or not authorized.",
            errno=DOES_NOT_EXIST_OR_NOT_AUTHORIZED,
        )
    ]

    result = runner.invoke(["stage", "execute", stage_name])

    assert result.exit_code == 1
    assert (
        f"002003: 2003: Stage '{stage_name}' does not exist or not authorized."
        in result.output
    )

    assert mock_execute.mock_calls == [
        mock.call(f"ls @{stage_name}", cursor_class=DictCursor)
    ]


@pytest.mark.parametrize(
    "stage_path,expected_message",
    [
        ("exe/*.txt", "No files matched pattern '@exe/*.txt'"),
        ("exe/directory", "No files matched pattern '@exe/directory'"),
        ("exe/some_file.sql", "No files matched pattern '@exe/some_file.sql'"),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_execute_no_files_for_stage_path(
    mock_execute, mock_cursor, runner, stage_path, expected_message
):
    mock_execute.return_value = mock_cursor(
        [
            {"name": "exe/a/s3.sql"},
            {"name": "exe/a/b/s4.sql"},
            {"name": "exe/s1.sql"},
        ],
        [],
    )

    result = runner.invoke(["stage", "execute", stage_path, "--on-error", "continue"])

    assert result.exit_code == 1
    assert expected_message in result.output


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._check_for_requirements_file", return_value=[])
def test_execute_stop_on_error(mock_requirements, mock_execute, mock_cursor, runner):
    error_message = "Error"
    # files are executed in alphabetical order of their names
    mock_execute.side_effect = [
        mock_cursor(
            [
                {"name": "exe/s1.sql"},
                {"name": "exe/z1.py"},
                {"name": "exe/s2.sql"},
                {"name": "exe/a1.py"},
                {"name": "exe/s3.sql"},
            ],
            [],
        ),
        mock_cursor([{"1": 1}], []),  # a1.py
        mock_cursor([{"1": 1}], []),  # s1.sql
        ProgrammingError(error_message),  # s2.sql
    ]

    result = runner.invoke(["stage", "execute", "exe"])
    assert result.exit_code == 1

    assert mock_execute.mock_calls == [
        mock.call("ls @exe", cursor_class=DictCursor),
        _python_call("@exe/a1.py"),
        mock.call("execute immediate from @exe/s1.sql"),
        mock.call("execute immediate from @exe/s2.sql"),
    ]
    assert error_message in result.output


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._check_for_requirements_file", return_value=[])
def test_execute_stop_on_python_error(
    mock_requirements, mock_execute, mock_cursor, runner
):
    mock_execute.side_effect = [
        mock_cursor([{"name": "exe/p1.py"}, {"name": "exe/p2.py"}], []),
        ProgrammingError("Python boom"),
    ]

    result = runner.invoke(["stage", "execute", "exe"])

    assert result.exit_code == 1
    assert "Python boom" in result.output
    assert mock_execute.mock_calls == [
        mock.call("ls @exe", cursor_class=DictCursor),
        _python_call("@exe/p1.py"),
    ]


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._check_for_requirements_file", return_value=[])
def test_execute_continue_on_error(
    mock_requirements,
    mock_execute,
    mock_cursor,
    runner,
    os_agnostic_snapshot,
):
    mock_execute.side_effect = [
        mock_cursor(
            [
                {"name": "exe/s1.sql"},
                {"name": "exe/p1.py"},
                {"name": "exe/s2.sql"},
                {"name": "exe/p2.py"},
                {"name": "exe/s3.sql"},
            ],
            [],
        ),
        mock_cursor([{"1": 1}], []),  # p1.py
        ProgrammingError("Test error"),  # p2.py
        mock_cursor([{"1": 1}], []),  # s1.sql
        ProgrammingError("Error"),  # s2.sql
        mock_cursor([{"3": 3}], []),  # s3.sql
    ]

    result = runner.invoke(["stage", "execute", "exe", "--on-error", "continue"])

    assert result.exit_code == 0
    assert result.output == os_agnostic_snapshot
    assert mock_execute.mock_calls == [
        mock.call("ls @exe", cursor_class=DictCursor),
        _python_call("@exe/p1.py"),
        _python_call("@exe/p2.py"),
        mock.call(f"execute immediate from @exe/s1.sql"),
        mock.call(f"execute immediate from @exe/s2.sql"),
        mock.call(f"execute immediate from @exe/s3.sql"),
    ]


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_execute_empty_stage(mock_execute, mock_cursor, runner):
    mock_execute.return_value = mock_cursor([], [])

    result = runner.invoke(["stage", "execute", "exe"])

    assert result.exit_code == 1
    assert "No files found on stage '@exe'" in result.output


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(
    f"{STAGE_MANAGER}._check_for_requirements_file", return_value=["aaa", "bbb"]
)
def test_execute_python_uses_requirements_as_packages(
    mock_requirements, mock_execute, mock_cursor, runner
):
    mock_execute.return_value = mock_cursor([{"name": "exe/p1.py"}], [])

    result = runner.invoke(["stage", "execute", "exe"])

    assert result.exit_code == 0, result.output
    assert mock_requirements.call_count == 1
    assert mock_execute.mock_calls == [
        mock.call("ls @exe", cursor_class=DictCursor),
        _python_call(
            "@exe/p1.py",
            packages=[*PYTHON_EXECUTION_BASE_PACKAGES, "aaa", "bbb"],
        ),
    ]


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._check_for_requirements_file", return_value=[])
def test_execute_python_uses_a_new_procedure_name_per_file(
    mock_requirements, mock_execute, mock_cursor, runner
):
    mock_execute.return_value = mock_cursor(
        [{"name": "exe/p1.py"}, {"name": "exe/p2.py"}], []
    )

    with mock.patch.object(
        StageManager, "_new_python_procedure_name", side_effect=["proc_1", "proc_2"]
    ):
        result = runner.invoke(["stage", "execute", "exe"])

    assert result.exit_code == 0, result.output
    _, first, second = mock_execute.mock_calls
    assert "CREATE TEMPORARY PROCEDURE proc_1(" in first.args[0]
    assert "CALL proc_1('@exe/p1.py'" in first.args[0]
    assert "CREATE TEMPORARY PROCEDURE proc_2(" in second.args[0]
    assert "CALL proc_2('@exe/p2.py'" in second.args[0]


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_execute_sql_does_not_look_for_requirements(mock_execute, mock_cursor, runner):
    mock_execute.return_value = mock_cursor([{"name": "exe/s1.sql"}], [])

    with mock.patch(
        f"{STAGE_MANAGER}._check_for_requirements_file"
    ) as mock_requirements:
        result = runner.invoke(["stage", "execute", "exe"])

    assert result.exit_code == 0, result.output
    mock_requirements.assert_not_called()


@mock.patch(f"{STAGE_MANAGER}.execute_query")
@mock.patch(f"{STAGE_MANAGER}._check_for_requirements_file", return_value=[])
def test_execute_python_does_not_need_snowpark_client(
    mock_requirements, mock_execute, mock_cursor, runner
):
    """Python files run on the Snowflake side, so the client-side Snowpark package
    must not be imported at all."""
    mock_execute.return_value = mock_cursor([{"name": "exe/p1.py"}], [])

    with mock.patch.dict(
        sys.modules,
        {
            "snowflake.snowpark": None,
            "snowflake.snowpark.session": None,
            "snowflake.snowpark.functions": None,
            "snowflake.snowpark.exceptions": None,
        },
    ):
        result = runner.invoke(["stage", "execute", "exe"])

    assert result.exit_code == 0, result.output
    assert mock_execute.mock_calls[-1] == _python_call("@exe/p1.py")


class TestBuildPythonExecutionQuery:
    @staticmethod
    def _build(file_path, variables, packages, procedure_name=PYTHON_PROCEDURE_NAME):
        return StageManager._build_python_execution_query(  # noqa: SLF001
            file_path, variables, packages, procedure_name
        )

    @staticmethod
    def _decode_variables(query: str) -> dict:
        match = re.search(r"CALL \w+\('[^']*', '([^']*)'\)$", query)
        assert match, query
        return json.loads(base64.b64decode(match.group(1)))

    def test_query_shape(self):
        query = self._build(
            "@db.schema.stage/dir/script.py",
            {"key": "value"},
            ["snowflake-snowpark-python", "snowflake.core", "aaa"],
        )

        assert query.startswith(
            f"CREATE TEMPORARY PROCEDURE {PYTHON_PROCEDURE_NAME}"
            "(file_path VARCHAR, variables VARCHAR)\n"
            "RETURNS VARCHAR\n"
            "LANGUAGE PYTHON\n"
            f"RUNTIME_VERSION = '{PYTHON_EXECUTION_RUNTIME_VERSION}'\n"
            "PACKAGES = ('snowflake-snowpark-python', 'snowflake.core', 'aaa')\n"
            "HANDLER = 'run'\n"
            "EXECUTE AS OWNER\n"
            "AS $$\n"
        )
        assert PYTHON_EXECUTION_HANDLER in query
        encoded_variables = base64.b64encode(b'{"key": "value"}').decode()
        assert query.endswith(
            f"$$;\nCALL {PYTHON_PROCEDURE_NAME}("
            "'@db.schema.stage/dir/script.py', "
            f"'{encoded_variables}')"
        )

    def test_query_is_two_statements_for_the_connector(self):
        # execute_query goes through execute_stream, which splits on `;`: the
        # procedure definition and the call, whatever the variables contain.
        query = self._build("@exe/p1.py", {"k": "v;v"}, ["aaa"])

        statements = [s for s, _ in split_statements(StringIO(query))]

        assert len(statements) == 2
        assert statements[0].startswith("CREATE TEMPORARY PROCEDURE ")
        assert statements[1].startswith(f"CALL {PYTHON_PROCEDURE_NAME}(")

    def test_generated_procedure_names_are_unique_valid_identifiers(self):
        names = {_new_python_procedure_name() for _ in range(100)}

        assert len(names) == 100
        for name in names:
            assert re.fullmatch(
                rf"{PYTHON_EXECUTION_PROCEDURE_NAME_PREFIX}_[0-9a-f]{{16}}", name
            )

    def test_adds_stage_prefix(self):
        query = self._build("exe/p1.py", {}, ["aaa"])

        assert f"CALL {PYTHON_PROCEDURE_NAME}('@exe/p1.py', " in query

    @pytest.mark.parametrize(
        "variables",
        [
            {},
            {"a": "b"},
            {"quote": "it's", "double": 'say "hi"', "slash": "a\\b", "end": "x\\"},
            {"multi": "line1\nline2", "unicode": "zażółć", "semicolon": "a;b"},
            {"injection": "'); DROP TABLE t; --"},
        ],
    )
    def test_variables_survive_sql_literal_escaping(self, variables):
        query = self._build("@exe/p1.py", variables, ["aaa"])

        assert self._decode_variables(query) == variables
        # nothing but base64 characters may reach the SQL literal
        assert "DROP TABLE" not in query.split("CALL", 1)[1]

    def test_file_path_is_escaped_as_string_literal(self):
        query = self._build("@exe/it's.py", {}, ["aaa"])

        assert f"CALL {PYTHON_PROCEDURE_NAME}('@exe/it''s.py', " in query

    def test_package_names_are_escaped_as_string_literals(self):
        query = self._build("@exe/p1.py", {}, ["evil'); DROP TABLE t; --"])

        assert "PACKAGES = ('evil''); DROP TABLE t; --')\n" in query


class TestPythonExecutionHandler:
    """Runs the handler source locally with a fake `SnowflakeFile`."""

    @staticmethod
    def _load_handler(files: dict):
        class _FakeFile:
            def __init__(self, content):
                self._content = content

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self):
                return self._content

        class _FakeSnowflakeFile:
            opened: list = []

            @classmethod
            def open(cls, path, **kwargs):  # noqa: A003
                cls.opened.append((path, kwargs))
                return _FakeFile(files[path])

        fake_files_module = types.ModuleType("snowflake.snowpark.files")
        fake_files_module.SnowflakeFile = _FakeSnowflakeFile  # type: ignore[attr-defined]
        namespace: dict = {}
        with mock.patch.dict(
            sys.modules, {"snowflake.snowpark.files": fake_files_module}
        ):
            exec(PYTHON_EXECUTION_HANDLER, namespace)
        return namespace["run"], _FakeSnowflakeFile

    @staticmethod
    def _encode(variables: dict) -> str:
        return base64.b64encode(json.dumps(variables).encode()).decode()

    def test_executes_script_with_variables_in_environment(self, monkeypatch):
        # restores the variable after the test, whatever the handler does
        monkeypatch.setenv("SNOWCLI_TEST_VAR", "original")
        probe = types.SimpleNamespace(calls=[])
        monkeypatch.setitem(sys.modules, "snowcli_test_probe", probe)
        script = (
            "import os\n"
            "import snowcli_test_probe\n"
            "snowcli_test_probe.calls.append((os.environ['SNOWCLI_TEST_VAR'], __name__))\n"
        )
        run, snowflake_file = self._load_handler({"@exe/p1.py": script})

        return_value = run(
            None, "@exe/p1.py", self._encode({"SNOWCLI_TEST_VAR": 'it\'s "ok"'})
        )

        assert return_value == "OK"
        assert probe.calls == [('it\'s "ok"', "__main__")]
        assert snowflake_file.opened == [("@exe/p1.py", {"require_scoped_url": False})]

    def test_script_sees_os_and_json_without_importing_them(self, monkeypatch):
        # The previous implementation executed the script in a namespace that
        # already had `os` and `json`, so scripts reading `-D` variables from
        # `os.environ` never needed to import them.
        monkeypatch.delenv("SNOWCLI_TEST_VAR", raising=False)
        probe = types.SimpleNamespace(calls=[])
        monkeypatch.setitem(sys.modules, "snowcli_test_probe", probe)
        script = (
            "import snowcli_test_probe\n"
            "snowcli_test_probe.calls.append(\n"
            "    json.dumps({'value': os.environ['SNOWCLI_TEST_VAR']})\n"
            ")\n"
        )
        run, _ = self._load_handler({"@exe/p1.py": script})

        run(None, "@exe/p1.py", self._encode({"SNOWCLI_TEST_VAR": "x"}))

        assert probe.calls == ['{"value": "x"}']

    def test_script_functions_see_top_level_imports_and_each_other(self):
        script = (
            "import sys\n"
            "def helper():\n"
            "    return 'ok'\n"
            "def main():\n"
            "    sys.modules['snowcli_test_result'] = helper()\n"
            "main()\n"
        )
        run, _ = self._load_handler({"@exe/p1.py": script})

        run(None, "@exe/p1.py", self._encode({}))

        assert sys.modules.pop("snowcli_test_result") == "ok"

    def test_script_error_propagates(self):
        run, _ = self._load_handler({"@exe/p1.py": "raise ValueError('boom')\n"})

        with pytest.raises(ValueError, match="boom"):
            run(None, "@exe/p1.py", self._encode({}))

    def test_script_syntax_error_mentions_the_stage_file(self):
        run, _ = self._load_handler({"@exe/p1.py": "def broken(:\n"})

        with pytest.raises(SyntaxError) as excinfo:
            run(None, "@exe/p1.py", self._encode({}))

        assert excinfo.value.filename == "@exe/p1.py"


def test_python_execution_packages_are_deduplicated():
    sm = StageManager()
    with mock.patch.object(
        sm,
        "_check_for_requirements_file",
        return_value=["snowflake.core", "aaa", "aaa", "bbb"],
    ):
        packages = sm._python_execution_packages(  # noqa: SLF001
            StagePath.from_stage_str("@exe/")
        )

    assert packages == [*PYTHON_EXECUTION_BASE_PACKAGES, "aaa", "bbb"]


@mock.patch("snowflake.connector.connect")
@pytest.mark.parametrize(
    "command, parameters",
    [
        ("list", []),
        ("list", ["--like", "PATTERN"]),
        ("describe", ["NAME"]),
        ("drop", ["NAME"]),
    ],
)
def test_command_aliases(mock_connector, runner, mock_ctx, command, parameters):
    ctx = mock_ctx()
    mock_connector.return_value = ctx

    result = runner.invoke(["object", command, "stage", *parameters])
    assert result.exit_code == 0, result.output
    result = runner.invoke(["stage", command, *parameters], catch_exceptions=False)
    assert result.exit_code == 0, result.output

    queries = ctx.get_queries()
    assert queries[0] == queries[1]


@pytest.mark.parametrize(
    "files, selected, packages",
    [
        ([], None, []),
        (["my_stage/dir/parallel/requirements.txt"], None, []),
        (
            ["my_stage/dir/files/requirements.txt"],
            "@db.schema.my_stage/dir/files/requirements.txt",
            ["aaa", "bbb"],
        ),
        (
            [
                "my_stage/requirements.txt",
                "my_stage/dir/requirements.txt",
                "my_stage/dir/files/requirements.txt",
            ],
            "@db.schema.my_stage/dir/files/requirements.txt",
            ["aaa", "bbb"],
        ),
        (
            ["my_stage/requirements.txt"],
            "@db.schema.my_stage/requirements.txt",
            ["aaa", "bbb"],
        ),
    ],
)
@pytest.mark.parametrize(
    "input_path", ["@db.schema.my_stage/dir/files", "@db.schema.my_stage/dir/files/"]
)
def test_stage_manager_check_for_requirements_file(
    files, selected, packages, input_path
):
    class _MockGetter:
        def __init__(self):
            self.download_file = None

        def __call__(self, file_on_stage, target_dir):
            self.download_file = file_on_stage
            (target_dir / "requirements.txt").write_text("\n".join(packages))

    get_mock = _MockGetter()
    sm = StageManager()
    with mock.patch.object(
        sm, "_get_files_list_from_stage", lambda parts, pattern: files
    ):
        with mock.patch.object(StageManager, "get", get_mock) as get_mock:
            result = sm._check_for_requirements_file(  # noqa: SLF001
                stage_path=StagePath.from_stage_str(input_path)
            )

    assert result == packages

    assert get_mock.download_file == selected


class RecursiveUploadTester:
    def __init__(self, source_dir: str, temp_directory: Optional[Path] = None):
        self.calls: list[dict] = []
        self.source_dir = Path(source_dir)
        self.temp_directory = temp_directory

    def prepare(self, structure: dict):
        def create_structure(root: Path, dir_def: dict):
            for name, content in dir_def.items():
                if isinstance(content, dict):
                    (root / name).mkdir()
                    create_structure(root / name, content)
                else:
                    (root / name).write_text(content)

        create_structure(self.source_dir, structure)

    def execute(self, local_path):
        calls = self.calls

        class MockPut(MagicMock):
            def __call__(self, *args, **kwargs):
                if kwargs:
                    calls.append(
                        {
                            "local_path": kwargs["local_path"],
                            "stage_path": kwargs["stage_path"],
                        }
                    )
                return super().__call__(*args, **kwargs)

        class MockTemporaryDirectory(TemporaryDirectory):
            current_name: str

            def __enter__(self):
                MockTemporaryDirectory.current_name = self.name
                return super().__enter__()

        with mock.patch(
            f"{STAGE_MANAGER}.put", new_callable=MockPut
        ), mock.patch.object(
            StageManager, "connection", new=property(lambda self: MagicMock())
        ):
            with mock.patch(
                "snowflake.cli._plugins.stage.manager.TemporaryDirectory",
                MockTemporaryDirectory,
            ):
                if self.temp_directory is not None:
                    MockTemporaryDirectory.current_name = self.temp_directory.name
                # Force a single upload worker so PUTs are recorded in a
                # deterministic order (assertions below are order-insensitive
                # regardless, but this keeps the mock bookkeeping simple).
                with mock.patch.dict(os.environ, {STAGE_UPLOAD_WORKERS_ENV_VAR: "1"}):
                    generator = StageManager().put_recursive(
                        Path(local_path),
                        "stageName",
                        temp_directory=self.temp_directory,
                    )
                    list(generator)

        return Path(MockTemporaryDirectory.current_name)


def _uploaded_destinations(tester: RecursiveUploadTester) -> list:
    """Stage destinations of the PUTs the tester recorded, order-insensitive.

    ``put_recursive`` uploads each directory through an isolated view, so a
    recorded ``local_path`` is an opaque temp dir; the ``stage_path``
    (destination) is the meaningful, deterministic output. One PUT is issued
    per directory that directly contains files.
    """
    return sorted((call["stage_path"] for call in tester.calls), key=str)


def _expected_destinations(*stage_strs: str) -> list:
    return sorted((StagePath.from_stage_str(s) for s in stage_strs), key=str)


NESTED_STRUCTURE = {
    "dir1": {
        "file1.py": "content1",
        "file1.txt": "content2",
        "dir12": {
            "file121.py": "content3",
            "file122.md": "content4",
        },
    },
    "dir2": {
        "file21": "content3",
        "dir21": {
            "dir211": {
                "dir2111": {
                    "file21111.py": "content4",
                },
            }
        },
    },
    "dir3": {
        "file31": "content5",
        "dir31": {},
        "dir32": {
            "file321": "content6",
        },
    },
    "file4.foo": "content7",
}


@pytest.mark.parametrize("pattern", ["", "**/*", "**"])
def test_recursive_upload(temporary_directory, pattern):
    tester = RecursiveUploadTester(temporary_directory)
    tester.prepare(structure=NESTED_STRUCTURE)
    tester.execute(local_path=temporary_directory + "/" + pattern)

    # One PUT per directory that directly contains files (order-insensitive:
    # the uploads run concurrently).
    assert _uploaded_destinations(tester) == _expected_destinations(
        "@stageName",
        "@stageName/dir1",
        "@stageName/dir1/dir12",
        "@stageName/dir2",
        "@stageName/dir2/dir21/dir211/dir2111",
        "@stageName/dir3",
        "@stageName/dir3/dir32",
    )


def _collect_recursive_uploads(root: Path, *, parallel: bool):
    """Drive put_recursive with the network PUT stubbed.

    Returns (uploaded_set, put_count) where uploaded_set is the set of
    (source, target) pairs the generator yields. The PUT itself is faked to
    report the files in the directory it was handed, so this captures exactly
    what put_recursive uploads and where. ``parallel`` selects the upload
    budget (a fan-out of several workers vs. a single worker).
    """

    def fake_put(*args, **kwargs):
        local_path = Path(kwargs["local_path"])
        files = sorted(p.name for p in local_path.iterdir() if p.is_file())
        cursor = MagicMock()
        cursor.fetchall.return_value = [
            {"source": name, "target": name} for name in files
        ]
        return cursor

    put_mock = MagicMock(side_effect=fake_put)
    sm = StageManager()
    budget = "16" if parallel else "1"
    with mock.patch.object(StageManager, "put", new=put_mock), mock.patch.object(
        StageManager, "connection", new=property(lambda self: MagicMock())
    ), mock.patch.dict(os.environ, {STAGE_UPLOAD_WORKERS_ENV_VAR: budget}):
        gen = sm.put_recursive(
            local_path=root,
            stage_path="@stageName",
            temp_directory=root,
        )
        uploaded = {(str(item["source"]), str(item["target"])) for item in gen}
    return uploaded, put_mock.call_count


def test_put_recursive_output_is_worker_count_invariant(temporary_directory):
    """put_recursive must yield the exact same {source -> target} set, and the
    same number of PUTs (one per file-bearing directory), whether it fans out
    across many workers or uploads one directory at a time. Only scheduling
    differs."""
    import shutil

    src = Path(temporary_directory) / "src"
    src.mkdir()
    RecursiveUploadTester(str(src)).prepare(structure=NESTED_STRUCTURE)

    seq_root = Path(temporary_directory) / "seq"
    par_root = Path(temporary_directory) / "par"
    shutil.copytree(src, seq_root)
    shutil.copytree(src, par_root)

    seq_uploads, seq_puts = _collect_recursive_uploads(seq_root, parallel=False)
    par_uploads, par_puts = _collect_recursive_uploads(par_root, parallel=True)

    assert par_uploads == seq_uploads
    assert par_puts == seq_puts
    # Sanity: every leaf file in the fixture is accounted for, and there is one
    # PUT per file-bearing directory (batching preserved, not one PUT per file).
    expected_files = sum(1 for p in src.rglob("*") if p.is_file())
    assert len(seq_uploads) == expected_files
    assert seq_puts < expected_files  # dirs with >1 file are batched


def test_put_recursive_parallel_over_budget_stays_within_budget(temporary_directory):
    """The worker budget is a hard cap on total upload threads.

    When ``parallel`` exceeds the budget, put_recursive must clamp the per-PUT
    connector ``PARALLEL`` so ``dir_workers * parallel <= budget`` still holds.
    Regression: previously ``parallel > budget`` floored the fan-out to 1 but
    still passed the un-clamped ``parallel`` to each PUT, so the connector spawned
    ``parallel`` threads per directory and blew past the budget.
    """
    from snowflake.cli._plugins.stage import manager as stage_manager

    src = Path(temporary_directory) / "src"
    src.mkdir()
    RecursiveUploadTester(str(src)).prepare(structure=NESTED_STRUCTURE)

    budget = 4
    requested_parallel = 16  # deliberately larger than the budget

    put_mock = MagicMock(
        side_effect=lambda *a, **k: MagicMock(fetchall=MagicMock(return_value=[]))
    )
    captured_max_workers: list = []
    real_executor = stage_manager.ThreadPoolExecutor

    def recording_executor(*args, **kwargs):
        captured_max_workers.append(kwargs.get("max_workers"))
        return real_executor(*args, **kwargs)

    with mock.patch.object(StageManager, "put", new=put_mock), mock.patch.object(
        StageManager, "connection", new=property(lambda self: MagicMock())
    ), mock.patch.object(
        stage_manager, "ThreadPoolExecutor", side_effect=recording_executor
    ), mock.patch.dict(
        os.environ, {STAGE_UPLOAD_WORKERS_ENV_VAR: str(budget)}
    ):
        list(
            StageManager().put_recursive(
                local_path=src,
                stage_path="@stageName",
                parallel=requested_parallel,
                temp_directory=src,
            )
        )

    # Each PUT is told to use at most `budget` connector threads (clamped down
    # from the requested 16), and the fan-out is sized so the product cannot
    # exceed the budget.
    put_parallels = [call.kwargs["parallel"] for call in put_mock.call_args_list]
    assert put_parallels, "expected at least one PUT"
    assert max(put_parallels) == budget
    assert len(captured_max_workers) == 1
    dir_workers = captured_max_workers[0]
    assert dir_workers * max(put_parallels) <= budget


def test_recursive_upload_with_empty_dir(temporary_directory):
    structure = {}

    tester = RecursiveUploadTester(temporary_directory)
    tester.prepare(structure=structure)
    _ = tester.execute(local_path=temporary_directory)

    assert tester.calls == []


def test_put_recursive_opens_connection_on_calling_thread_before_workers(
    temporary_directory,
):
    """put_recursive must open the session on the calling thread before any
    worker PUT. connect() reads Click's thread-local context, which workers
    do not have (SNOW-4462463)."""
    src = Path(temporary_directory) / "src"
    src.mkdir()
    (src / "a.txt").write_text("a")
    (src / "sub").mkdir()
    (src / "sub" / "b.txt").write_text("b")

    caller = threading.get_ident()
    events: list[tuple[str, int]] = []

    def tracking_connection(_self):
        events.append(("connect", threading.get_ident()))
        return MagicMock()

    def fake_put(*args, **kwargs):
        events.append(("put", threading.get_ident()))
        cursor = MagicMock()
        cursor.fetchall.return_value = []
        return cursor

    with mock.patch.object(
        StageManager, "connection", new=property(tracking_connection)
    ), mock.patch.object(StageManager, "put", new=fake_put):
        list(
            StageManager().put_recursive(
                local_path=src,
                stage_path="@stageName",
                temp_directory=src,
            )
        )

    assert events, "expected a connection open and at least one PUT"
    assert events[0] == ("connect", caller)
    assert all(kind == "put" for kind, _thread in events[1:])


def test_put_recursive_does_not_open_connection_when_there_are_no_files(
    temporary_directory,
):
    src = Path(temporary_directory) / "src"
    src.mkdir()
    (src / "empty").mkdir()

    events: list[str] = []

    def tracking_connection(_self):
        events.append("connect")
        return MagicMock()

    def fake_put(*args, **kwargs):
        events.append("put")
        cursor = MagicMock()
        cursor.fetchall.return_value = []
        return cursor

    with mock.patch.object(
        StageManager, "connection", new=property(tracking_connection)
    ), mock.patch.object(StageManager, "put", new=fake_put):
        list(
            StageManager().put_recursive(
                local_path=src,
                stage_path="@stageName",
                temp_directory=src,
            )
        )

    assert events == []


def test_recursive_upload_glob_file_pattern(temporary_directory):
    tester = RecursiveUploadTester(temporary_directory)
    tester.prepare(structure=NESTED_STRUCTURE)
    tester.execute(local_path=f"{temporary_directory}/**/*.py")

    # Only directories that contain a matching .py file are uploaded.
    assert _uploaded_destinations(tester) == _expected_destinations(
        "@stageName/dir1",
        "@stageName/dir1/dir12",
        "@stageName/dir2/dir21/dir211/dir2111",
    )


def test_recursive_upload_no_recursive_glob_pattern(temporary_directory):
    tester = RecursiveUploadTester(temporary_directory)
    tester.prepare(structure=NESTED_STRUCTURE)
    tester.execute(local_path=f"{temporary_directory}/*.foo")

    # Only the root file4.foo matches, so only the root directory is uploaded.
    assert _uploaded_destinations(tester) == _expected_destinations("@stageName")


NESTED_UNBALANCED_STRUCTURE = {
    "dir1": {
        "dir2": {
            "file2.py": "content2",
        },
        "dir3": {
            "dir4": {
                "dir5": {
                    "file5.py": "content5",
                }
            },
        },
    },
}


def test_recursive_unbalanced_tree(temporary_directory):
    """
    SNOW-1966187 - with certain directory structure we were deleting nodes
    before they were processed. This was mostly visible when there was a
    shallow branch and deep branch starting from the same directory.
    """
    tester = RecursiveUploadTester(temporary_directory)
    tester.prepare(structure=NESTED_UNBALANCED_STRUCTURE)
    tester.execute(local_path=temporary_directory + "/")


def test_recursive_upload_with_provided_temp_directory():
    with (
        TemporaryDirectory("src") as source_directory,
        TemporaryDirectory("temp") as temp_directory,
    ):
        temp_directory_path = Path(temp_directory)
        tester = RecursiveUploadTester(
            source_directory, temp_directory=temp_directory_path
        )
        tester.prepare(structure=NESTED_STRUCTURE)
        StageManager().copy_to_tmp_dir(Path(source_directory), temp_directory_path)
        tester.execute(local_path=source_directory)


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_create_enable_directory(mock_execute, runner, mock_cursor):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(["stage", "create", "stageName", "--enable-directory"])
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        "create stage if not exists IDENTIFIER('stageName') encryption = (type = 'SNOWFLAKE_FULL') directory = (enable = true)"
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_create_with_encryption_and_directory_options(
    mock_execute, runner, mock_cursor
):
    mock_execute.return_value = mock_cursor(["row"], [])
    result = runner.invoke(
        [
            "stage",
            "create",
            "stageName",
            "--encryption",
            "SNOWFLAKE_SSE",
            "--enable-directory",
        ]
    )
    assert result.exit_code == 0, result.output
    mock_execute.assert_called_once_with(
        "create stage if not exists IDENTIFIER('stageName') encryption = (type = 'SNOWFLAKE_SSE') directory = (enable = true)"
    )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_put_with_square_brackets_in_directory_name(mock_execute, mock_cursor):
    """Test that directory paths with square brackets are glob-escaped before upload."""
    mock_execute.return_value = mock_cursor([("old_role",)], [])
    with TemporaryDirectory() as tmp_dir:
        bracket_dir = Path(tmp_dir) / "campaigns" / "[id]"
        bracket_dir.mkdir(parents=True)
        (bracket_dir / "test.txt").write_text("test content")

        sm = StageManager()
        sm.put(bracket_dir, "stageName")

        expected_path = glob.escape(str(bracket_dir)) + "/*"
        mock_execute.assert_called_with(
            f"put file://{expected_path} @stageName auto_compress=false parallel=4 overwrite=False",
            cursor_class=SnowflakeCursor,
        )


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_put_recursive_with_square_brackets(
    mock_execute, mock_cursor, temporary_directory
):
    """Test that recursive upload correctly handles directories with square brackets."""
    structure = {
        "app": {
            "campaigns": {
                "[id]": {
                    "template.html": "content1",
                    "config.json": "content2",
                },
                "[slug]": {
                    "data.txt": "content3",
                },
            }
        }
    }

    tester = RecursiveUploadTester(temporary_directory)
    tester.prepare(structure=structure)
    tester.execute(local_path=temporary_directory)

    # Each bracketed directory is uploaded to its bracketed stage destination.
    # (The isolated per-directory view means brackets never reach a PUT glob.)
    destinations = {str(call["stage_path"]) for call in tester.calls}
    assert any("[id]" in d for d in destinations)
    assert any("[slug]" in d for d in destinations)
    assert len(tester.calls) == 2


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_put_preserves_user_glob_patterns_with_wildcard(
    mock_execute, mock_cursor
):
    """Test that user-provided glob patterns containing wildcards are passed through unchanged."""
    mock_execute.return_value = mock_cursor([("old_role",)], [])
    with TemporaryDirectory() as tmp_dir:
        tmp_path = Path(tmp_dir)
        (tmp_path / "file1.py").write_text("test")
        (tmp_path / "file2.py").write_text("test")
        (tmp_path / "file3.txt").write_text("test")

        sm = StageManager()
        sm.put(str(tmp_path) + "/*.py", "stageName")

        call_args = mock_execute.call_args[0][0]
        assert "*.py" in call_args, f"Expected *.py in call, got: {call_args}"
        assert "file://" in call_args


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_stage_put_with_square_brackets_and_trailing_slash(mock_execute, mock_cursor):
    """Test that a directory with square brackets and a trailing slash is correctly escaped."""
    mock_execute.return_value = mock_cursor([("old_role",)], [])
    with TemporaryDirectory() as tmp_dir:
        bracket_dir = Path(tmp_dir) / "campaigns" / "[id]"
        bracket_dir.mkdir(parents=True)
        (bracket_dir / "test.txt").write_text("content")

        sm = StageManager()
        sm.put(str(bracket_dir) + "/", "stageName")

        expected_path = glob.escape(str(bracket_dir)) + "/*"
        call_args = mock_execute.call_args[0][0]
        assert "//*" not in call_args, f"Double slash found in: {call_args}"
        assert call_args == (
            f"put file://{expected_path} @stageName auto_compress=false parallel=4 overwrite=False"
        )


@pytest.mark.parametrize(
    "stage_path, traversal_filename",
    [
        ("@mystage", "mystage/../../../../other_directory/file.txt"),
        ("@exe", "exe/../../other_directory/file.txt"),
        ("@~", "a/../../../other_directory/file.txt"),
        (
            "@repo/branches/main/",
            "repo/branches/main/../../../../other_directory/file.txt",
        ),
        (
            "snow://project/MY_DB.MY_SCHEMA.MY_PROJECT/deployments/v1/",
            "deployments/v1/../../../other_directory/file.txt",
        ),
    ],
)
@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_get_recursive_rejects_path_traversal(
    mock_execute,
    mock_cursor,
    temporary_directory,
    stage_path,
    traversal_filename,
):
    mock_execute.return_value = mock_cursor(
        [{"name": traversal_filename}],
        [],
    )

    with pytest.raises(
        CliError, match="Refusing to write outside the destination directory"
    ):
        StageManager().get_recursive(stage_path, Path(temporary_directory))


@mock.patch(f"{STAGE_MANAGER}.execute_query")
def test_get_recursive_allows_valid_nested_path(
    mock_execute,
    mock_cursor,
    temporary_directory,
):
    mock_execute.return_value = mock_cursor(
        [{"name": "mystage/sub/dir/file.txt"}],
        [],
    )

    # Valid nested path — must not raise
    StageManager().get_recursive("@mystage", Path(temporary_directory))
    mock_execute.assert_called()


def test_check_for_path_traversal_rejects_sibling_prefix(temporary_directory):
    """Component-wise check: dest=.../foo must reject .../foobar (string prefix, not path prefix)."""
    dest = Path(temporary_directory) / "foo"
    sibling = Path(temporary_directory) / "foobar"

    with pytest.raises(
        CliError, match="Refusing to write outside the destination directory"
    ):
        StageManager._check_for_path_traversal(dest.resolve(), sibling)  # noqa: SLF001


class TestQuoteStageName:
    INJECTION_PAYLOAD = "'@pkg.stage'; GRANT ROLE ACCOUNTADMIN TO USER alice; --'"

    def test_injection_payload_is_sanitized_to_safe_literal(self):
        result = StageManager.quote_stage_name(self.INJECTION_PAYLOAD)
        # quote_stage_name prepends @ via get_standard_stage_prefix, then wraps
        # with to_string_literal because the name contains special characters.
        assert result == to_string_literal("@" + self.INJECTION_PAYLOAD)

    def test_well_formed_single_quoted_name_passes_through(self):
        # A real Snowflake string literal has no unescaped inner single quotes.
        valid = "'@my_stage'"
        assert StageManager.quote_stage_name(valid) == valid

    def test_name_with_doubled_inner_quotes_passes_through(self):
        """A stage name with only doubled inner quotes is a valid literal."""
        doubled = "'stage''name'"
        assert StageManager.quote_stage_name(doubled) == doubled


class TestParsePythonVariables:
    _parse = staticmethod(StageManager._parse_python_variables)  # noqa: SLF001

    @staticmethod
    def _var(key: str, value: str):
        from snowflake.cli.api.commands.common import Variable

        return Variable(key=key, value=value)

    def test_plain_string_passes_through_unchanged(self):
        assert self._parse([self._var("x", "hello")]) == {"x": "hello"}

    def test_valid_single_quoted_literal_is_unwrapped(self):
        assert self._parse([self._var("x", "'world'")]) == {"x": "world"}

    def test_empty_single_quoted_literal_is_unwrapped(self):
        assert self._parse([self._var("x", "''")]) == {"x": ""}

    def test_valid_double_quoted_literal_is_unwrapped(self):
        assert self._parse([self._var("x", '"identifier"')]) == {"x": "identifier"}

    def test_injection_payload_is_not_unwrapped(self):
        payload = "'value'; DROP TABLE t;--'"
        expected = {"x": payload}
        # The outer quotes must NOT be stripped; the full payload is preserved.
        assert self._parse([self._var("x", payload)]) == expected

    def test_multiple_variables_are_all_parsed(self):
        variables = [
            self._var("a", "raw"),
            self._var("b", "'quoted'"),
            self._var("c", '"dq"'),
        ]
        assert self._parse(variables) == {"a": "raw", "b": "quoted", "c": "dq"}

    def test_double_quoted_injection_payload_is_not_unwrapped(self):
        payload = '"val"; DROP TABLE t;--"'
        assert self._parse([self._var("x", payload)]) == {"x": payload}


class TestStageUploadWorkers:
    """Resolution of the recursive-upload concurrency budget."""

    def test_defaults_when_unset(self, monkeypatch):
        monkeypatch.delenv(STAGE_UPLOAD_WORKERS_ENV_VAR, raising=False)
        # Literal on purpose: bumping DEFAULT_UPLOAD_WORKERS should be caught
        # here as a deliberate change rather than pass silently.
        assert _resolve_upload_workers() == 32

    def test_empty_env_uses_default(self, monkeypatch):
        # An empty value is treated as unset by the config system.
        monkeypatch.setenv(STAGE_UPLOAD_WORKERS_ENV_VAR, "")
        assert _resolve_upload_workers() == 32

    @pytest.mark.parametrize("raw, expected", [("1", 1), ("8", 8), ("32", 32)])
    def test_valid_env_override(self, monkeypatch, raw, expected):
        monkeypatch.setenv(STAGE_UPLOAD_WORKERS_ENV_VAR, raw)
        assert _resolve_upload_workers() == expected

    @pytest.mark.parametrize("raw", ["0", "-1", "-100"])
    def test_rejects_non_positive_env(self, monkeypatch, raw):
        monkeypatch.setenv(STAGE_UPLOAD_WORKERS_ENV_VAR, raw)
        with pytest.raises(CliError, match="must be a positive integer"):
            _resolve_upload_workers()

    @pytest.mark.parametrize("raw", ["abc", "3.5", "10x", " "])
    def test_rejects_non_integer_env(self, monkeypatch, raw):
        monkeypatch.setenv(STAGE_UPLOAD_WORKERS_ENV_VAR, raw)
        with pytest.raises(CliError, match="expected a positive integer"):
            _resolve_upload_workers()
