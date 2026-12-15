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

import base64
import fnmatch
import glob
import json
import logging
import os
import re
import shutil
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager, nullcontext
from contextvars import copy_context
from dataclasses import dataclass
from enum import Enum
from os import path
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import Dict, Generator, List, Optional, Union

from click import UsageError
from snowflake.cli._plugins.snowpark.package_utils import parse_requirements
from snowflake.cli.api.cli_global_context import get_cli_context
from snowflake.cli.api.commands.common import (
    OnErrorType,
    Variable,
)
from snowflake.cli.api.config import get_config_value
from snowflake.cli.api.console import cli_console
from snowflake.cli.api.errno import (
    DOES_NOT_EXIST_OR_CANNOT_BE_PERFORMED,
    INSUFFICIENT_PRIVILEGES,
)
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.identifiers import FQN
from snowflake.cli.api.project.util import (
    VALID_IDENTIFIER_REGEX,
    identifier_to_show_like_pattern,
    is_valid_quoted_identifier,
    is_valid_string_literal,
    to_identifier,
    to_string_literal,
    unquote_identifier,
)
from snowflake.cli.api.sanitizers import sanitize_for_terminal
from snowflake.cli.api.secure_path import SecurePath
from snowflake.cli.api.sql_execution import SqlExecutionMixin
from snowflake.cli.api.stage_path import StagePath
from snowflake.cli.api.utils.cursor import find_first_row
from snowflake.cli.api.utils.path_utils import path_resolver, resolve_without_follow
from snowflake.connector import DictCursor, ProgrammingError
from snowflake.connector.cursor import SnowflakeCursor

log = logging.getLogger(__name__)


# Total upload-concurrency budget for recursive stage uploads. Wall-clock is
# dominated by per-PUT round-trip latency (GS query + cloud-storage handshake),
# not payload size, so overlapping PUTs is the main lever. The budget is split
# between the directory fan-out and each PUT's connector PARALLEL (see
# put_recursive), so it also bounds total concurrency for callers that pass a
# parallel value such as `snow stage copy --parallel`.
DEFAULT_UPLOAD_WORKERS = 32

# The budget is the ``cli.stage_upload_workers`` config value, i.e. the
# SNOWFLAKE_CLI_STAGE_UPLOAD_WORKERS env var first, then config.toml.
STAGE_UPLOAD_WORKERS_CONFIG_PATH = ("cli",)
STAGE_UPLOAD_WORKERS_CONFIG_KEY = "stage_upload_workers"
STAGE_UPLOAD_WORKERS_ENV_VAR = "SNOWFLAKE_CLI_STAGE_UPLOAD_WORKERS"


def _resolve_upload_workers() -> int:
    """Resolve the total upload-concurrency budget for recursive uploads.

    Read from the ``cli.stage_upload_workers`` config value
    (``SNOWFLAKE_CLI_STAGE_UPLOAD_WORKERS`` env var first, then ``config.toml``),
    falling back to :data:`DEFAULT_UPLOAD_WORKERS`. An invalid value (non-integer
    or less than 1) is rejected rather than silently ignored, so a typo surfaces.
    """
    raw = get_config_value(
        *STAGE_UPLOAD_WORKERS_CONFIG_PATH,
        key=STAGE_UPLOAD_WORKERS_CONFIG_KEY,
        default=None,
    )
    if raw is None:
        return DEFAULT_UPLOAD_WORKERS
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise CliError(
            f"Invalid {STAGE_UPLOAD_WORKERS_ENV_VAR}={raw!r}: "
            "expected a positive integer."
        ) from None
    if value < 1:
        raise CliError(
            f"Invalid {STAGE_UPLOAD_WORKERS_ENV_VAR}={value}: "
            "must be a positive integer (>= 1)."
        )
    return value


def _split_worker_budget(parallel: int) -> tuple[int, int]:
    """Return ``(connector PARALLEL, directory fan-out)`` inside the upload budget.

    ``parallel`` is clamped into ``[1, budget]`` and the fan-out is
    ``budget // parallel``, so the product stays within
    :func:`_resolve_upload_workers`. Clamping comes first: a requested
    ``parallel`` above the budget must not keep that thread count while the
    fan-out drops to 1.
    """
    budget = _resolve_upload_workers()
    clamped = min(budget, max(parallel, 1))
    return clamped, max(1, budget // clamped)


def _direct_child_pattern(relative_dir: PurePosixPath) -> str:
    """Match files directly in ``relative_dir``, not files in a subdirectory.

    The match is anchored at the end and allows a prefix, because Snowflake
    applies PATTERN to the stage path with an internal prefix in front of the
    user path (behavior change 209969, postponed).
    """
    escaped = re.escape(relative_dir.as_posix())
    return f"(?:^|.*/){escaped}/[^/]+$"


def _root_filename_pattern(names: set[str]) -> str:
    alternation = "|".join(re.escape(name) for name in sorted(names))
    return f"(?:^|.*/)(?:{alternation})$"


def _has_nested_files(
    parent: PurePosixPath, relative_paths: list[PurePosixPath]
) -> bool:
    for relative in relative_paths:
        try:
            remainder = relative.relative_to(parent)
        except ValueError:
            continue
        if len(remainder.parts) > 1:
            return True
    return False


def _root_basename_collides(relative_paths: list[PurePosixPath]) -> bool:
    root_names = {path.name for path in relative_paths if len(path.parts) == 1}
    nested_names = {path.name for path in relative_paths if len(path.parts) > 1}
    return bool(root_names & nested_names)


def _pattern_selects_nested_file(
    pattern: str, parent: PurePosixPath, relative_paths: list[PurePosixPath]
) -> bool:
    """True when ``pattern`` matches a file that is not a direct child of ``parent``."""
    compiled = re.compile(pattern)
    for relative in relative_paths:
        if relative.parent == parent:
            continue
        if compiled.fullmatch(relative.as_posix()):
            return True
    return False


@dataclass
class _RecursiveGet:
    stage_path: StagePath
    local_dir: Path
    pattern: str | None


def _directory_stage_path(file_path: StagePath) -> StagePath:
    """Directory that contains ``file_path``, with a trailing slash."""
    parent = file_path.parent
    return StagePath(
        stage_name=parent.stage,
        path=None if parent.is_root() else parent.path,
        git_ref=parent.git_ref,
        trailing_slash=True,
        is_snow_prefixed=parent.is_vstage(),
    )


def _one_file_gets(members: list[StagePath], local_dir: Path) -> list[_RecursiveGet]:
    return [
        _RecursiveGet(stage_path=member, local_dir=local_dir, pattern=None)
        for member in members
    ]


UNQUOTED_FILE_URI_REGEX = r"[\w/*?\-.=&{}$#[\]\"\\!@%^+:]+"
AT_PREFIX = "@"
USER_STAGE_PREFIX = "@~"
SNOW_PREFIX = "snow://"

EXECUTE_SUPPORTED_FILES_FORMATS = (
    ".sql",
    ".py",
)  # tuple to preserve order but it's a set

# Python files are executed server-side by a temporary stored procedure with
# owner's rights (`CREATE TEMPORARY PROCEDURE <name> ...; CALL <name>(...)`), so
# no client-side Snowpark session is needed and the local Python version does
# not matter. The handler is inlined, so nothing is uploaded to a stage.
PYTHON_EXECUTION_RUNTIME_VERSION = "3.11"
PYTHON_EXECUTION_BASE_PACKAGES = ("snowflake-snowpark-python", "snowflake.core")
# A random suffix is appended to the name, so concurrent executions never collide.
PYTHON_EXECUTION_PROCEDURE_NAME_PREFIX = "snowflake_cli_execute_python_file"
# Variables are passed base64-encoded: a JSON payload inside a single-quoted SQL
# literal would be corrupted by Snowflake's backslash escape handling.
PYTHON_EXECUTION_HANDLER = """\
import base64
import json
import os

from snowflake.snowpark.files import SnowflakeFile


def run(session, file_path, variables):
    with SnowflakeFile.open(file_path, require_scoped_url=False) as f:
        file_content = f.read()
    os.environ.update(json.loads(base64.b64decode(variables)))
    # `os` and `json` are pre-defined for the script: the previous implementation
    # ran the script in the same namespace as these names, so scripts that read
    # `-D` variables via `os.environ` without importing `os` kept working.
    script_globals = {"__name__": "__main__", "os": os, "json": json}
    exec(compile(file_content, file_path, "exec"), script_globals)
    return "OK"
"""

# Replace magic numbers with constants
OMIT_FIRST = slice(1, None)
STAGE_PATH_REGEX = rf"(?P<prefix>(@|{re.escape('snow://')}))?(?:(?P<first_qualifier>{VALID_IDENTIFIER_REGEX})\.)?(?:(?P<second_qualifier>{VALID_IDENTIFIER_REGEX})\.)?(?P<name>{VALID_IDENTIFIER_REGEX})/?(?P<directory>([^/]*/?)*)?"

# Define supported VSTAGE resource types
VSTAGE_RESOURCE_TYPE_REGEX = r"[a-zA-Z0-9\-]+"
VSTAGE_PATH_REGEX = (
    rf"(?P<prefix>{re.escape(SNOW_PREFIX)})"
    rf"(?P<resource_type>{VSTAGE_RESOURCE_TYPE_REGEX})/"
    rf"(?:(?P<first_qualifier>{VALID_IDENTIFIER_REGEX})\.)?"
    rf"(?:(?P<second_qualifier>{VALID_IDENTIFIER_REGEX})\.)?"
    rf"(?P<name>{VALID_IDENTIFIER_REGEX})/?"
    rf"(?P<directory>([^/]*/?)*)?"
)


class InternalStageEncryptionType(Enum):
    SNOWFLAKE_FULL = "SNOWFLAKE_FULL"
    SNOWFLAKE_SSE = "SNOWFLAKE_SSE"


@dataclass
class StagePathParts:
    directory: str
    stage: str
    stage_name: str
    is_directory: bool
    is_vstage: bool = False

    @classmethod
    def get_directory(cls, stage_path: str) -> str:
        return "/".join(Path(stage_path).parts[OMIT_FIRST])

    @property
    def path(self) -> str:
        raise NotImplementedError

    @property
    def full_path(self) -> str:
        raise NotImplementedError

    @property
    def schema(self) -> str | None:
        raise NotImplementedError

    def add_stage_prefix(self, file_path: str) -> str:
        raise NotImplementedError

    def get_full_stage_path(self, path: str):
        if prefix := FQN.from_stage_path(self.stage).prefix:
            return prefix + "." + path
        return path

    def get_standard_stage_path(self) -> str:
        path = self.get_full_stage_path(self.path)
        return f"{AT_PREFIX}{path}{'/' if self.is_directory and not path.endswith('/') else ''}"

    def get_standard_stage_directory_path(self) -> str:
        path = self.get_standard_stage_path()
        if not path.endswith("/"):
            return path + "/"
        return path


@dataclass
class DefaultStagePathParts(StagePathParts):
    """
    For path like @db.schema.stage/dir the values will be:
        directory = dir
        stage = @db.schema.stage
        stage_name = stage
    For `snow://stage/dir` to
        stage -> snow://stage
        stage_name -> stage
        directory -> dir
    """

    def __init__(self, stage_path: str):
        match = re.fullmatch(STAGE_PATH_REGEX, stage_path)
        if match is None:
            raise CliError("Invalid stage path")
        self.directory = match.group("directory")
        self._schema = match.group("second_qualifier") or match.group("first_qualifier")
        self._prefix = match.group("prefix") or AT_PREFIX
        self.stage = stage_path.removesuffix(self.directory).rstrip("/")

        stage_name = FQN.from_stage(self.stage).name
        if stage_name.startswith(self._prefix):
            stage_name = stage_name.removeprefix(self._prefix)
        self.stage_name = stage_name
        self.is_directory = True if stage_path.endswith("/") else False

    @classmethod
    def from_fqn(
        cls, stage_fqn: str, subdir: str | None = None
    ) -> DefaultStagePathParts:
        full_path = f"{stage_fqn}/{subdir}" if subdir else stage_fqn
        return cls(full_path)

    @property
    def path(self) -> str:
        return f"{self.stage_name.rstrip('/')}/{self.directory}".rstrip("/")

    @property
    def full_path(self) -> str:
        return f"{self.stage.rstrip('/')}/{self.directory}".rstrip("/")

    @property
    def schema(self) -> str | None:
        return self._schema

    def add_stage_prefix(self, file_path: str) -> str:
        stage = self.stage.rstrip("/")
        return f"{stage}/{file_path.lstrip('/')}"


@dataclass
class VStagePathParts(StagePathParts):
    def __init__(self, stage_path: str):
        match = re.fullmatch(VSTAGE_PATH_REGEX, stage_path)
        if match is None or not match.group("resource_type") or not match.group("name"):
            raise CliError(f"Invalid vstage path: {stage_path}.")
        self.resource_type = match.group("resource_type")
        self.directory = match.group("directory")
        self._schema = match.group("second_qualifier") or match.group("first_qualifier")
        self._prefix = match.group("prefix")
        self.stage = stage_path.removesuffix(self.directory).rstrip("/")
        self.stage_name = self.stage.removeprefix(self._prefix)
        self.is_directory = True if stage_path.endswith("/") else False
        self.is_vstage = True

    @property
    def path(self) -> str:
        return f"{self._prefix}{self.stage_name.rstrip('/')}/{self.directory}".rstrip(
            "/"
        )

    @property
    def full_path(self) -> str:
        return f"{self._prefix}{self.stage_name.rstrip('/')}/{self.directory}".rstrip(
            "/"
        )

    @property
    def schema(self) -> str | None:
        return self._schema

    def add_stage_prefix(self, file_path: str) -> str:
        return self.full_path

    def get_standard_stage_path(self) -> str:
        return self.full_path


@dataclass
class UserStagePathParts(StagePathParts):
    """
    For path like @db.schema.stage/dir the values will be:
        directory = dir
        stage = @~
        stage_name = @~
    """

    def __init__(self, stage_path: str):
        self.directory = self.get_directory(stage_path)
        self.stage = USER_STAGE_PREFIX
        self.stage_name = USER_STAGE_PREFIX
        self.is_directory = True if stage_path.endswith("/") else False

    @classmethod
    def get_directory(cls, stage_path: str) -> str:
        if Path(stage_path).parts[0] == USER_STAGE_PREFIX:
            return super().get_directory(stage_path)
        return stage_path

    @property
    def path(self) -> str:
        return f"{self.directory}"

    @property
    def full_path(self) -> str:
        return f"{self.stage}/{self.directory}".rstrip("/")

    def add_stage_prefix(self, file_path: str) -> str:
        return f"{self.stage}/{file_path}"


class StageManager(SqlExecutionMixin):
    def build_path(self, stage_path: Union[str, StagePath]) -> StagePath:
        if isinstance(stage_path, StagePath):
            return stage_path
        return StagePath.from_stage_str(stage_path)

    @staticmethod
    def get_standard_stage_prefix(name: str | FQN) -> str:
        if isinstance(name, FQN):
            name = name.identifier
        # Handle vstages
        if name.startswith(SNOW_PREFIX) or name.startswith(AT_PREFIX):
            return name

        return f"{AT_PREFIX}{name}"

    @staticmethod
    def get_stage_from_path(path: str):
        """
        Returns stage name from potential path on stage. For example
        db.schema.stage/foo/bar  -> db.schema.stage
        """
        return Path(path).parts[0]

    @staticmethod
    def quote_stage_name(name: str) -> str:
        if is_valid_string_literal(name):
            return name  # already quoted

        standard_name = StageManager.get_standard_stage_prefix(name)
        if standard_name.startswith(AT_PREFIX) and not re.fullmatch(
            r"@([\w./$])+", standard_name
        ):
            return to_string_literal(standard_name)

        return standard_name

    def _to_uri(self, local_path: str):
        uri = f"file://{local_path}"
        if re.fullmatch(UNQUOTED_FILE_URI_REGEX, uri):
            return uri
        # Snowflake's PUT/GET file-URI parser interprets `\` as an escape prefix
        # even inside a string literal, so Windows paths need `\` doubled.
        return to_string_literal(uri.replace("\\", "\\\\"))

    def list_files(
        self, stage_name: str | StagePath, pattern: str | None = None
    ) -> DictCursor:
        if not isinstance(stage_name, StagePath):
            stage_path = self.build_path(stage_name).path_for_sql()
        else:
            stage_path = stage_name.path_for_sql()
        query = f"ls {stage_path}"
        if pattern is not None:
            # Escape the pattern before interpolating it into the LIST query
            # (SNOW-3649693).
            query += f" pattern = {to_string_literal(pattern)}"
        return self.execute_query(query, cursor_class=DictCursor)

    @staticmethod
    def _assure_is_existing_directory(path: Path) -> None:
        spath = SecurePath(path)
        if not spath.exists():
            spath.mkdir(parents=True)
        spath.assert_is_directory()

    @staticmethod
    @contextmanager
    def _restrict_created_or_updated(directory: Path) -> Generator[None, None, None]:
        """Lock down files GET just wrote. Skip neighbors and existing dirs.

        Concurrent GETs may share ``directory``. A ``<file>.part`` written by
        another GET can be renamed to ``<file>`` between the listing and the
        calls on the entry, so an entry that is gone is skipped. The GET that
        wrote the file restricts it under its final name.
        """

        def _signature(path: Path) -> tuple[int, int] | None:
            try:
                stat = path.stat()
            except FileNotFoundError:
                return None
            return (stat.st_mtime_ns, stat.st_size)

        before = {child.name: _signature(child) for child in directory.iterdir()}
        try:
            yield
        finally:
            for child in directory.iterdir():
                previous = before.get(child.name)
                if previous is not None and child.is_dir():
                    continue
                current = _signature(child)
                if current is None or previous == current:
                    continue
                try:
                    SecurePath(child).restrict_permissions()
                except (FileNotFoundError, CliError):
                    # icacls reports a missing path as a CliError.
                    if child.exists():
                        raise

    def get(
        self, stage_path: str, dest_path: Path, parallel: int = 4
    ) -> SnowflakeCursor:
        spath = self.build_path(stage_path)
        self._assure_is_existing_directory(dest_path)
        dest_directory = f"{dest_path}/"
        with self._restrict_created_or_updated(dest_path):
            return self.execute_query(
                f"get {spath.path_for_sql()} {self._to_uri(dest_directory)} parallel={parallel}"
            )

    @staticmethod
    def _check_for_path_traversal(resolved_dest: Path, local_dir: Path) -> None:
        """Raise CliError when *local_dir* escapes the *resolved_dest* sandbox."""
        resolved_local = local_dir.resolve()
        try:
            resolved_local.relative_to(resolved_dest)
        except ValueError:
            raise CliError(
                f"Refusing to write outside the destination directory: "
                f"the server returned a path that would resolve to "
                f"'{sanitize_for_terminal(str(resolved_local))}', which is outside "
                f"'{sanitize_for_terminal(str(resolved_dest))}'. "
                f"Aborting download."
            )

    def get_recursive(
        self, stage_path: str, dest_path: Path, parallel: int = 4
    ) -> List[SnowflakeCursor]:
        """Download ``stage_path`` into ``dest_path``, keeping the relative tree.

        One GET covers each directory that directly contains files. A directory
        that also contains nested files sends a PATTERN so those files are not
        flattened into this directory. Downloading one file stays one GET of
        that file.

        Directory GETs run concurrently under the same budget as
        :meth:`put_recursive`. ``parallel`` is the connector PARALLEL on each
        GET and is clamped by :func:`_split_worker_budget`.
        """
        stage_root = self.build_path(stage_path)
        units = self._plan_recursive_gets(
            stage_root, dest_path, list(self.iter_stage(stage_root))
        )
        if not units:
            return []

        parallel, dir_workers = _split_worker_budget(parallel)
        for unit in units:
            self._assure_is_existing_directory(unit.local_dir)

        def _download(unit: _RecursiveGet) -> SnowflakeCursor:
            query = (
                f"get {unit.stage_path.path_for_sql()} "
                f"{self._to_uri(f'{unit.local_dir}/')} parallel={parallel}"
            )
            if unit.pattern is not None:
                query += f" pattern={to_string_literal(unit.pattern)}"
            with self._restrict_created_or_updated(unit.local_dir):
                return self.execute_query(query)

        # The Snowflake connection lives in a ContextVar that does not propagate
        # to worker threads, so each GET runs in a copy of this thread's context.
        results: list[SnowflakeCursor] = []
        with ThreadPoolExecutor(max_workers=dir_workers) as executor:
            futures = [
                executor.submit(copy_context().run, _download, unit) for unit in units
            ]
            for future in as_completed(futures):
                results.append(future.result())
        return results

    def _plan_recursive_gets(
        self,
        stage_root: StagePath,
        dest_path: Path,
        files: list[StagePath],
    ) -> list[_RecursiveGet]:
        resolved_dest = dest_path.resolve()
        singles: list[_RecursiveGet] = []
        groups: dict[PurePosixPath, list[StagePath]] = {}
        relative_paths: list[PurePosixPath] = []

        for file_path in files:
            local_dir = file_path.get_local_target_path(
                target_dir=dest_path, stage_root=stage_root
            )
            self._check_for_path_traversal(resolved_dest, local_dir)
            relative = file_path.relative_to(stage_root)
            if relative == PurePosixPath("."):
                singles.append(
                    _RecursiveGet(
                        stage_path=file_path, local_dir=local_dir, pattern=None
                    )
                )
                continue
            groups.setdefault(relative.parent, []).append(file_path)
            relative_paths.append(relative)

        units = list(singles)
        for parent, members in groups.items():
            local_dir = members[0].get_local_target_path(
                target_dir=dest_path, stage_root=stage_root
            )
            # A basename PATTERN also matches a nested file of the same name.
            # A direct-child PATTERN for src/ also matches src/pkg/src/file.sql.
            # Either match would write two stage files onto one local path.
            per_file = False
            pattern = None
            if parent == PurePosixPath(".") and _root_basename_collides(relative_paths):
                per_file = True
            elif _has_nested_files(parent, relative_paths):
                if parent == PurePosixPath("."):
                    pattern = _root_filename_pattern(
                        {member.relative_to(stage_root).name for member in members}
                    )
                else:
                    pattern = _direct_child_pattern(parent)
                    per_file = _pattern_selects_nested_file(
                        pattern, parent, relative_paths
                    )
            if per_file:
                units.extend(_one_file_gets(members, local_dir))
                continue
            units.append(
                _RecursiveGet(
                    stage_path=_directory_stage_path(members[0]),
                    local_dir=local_dir,
                    pattern=pattern,
                )
            )
        units.sort(key=lambda unit: unit.stage_path.absolute_path())
        return units

    def put(
        self,
        local_path: Union[str, Path],
        stage_path: str,
        parallel: int = 4,
        overwrite: bool = False,
        role: Optional[str] = None,
        auto_compress: bool = False,
        use_dict_cursor: bool = False,
    ) -> SnowflakeCursor:
        """
        This method will take a file path from the user's system and put it into a Snowflake stage,
        which includes its fully qualified name as well as the path within the stage.
        If provided with a role, then temporarily use this role to perform the operation above,
        and switch back to the original role for the next commands to run.
        """
        if "*" not in str(local_path):
            local_path_obj = Path(local_path)
            if local_path_obj.is_dir():
                escaped_local_path = glob.escape(str(local_path_obj))
                local_path = os.path.join(escaped_local_path, "*")
            else:
                local_path = str(local_path)
        with self.use_role(role) if role else nullcontext():
            spath = self.build_path(stage_path)
            local_resolved_path = path_resolver(str(local_path))
            log.info("Uploading %s to %s", local_resolved_path, stage_path)
            cursor = self.execute_query(
                f"put {self._to_uri(local_resolved_path)} {spath.path_for_sql()} "
                f"auto_compress={str(auto_compress).lower()} parallel={parallel} overwrite={overwrite}",
                cursor_class=DictCursor if use_dict_cursor else SnowflakeCursor,
            )
        return cursor

    @staticmethod
    def _symlink_or_copy(source_root: Path, source_file_or_dir: Path, dest_dir: Path):
        absolute_src = resolve_without_follow(source_file_or_dir)
        dest_path = dest_dir / source_file_or_dir.relative_to(source_root)

        if absolute_src.is_file():
            StageManager._link_or_copy_file(source_file_or_dir, dest_path)
        else:
            dest_path.mkdir(exist_ok=True, parents=True)

    def copy_to_tmp_dir(self, local_path: Path, tmp_dir: Path):
        if local_path.is_file():
            raise UsageError("Cannot use recursive upload with a single file.")

        if local_path.is_dir():
            root = local_path
            escaped_local_path = glob.escape(str(local_path))
            glob_pattern = os.path.join(escaped_local_path, "**", "*")
        else:
            root = Path([p for p in local_path.parents if p.is_dir()][0])
            glob_pattern = str(local_path)

        temp_dir_with_copy = Path(tmp_dir)

        # Create a symlink or copy the file to the temp directory
        for file_or_dir in glob.iglob(glob_pattern, recursive=True):
            self._symlink_or_copy(
                source_root=root,
                source_file_or_dir=Path(file_or_dir),
                dest_dir=temp_dir_with_copy,
            )

    @contextmanager
    def _prepared_upload_dir(
        self, local_path: Path, temp_directory: Optional[Path]
    ) -> Generator[Path, None, None]:
        """Yield the directory whose tree should be uploaded.

        When ``temp_directory`` is provided it is used as-is; otherwise a
        ``TemporaryDirectory`` is created and ``local_path`` is materialized
        into it (applying any glob filter). Used by :meth:`put_recursive`.
        """
        with TemporaryDirectory() if temp_directory is None else nullcontext(
            str(temp_directory)
        ) as tmp:  # type: ignore[attr-defined]
            temp_dir_with_copy = Path(tmp)
            if temp_directory is None:
                self.copy_to_tmp_dir(local_path, temp_dir_with_copy)
            yield temp_dir_with_copy

    def put_recursive(
        self,
        local_path: Path,
        stage_path: str,
        parallel: int = 4,
        overwrite: bool = False,
        role: Optional[str] = None,
        auto_compress: bool = False,
        temp_directory: Optional[Path] = None,
    ) -> Generator[dict, None, None]:
        """Recursively upload ``local_path`` to ``stage_path``.

        One PUT is issued per directory that directly contains files (so a
        directory's files are batched into a single round-trip); these
        per-directory PUTs run concurrently, because upload time is dominated by
        per-PUT round-trip latency rather than payload size. Callers only
        describe *what* to upload; the concurrency is an implementation detail
        owned here.

        Total concurrency is a hard cap. One budget from
        :func:`_resolve_upload_workers` (``SNOWFLAKE_CLI_STAGE_UPLOAD_WORKERS``,
        default :data:`DEFAULT_UPLOAD_WORKERS`) is split between the directory
        fan-out and each PUT's connector ``PARALLEL``: ``parallel`` is first
        clamped into ``[1, budget]``, then the fan-out is ``budget // parallel``,
        so ``dir_workers * parallel <= budget`` always holds. A caller passing
        ``parallel`` (e.g. ``snow stage copy --parallel``) therefore never
        multiplies into ``budget * parallel`` threads, even when ``parallel``
        exceeds the budget. A caller whose files are small (e.g. DCM) passes
        ``parallel=1`` to spend the whole budget on fan-out; ``budget`` of 1
        uploads one directory at a time.

        The connector raises on a directory inside a PUT glob, so each directory
        is uploaded through an isolated view containing only its direct files.
        The source tree is never mutated.
        """
        parallel, dir_workers = _split_worker_budget(parallel)

        with self._prepared_upload_dir(
            local_path, temp_directory
        ) as temp_dir_with_copy:
            base = StagePath.from_stage_str(stage_path)

            with TemporaryDirectory() as iso_root_str:
                iso_root = Path(iso_root_str)
                units: list[tuple[Path, StagePath, Path]] = []
                for idx, (dirpath, _dirnames, filenames) in enumerate(
                    os.walk(temp_dir_with_copy)
                ):
                    source_dir = Path(dirpath)
                    files = [f for f in filenames if (source_dir / f).is_file()]
                    if not files:
                        continue
                    rel = source_dir.relative_to(temp_dir_with_copy)
                    iso_dir = iso_root / str(idx)
                    iso_dir.mkdir(parents=True, exist_ok=True)
                    for name in files:
                        self._link_or_copy_file(source_dir / name, iso_dir / name)
                    destination = base if rel == Path(".") else base / rel
                    units.append((iso_dir, destination, rel))

                def _upload(unit: tuple[Path, StagePath, Path]) -> list[dict]:
                    iso_dir, destination, rel = unit
                    rows: list[dict] = self.put(
                        local_path=iso_dir,
                        stage_path=destination,
                        parallel=parallel,
                        overwrite=overwrite,
                        role=role,
                        auto_compress=auto_compress,
                        use_dict_cursor=True,
                    ).fetchall()
                    for item in rows:
                        source_name = item["source"]
                        item["source"] = (
                            source_name if rel == Path(".") else str(rel / source_name)
                        )
                        item["target"] = str(destination / item["target"])
                    return rows

                if units:
                    # PUT runs on workers. connect() reads Click's thread-local
                    # context, which those workers do not have, so open the
                    # session here and let the workers reuse it.
                    _connection = self.connection

                # The Snowflake connection lives in a ContextVar that does not
                # propagate to worker threads, so run each upload inside a copy
                # of the calling thread's context (captured on this thread).
                with ThreadPoolExecutor(max_workers=dir_workers) as executor:
                    futures = [
                        executor.submit(copy_context().run, _upload, unit)
                        for unit in units
                    ]
                    for future in as_completed(futures):
                        yield from future.result()

    @staticmethod
    def _link_or_copy_file(src: Path, dst: Path) -> None:
        """Symlink ``src`` at ``dst``, falling back to a copy (e.g. on Windows)."""
        absolute_src = resolve_without_follow(src)
        try:
            os.symlink(absolute_src, dst)
        except OSError:
            if not dst.parent.exists():
                dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(absolute_src, dst)

    def copy_files(self, source_path: str, destination_path: str) -> SnowflakeCursor:
        source_stage_path = self.build_path(source_path)
        # We copy only into stage
        destination_stage_path = StagePath.from_stage_str(destination_path)

        if destination_stage_path.is_user_stage():
            raise CliError(
                "Destination path cannot be a user stage. Please provide a named stage."
            )

        log.info(
            "Copying files from %s to %s", source_stage_path, destination_stage_path
        )
        # Destination needs to end with /
        dest = destination_stage_path.with_trailing_slash().path_for_sql()
        query = f"copy files into {dest} from {source_stage_path.path_for_sql()}"
        return self.execute_query(query)

    def remove(
        self, stage_name: str, path: str, role: Optional[str] = None
    ) -> SnowflakeCursor:
        """
        This method will take a file path that exists on a Snowflake stage,
        and remove it from the stage.
        If provided with a role, then temporarily use this role to perform the operation above,
        and switch back to the original role for the next commands to run.
        """
        with self.use_role(role) if role else nullcontext():
            stage_path = self.build_path(stage_name) / path
            return self.execute_query(f"remove {stage_path.path_for_sql()}")

    def stage_exists(self, fqn: FQN) -> bool:
        """Return True when ``SHOW STAGES`` can see a stage named ``fqn``.

        ``CREATE STAGE IF NOT EXISTS`` requires ``CREATE STAGE`` on the schema
        even when the stage is already there. Callers that only have
        ``USAGE``, ``READ``, and ``WRITE`` on a pre-provisioned stage skip
        create when this returns True. A missing schema or a hidden stage
        returns False so the caller still attempts create.

        ``SHOW STAGES LIKE`` is case-insensitive. Quoted stage names are not,
        so a returned row counts only when its ``name`` equals the unquoted
        identifier exactly.
        """
        pattern = identifier_to_show_like_pattern(fqn.name)
        if fqn.database and fqn.schema:
            in_clause = (
                f" in schema {to_identifier(fqn.database)}.{to_identifier(fqn.schema)}"
            )
        elif fqn.schema:
            in_clause = f" in schema {to_identifier(fqn.schema)}"
        elif fqn.database:
            in_clause = f" in database {to_identifier(fqn.database)}"
        else:
            in_clause = ""
        try:
            result = self.execute_query(
                f"show stages like {pattern}{in_clause}",
                cursor_class=DictCursor,
            )
        except ProgrammingError as err:
            if err.errno in (
                DOES_NOT_EXIST_OR_CANNOT_BE_PERFORMED,
                INSUFFICIENT_PRIVILEGES,
            ):
                return False
            raise
        expected_name = unquote_identifier(fqn.name)
        return (
            find_first_row(result, lambda row: row["name"] == expected_name) is not None
        )

    def create(
        self,
        fqn: FQN,
        comment: Optional[str] = None,
        temporary: bool = False,
        encryption: InternalStageEncryptionType | None = None,
        enable_directory: bool = False,
    ) -> SnowflakeCursor:
        temporary_str = "temporary " if temporary else ""
        query = f"create {temporary_str}stage if not exists {fqn.sql_identifier}"
        if encryption:
            query += f" encryption = (type = '{encryption.value}')"
        if enable_directory:
            query += f" directory = (enable = true)"
        if comment:
            query += f" comment='{comment}'"
        return self.execute_query(query)

    def iter_stage(self, stage_path: StagePath):
        for file in self.list_files(stage_path.absolute_path()).fetchall():
            if stage_path.is_user_stage():
                path = StagePath.get_user_stage() / file["name"]
            elif stage_path.is_git_repo():
                path = self.build_path(file["name"])
            elif stage_path.is_vstage():
                path = stage_path.root_path() / file["name"]
            else:
                # For @-stage paths: Snowflake ls returns unqualified names (e.g.
                # "stage_name/path/file.sql"); re-attach the original FQN prefix so
                # the result uses the correct qualified stage name.
                file_name = file["name"]
                parts = file_name.split("/", maxsplit=1)
                relative_path = parts[1] if len(parts) > 1 else ""
                path = (
                    stage_path.root_path() / relative_path
                    if relative_path
                    else stage_path.root_path()
                )
            yield path

    def execute(
        self,
        stage_path_str: str,
        on_error: OnErrorType,
        variables: Optional[List[str]] = None,
        requires_temporary_stage: bool = False,
    ):
        metrics = get_cli_context().metrics

        with metrics.span("cmd.stage.execute.resolve"):
            if requires_temporary_stage:
                with metrics.span("cmd.stage.execute.resolve.temp_stage"):
                    (
                        stage_path_parts,
                        original_path_parts,
                    ) = self._create_temporary_copy_of_stage(stage_path_str)
                    stage_path = StagePath.from_stage_str(
                        stage_path_parts.get_standard_stage_path()
                    )
            else:
                stage_path_parts = self.stage_path_parts_from_str(stage_path_str)
                stage_path = self.build_path(stage_path_str)

            with metrics.span("cmd.stage.execute.resolve.list"):
                all_files_list = self._get_files_list_from_stage(stage_path.root_path())
                if not all_files_list:
                    raise CliError(f"No files found on stage '{stage_path}'")

                all_files_with_stage_name_prefix = [
                    stage_path_parts.get_directory(file) for file in all_files_list
                ]

                # filter files from stage if match stage_path pattern
                filtered_file_list = self._filter_files_list(
                    stage_path_parts, all_files_with_stage_name_prefix
                )

                if not filtered_file_list:
                    raise CliError(f"No files matched pattern '{stage_path}'")

                # sort filtered files in alphabetical order with directories at the end
                sorted_file_path_list = sorted(
                    filtered_file_list,
                    key=lambda f: (path.dirname(f), path.basename(f)),
                )

        with metrics.span("cmd.stage.execute.validate"):
            from snowflake.cli.api.config_ng import get_merged_variables

            # Get merged variables from SnowSQL config and CLI -D parameters
            merged_vars_dict = get_merged_variables(variables)
            # Convert dict back to List[Variable] for compatibility with existing methods
            parsed_variables = [Variable(k, v) for k, v in merged_vars_dict.items()]
            sql_variables = self.parse_execute_variables(parsed_variables)
            python_variables = self._parse_python_variables(parsed_variables)

        results = []

        python_packages: List[str] = []
        if any(file.endswith(".py") for file in sorted_file_path_list):
            with metrics.span("cmd.stage.execute.provision"):
                python_packages = self._python_execution_packages(stage_path)

        with metrics.span("cmd.stage.execute.process"):
            for file_path in sorted_file_path_list:
                file_stage_path = stage_path_parts.add_stage_prefix(file_path)

                # For better reporting push down the information about original
                # path if execution happens from temporary stage
                if requires_temporary_stage:
                    original_path = original_path_parts.add_stage_prefix(file_path)
                else:
                    original_path = file_stage_path

                if file_path.endswith(".py"):
                    result = self._execute_python(
                        file_stage_path=file_stage_path,
                        on_error=on_error,
                        variables=python_variables,
                        packages=python_packages,
                        original_file=original_path,
                    )
                else:
                    result = self._call_execute_immediate(
                        file_stage_path=file_stage_path,
                        variables=sql_variables,
                        on_error=on_error,
                        original_file=original_path,
                    )
                results.append(result)

        return results

    def _create_temporary_copy_of_stage(
        self, stage_path: str
    ) -> tuple[StagePathParts, StagePathParts]:
        sm = StageManager()

        # Rewrite stage paths to temporary stage paths. Git paths become stage paths
        original_path_parts = self.stage_path_parts_from_str(stage_path)  # noqa: SLF001

        tmp_stage_name = f"snowflake_cli_tmp_stage_{int(time.time())}"
        tmp_stage_fqn = FQN.from_stage(tmp_stage_name).using_connection(conn=self._conn)
        tmp_stage = tmp_stage_fqn.identifier
        stage_path_parts = sm.stage_path_parts_from_str(  # noqa: SLF001
            tmp_stage + "/" + original_path_parts.directory
        )

        # Create temporary stage, it will be dropped with end of session
        sm.create(tmp_stage_fqn, temporary=True)

        # Copy the content
        self.copy_files(
            source_path=original_path_parts.get_full_stage_path(
                original_path_parts.stage_name
            ),
            destination_path=stage_path_parts.get_full_stage_path(
                stage_path_parts.stage_name
            ),
        )
        return stage_path_parts, original_path_parts

    def _get_files_list_from_stage(
        self, stage_path: StagePath, pattern: str | None = None
    ) -> List[str]:
        files_list_result = self.list_files(stage_path, pattern=pattern).fetchall()
        return [f["name"] for f in files_list_result]

    def _filter_files_list(
        self, stage_path_parts: StagePathParts, files_on_stage: List[str]
    ) -> List[str]:
        stage_path = (stage_path_parts.directory or "").rstrip("/")
        if not stage_path:
            return self._filter_supported_files(files_on_stage)

        # Exact file path was provided if stage_path in file list
        if stage_path in files_on_stage:
            filtered_files = self._filter_supported_files([stage_path])
            if filtered_files:
                return filtered_files
            else:
                raise CliError(
                    f"Invalid file extension, only {', '.join(EXECUTE_SUPPORTED_FILES_FORMATS)} files are allowed."
                )
        # Filter with fnmatch if contains `*` or `?`
        if glob.has_magic(stage_path):
            filtered_files = fnmatch.filter(files_on_stage, stage_path)
        else:
            filtered_files = [
                file_path
                for file_path in files_on_stage
                if self._is_directory_or_descendant(file_path, stage_path)
            ]
        return self._filter_supported_files(filtered_files)

    @staticmethod
    def _is_directory_or_descendant(file_path: str, directory: str) -> bool:
        prefix = directory.rstrip("/")
        return bool(prefix) and (
            file_path == prefix or file_path.startswith(f"{prefix}/")
        )

    @staticmethod
    def _filter_supported_files(files: List[str]) -> List[str]:
        return [f for f in files if Path(f).suffix in EXECUTE_SUPPORTED_FILES_FORMATS]

    @staticmethod
    def parse_execute_variables(variables: List[Variable]) -> Optional[str]:
        if not variables:
            return None
        query_parameters = [f"{v.key}=>{v.value}" for v in variables]
        return f" using ({', '.join(query_parameters)})"

    @staticmethod
    def _parse_python_variables(variables: List[Variable]) -> Dict:
        def _unwrap(s: str):
            if is_valid_string_literal(s):
                return s[1:-1]
            if is_valid_quoted_identifier(s):
                return s[1:-1]
            return s

        return {str(v.key): _unwrap(v.value) for v in variables}

    @staticmethod
    def _success_result(file: str):
        cli_console.warning(f"SUCCESS - {file}")
        return {"File": file, "Status": "SUCCESS", "Error": None}

    @staticmethod
    def _error_result(file: str, msg: str):
        cli_console.warning(f"FAILURE - {file}")
        return {"File": file, "Status": "FAILURE", "Error": msg}

    @staticmethod
    def _handle_execution_exception(on_error: OnErrorType, exception: Exception):
        if on_error == OnErrorType.BREAK:
            raise exception

    def _call_execute_immediate(
        self,
        file_stage_path: str,
        variables: Optional[str],
        on_error: OnErrorType,
        original_file: str,
    ) -> Dict:
        try:
            log.info("Executing SQL file: %s", file_stage_path)
            query = f"execute immediate from {self.quote_stage_name(file_stage_path)}"
            if variables:
                query += variables
            self.execute_query(query)
            return StageManager._success_result(file=original_file)
        except ProgrammingError as e:
            StageManager._handle_execution_exception(on_error=on_error, exception=e)
            return StageManager._error_result(file=original_file, msg=e.msg)

    @staticmethod
    def stage_path_parts_from_str(stage_path: str) -> StagePathParts:
        """Create StagePathParts object from stage path string."""
        stage_path = StageManager.get_standard_stage_prefix(stage_path)
        if stage_path.startswith(USER_STAGE_PREFIX):
            return UserStagePathParts(stage_path)
        elif stage_path.startswith(SNOW_PREFIX):
            return VStagePathParts(stage_path)
        return DefaultStagePathParts(stage_path)

    def refresh(self, stage_name):
        sql = f"ALTER STAGE {stage_name} REFRESH"
        log.info("Refreshing stage %s", stage_name)
        return self.execute_query(sql)

    def _check_for_requirements_file(self, stage_path: StagePath) -> List[str]:
        """Looks for requirements.txt file on stage."""
        current_dir = stage_path.parent if stage_path.is_file() else stage_path
        req_files_on_stage = self._get_files_list_from_stage(
            current_dir, pattern=r".*requirements\.txt$"
        )
        if not req_files_on_stage:
            return []

        # Construct all possible path for requirements file for this context
        req_file_name = "requirements.txt"
        possible_req_files = []
        while not current_dir.is_root():
            current_file = current_dir / req_file_name
            possible_req_files.append(current_file)
            current_dir = current_dir.parent

        current_file = current_dir / req_file_name
        possible_req_files.append(current_file)

        # Now for every possible path check if the file exists on stage,
        # if yes break, we use the first possible file
        requirements_file: StagePath | None = None
        for req_file in possible_req_files:
            if (
                req_file.absolute_path(no_fqn=True, at_prefix=False)
                in req_files_on_stage
            ):
                requirements_file = req_file
                break

        # If we haven't found any matching requirements
        if requirements_file is None:
            return []

        # req_file at this moment is the first found requirements file
        requirements_path = requirements_file.with_stage(stage_path.stage)
        with SecurePath.temporary_directory() as tmp_dir:
            self.get(str(requirements_path), tmp_dir.path)
            requirements = parse_requirements(
                requirements_file=tmp_dir / "requirements.txt"
            )

        return [req.package_name for req in requirements]

    def _python_execution_packages(self, stage_path: StagePath) -> List[str]:
        """Packages the server-side Python procedure needs: the base ones plus
        everything listed in the closest requirements.txt on the stage."""
        requirements = self._check_for_requirements_file(stage_path)
        # dict.fromkeys drops duplicates while keeping the order
        return list(dict.fromkeys([*PYTHON_EXECUTION_BASE_PACKAGES, *requirements]))

    @staticmethod
    def _new_python_procedure_name() -> str:
        return f"{PYTHON_EXECUTION_PROCEDURE_NAME_PREFIX}_{uuid.uuid4().hex[:16]}"

    @staticmethod
    def _build_python_execution_query(
        file_stage_path: str,
        variables: Dict,
        packages: List[str],
        procedure_name: str,
    ) -> str:
        """
        Builds `CREATE TEMPORARY PROCEDURE ...; CALL ...` (a temporary Python stored
        procedure with owner's rights) that reads the file from the stage and
        executes it on the Snowflake side. The handler is inlined, so no stage or
        upload is needed.
        """
        packages_sql = ", ".join(to_string_literal(p) for p in packages)
        encoded_variables = base64.b64encode(
            json.dumps(variables).encode("utf-8")
        ).decode("ascii")
        return (
            f"CREATE TEMPORARY PROCEDURE {procedure_name}"
            "(file_path VARCHAR, variables VARCHAR)\n"
            "RETURNS VARCHAR\n"
            "LANGUAGE PYTHON\n"
            f"RUNTIME_VERSION = {to_string_literal(PYTHON_EXECUTION_RUNTIME_VERSION)}\n"
            f"PACKAGES = ({packages_sql})\n"
            "HANDLER = 'run'\n"
            "EXECUTE AS OWNER\n"
            "AS $$\n"
            f"{PYTHON_EXECUTION_HANDLER}"
            "$$;\n"
            f"CALL {procedure_name}("
            f"{to_string_literal(StageManager.get_standard_stage_prefix(file_stage_path))}, "
            f"{to_string_literal(encoded_variables)})"
        )

    def _execute_python(
        self,
        file_stage_path: str,
        on_error: OnErrorType,
        variables: Dict,
        packages: List[str],
        original_file: str,
    ):
        """
        Executes Python file from stage using a temporary Python stored procedure
        running on the Snowflake side. Currently, there's no option to pass input
        to the execution.
        """
        try:
            log.info("Executing Python file: %s", file_stage_path)
            self.execute_query(
                self._build_python_execution_query(
                    file_stage_path=file_stage_path,
                    variables=variables,
                    packages=packages,
                    procedure_name=self._new_python_procedure_name(),
                )
            )
            return StageManager._success_result(file=original_file)
        except ProgrammingError as e:
            StageManager._handle_execution_exception(on_error=on_error, exception=e)
            return StageManager._error_result(file=original_file, msg=e.msg)
