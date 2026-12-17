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
"""Reporter for ``snow dcm import``.

Parses the JSON response returned by ``SYSTEM$DDL_TO_DCM_DEFINITIONS``,
writes all successfully generated ``DEFINE`` statements to the target local SQL
file, and prints per-object statuses, where the file was written, and a summary.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional, Sequence, Set

from rich.text import Text
from snowflake.cli._plugins.dcm import styles
from snowflake.cli._plugins.dcm.glyphs import fail_mark, pass_mark, tree_leaf
from snowflake.cli._plugins.dcm.import_selection import (
    ImportObject,
    ImportScope,
    ObjectKey,
    object_key,
)
from snowflake.cli._plugins.dcm.reporters.base import Reporter
from snowflake.cli.api.console.console import cli_console
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.sanitizers import sanitize_for_terminal
from snowflake.cli.api.secure_path import SecurePath

log = logging.getLogger(__name__)

STATUS_SUCCESS = "SUCCESS"
STATUS_NOT_SUPPORTED = "NOT_SUPPORTED"
STATUS_NOT_VISIBLE = "NOT_VISIBLE"
SUPPORTED_FORMAT_VERSION = 1


@dataclass(frozen=True)
class ImportObjectResult:
    object_type: str
    name: str
    status: str
    imported: bool
    message: Optional[str] = None


def output_file_exists(output_file: SecurePath) -> bool:
    """Whether the output file exists. A directory is rejected."""
    if not output_file.exists():
        return False
    if output_file.is_dir():
        raise CliError(f"Output file '{output_file.path}' is a directory.")
    return True


def ensure_writable_output_file(
    output_file: SecurePath,
    force: bool = False,
) -> None:
    """Reject a directory and an existing file unless ``force`` is set."""
    if output_file_exists(output_file) and not force:
        raise CliError(
            f"Output file '{output_file.path}' already exists. "
            "Use --force to overwrite it."
        )


def join_definitions(definitions: List[str]) -> str:
    """Join non-empty DCM definition blocks with newlines and a trailing newline."""
    text = "\n".join(definitions)
    if text and not text.endswith("\n"):
        text += "\n"
    return text


def _scope_locations(scopes: Sequence[ImportScope]) -> Dict[ObjectKey, str]:
    """The databases and schemas the scopes name, which must exist like a listed
    object, each with how it is shown in an error."""
    locations: Dict[ObjectKey, str] = {}
    for scope in scopes:
        locations[object_key("DATABASE", scope.database)] = f"Database {scope.database}"
        if scope.schema is not None:
            name = f"{scope.database}.{scope.schema}"
            locations[object_key("SCHEMA", name)] = f"Schema {name}"
    return locations


def _non_empty_text(value: Any) -> Optional[str]:
    return value if isinstance(value, str) and value else None


class ImportReporter(Reporter[ImportObjectResult]):
    """Renders ``SYSTEM$DDL_TO_DCM_DEFINITIONS`` results and writes definitions to disk.

    The import fails when an object in ``listed_objects`` (the ``--object``
    values) was not imported, or when a database or schema that ``scopes`` names
    is not visible. Objects that only a scope selected and that were not
    imported do not fail it. A scope that matches nothing does not fail it
    either, but objects found and none imported do.
    """

    STATUS_WIDTH = len(f"✗ {STATUS_NOT_SUPPORTED}")

    def __init__(
        self,
        output_file: SecurePath,
        overwrite: bool = False,
        listed_objects: Sequence[ImportObject] = (),
        scopes: Sequence[ImportScope] = (),
    ):
        super().__init__()
        self.command_name = "import"
        self._output_file = output_file
        self._overwrite = overwrite
        self._listed_objects = listed_objects
        self._scope_locations = _scope_locations(scopes)
        self._not_visible_keys: Set[ObjectKey] = set()
        self._imported_keys: Set[ObjectKey] = set()
        self.imported_count = 0
        self.not_supported_count = 0
        self.not_visible_count = 0
        self.other_failed_count = 0
        self._definitions: List[str] = []
        self._written_path: Optional[str] = None

    @property
    def failed_count(self) -> int:
        return (
            self.not_supported_count + self.not_visible_count + self.other_failed_count
        )

    def extract_data(self, result_json: Dict[str, Any]) -> List[Dict[str, Any]]:
        if not isinstance(result_json, dict):
            log.error(
                "Error parsing SYSTEM$DDL_TO_DCM_DEFINITIONS result: expected JSON object."
            )
            raise CliError("Could not process response.")
        format_version = result_json.get("format_version")
        if not isinstance(format_version, int) or isinstance(format_version, bool):
            log.error(
                "Error parsing SYSTEM$DDL_TO_DCM_DEFINITIONS result: "
                "'format_version' is not an integer."
            )
            raise CliError("Could not process response.")
        if format_version > SUPPORTED_FORMAT_VERSION:
            log.warning(
                "SYSTEM$DDL_TO_DCM_DEFINITIONS result format_version %s is newer "
                "than supported (%s); processing it with best effort.",
                format_version,
                SUPPORTED_FORMAT_VERSION,
            )
        objects = result_json.get("objects", [])
        if not isinstance(objects, list):
            log.error(
                "Error parsing SYSTEM$DDL_TO_DCM_DEFINITIONS result: 'objects' is not a list."
            )
            raise CliError("Could not process response.")
        return [entry for entry in objects if isinstance(entry, dict)]

    def parse_data(self, data: List[Dict[str, Any]]) -> Iterator[ImportObjectResult]:
        for entry in data:
            obj_type = str(entry.get("type") or "")
            obj_name = str(entry.get("name") or "")
            status = str(entry.get("status") or "")
            definition = _non_empty_text(entry.get("definition"))
            message = _non_empty_text(entry.get("message"))

            key = object_key(obj_type, obj_name)
            imported = False
            if status == STATUS_SUCCESS and definition is not None:
                imported = True
                self.imported_count += 1
                self._imported_keys.add(key)
                self._definitions.append(definition)
            elif status == STATUS_SUCCESS:
                log.warning(
                    "SYSTEM$DDL_TO_DCM_DEFINITIONS returned no definition for %s %s.",
                    obj_type,
                    obj_name,
                )
                self.other_failed_count += 1
                message = message or "No definition was returned for this object."
            elif status == STATUS_NOT_SUPPORTED:
                self.not_supported_count += 1
            elif status == STATUS_NOT_VISIBLE:
                self.not_visible_count += 1
                self._not_visible_keys.add(key)
            else:
                log.warning(
                    "SYSTEM$DDL_TO_DCM_DEFINITIONS returned status %r for %s %s.",
                    status,
                    obj_type,
                    obj_name,
                )
                self.other_failed_count += 1

            yield ImportObjectResult(
                object_type=obj_type,
                name=obj_name,
                status=status,
                imported=imported,
                message=message,
            )

    def print_renderables(self, data: Iterator[ImportObjectResult]) -> None:
        items = list(data)
        type_width = max((len(item.object_type) for item in items), default=0)
        for item in items:
            self._print_object_result(item, type_width)

        if self._definitions:
            ensure_writable_output_file(self._output_file, force=self._overwrite)
            self._output_file.parent.mkdir(parents=True, exist_ok=True)
            content = join_definitions(self._definitions)
            self._output_file.write_text(content, encoding="utf-8")
            self._written_path = str(self._output_file.path.resolve())
        if items:
            cli_console.styled_message("\n")
        self._print_output_location()

    def print_summary(self) -> None:
        for renderable in self._generate_summary_renderables():
            cli_console.styled_message(renderable.plain, style=renderable.style)
        cli_console.styled_message("\n")

    def _print_object_result(self, item: ImportObjectResult, type_width: int) -> None:
        safe_type = sanitize_for_terminal(item.object_type)
        safe_name = sanitize_for_terminal(item.name)

        # The status is shown in words (NOT SUPPORTED); --format json keeps it
        # as the server returns it (NOT_SUPPORTED).
        status = item.status.replace("_", " ")
        if item.imported:
            status_text = f"{pass_mark()} {status}"
            status_style = styles.PASS_STYLE
        elif item.status == STATUS_SUCCESS:
            status_text = f"{fail_mark()} FAILED"
            status_style = styles.FAIL_STYLE
        else:
            status_text = f"{fail_mark()} {status}"
            status_style = (
                styles.WARNING_STYLE
                if item.status == STATUS_NOT_SUPPORTED
                else styles.FAIL_STYLE
            )

        cli_console.styled_message(
            sanitize_for_terminal(status_text).ljust(self.STATUS_WIDTH) + " ",
            style=status_style,
        )
        cli_console.styled_message(
            safe_type.ljust(type_width) + " ", style=styles.DOMAIN_STYLE
        )
        cli_console.styled_message(f"{safe_name}\n", style=styles.OBJECT_NAME_STYLE)

        if item.message:
            safe_msg = sanitize_for_terminal(item.message)
            cli_console.styled_message(f"  {tree_leaf()} {safe_msg}\n")

    def _print_output_location(self) -> None:
        if self._written_path:
            cli_console.styled_message("Definitions written to ")
            cli_console.styled_message(self._written_path, style=styles.FILE_PATH_STYLE)
        else:
            cli_console.styled_message("Nothing was written to ")
            cli_console.styled_message(
                str(self._output_file.path.resolve()), style=styles.FILE_PATH_STYLE
            )
        cli_console.styled_message(".\n")

    def _generate_summary_renderables(self) -> List[Text]:
        total = self.imported_count + self.failed_count
        if total == 0:
            return [
                Text(
                    "No objects found matching the selection.",
                    style=styles.WARNING_STYLE,
                )
            ]

        imported_style = (
            styles.PASS_STYLE if self.imported_count > 0 else styles.WARNING_STYLE
        )
        renderables = [Text(f"{self.imported_count} imported", style=imported_style)]
        for count, label, style in (
            (self.not_supported_count, "not supported", styles.WARNING_STYLE),
            (self.not_visible_count, "not visible", styles.FAIL_STYLE),
            (self.other_failed_count, "failed", styles.FAIL_STYLE),
        ):
            if count:
                renderables.extend([Text(", "), Text(f"{count} {label}", style=style)])
        renderables.extend(
            [
                Text(" out of "),
                Text(f"{total}", style=styles.BOLD_STYLE),
                Text(" total."),
            ]
        )
        renderables.extend(
            Text(f" {reason}", style=styles.FAIL_STYLE)
            for reason in self._failure_reasons()
        )
        return renderables

    def _is_success(self) -> bool:
        if self._failure_reasons():
            return False
        return self.imported_count > 0 or self.failed_count == 0

    def _failure_reasons(self) -> List[str]:
        """Why the import fails beyond the counts: a hidden scope location or a
        listed object that wasn't imported."""
        reasons = [
            f"{label} is not visible."
            for key, label in self._scope_locations.items()
            if key in self._not_visible_keys
        ]
        reasons.extend(
            f"{listed.object_type} {listed.name} was listed but not imported."
            for listed in self._listed_objects
            if not self._was_imported(listed)
        )
        return reasons

    def _was_imported(self, listed: ImportObject) -> bool:
        # The server doesn't return a listed object again when a scope already
        # returned it, so it is found by the key both share.
        return object_key(listed.object_type, listed.name) in self._imported_keys
