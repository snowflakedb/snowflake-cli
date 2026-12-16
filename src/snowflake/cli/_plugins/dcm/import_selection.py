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
"""Builds the selection argument of ``SYSTEM$DDL_TO_DCM_DEFINITIONS`` for ``snow dcm import``.

A ``--scope`` value is ``DATABASE[.SCHEMA]`` followed by ``,type=TYPE`` for
each type to import from it; without a type, every type is imported. Each
``--scope`` is sent as one scope in ``scopes`` and each ``--object`` as one
object in ``objects``, together or alone. The server imports an object that
more than one of them selects only once.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.project.util import VALID_IDENTIFIER_REGEX

_LOCATION_PATTERN = re.compile(
    rf"(?P<database>{VALID_IDENTIFIER_REGEX})"
    rf"(?:\.(?P<schema>{VALID_IDENTIFIER_REGEX}))?"
)
_TYPE_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SCOPE_FORMAT = (
    "Expected format DATABASE[.SCHEMA][,type=TYPE]... "
    "(for example, MY_DB, MY_DB.PUBLIC, or MY_DB.PUBLIC,type=TABLE,type=VIEW)."
)


@dataclass(frozen=True)
class ImportScope:
    """One ``--scope``. ``schema`` is None when every schema is selected, and
    ``types`` is empty when every type is selected."""

    database: str
    schema: Optional[str] = None
    types: Tuple[str, ...] = ()


@dataclass(frozen=True)
class ImportObject:
    """One ``--object``."""

    object_type: str
    name: str


@dataclass(frozen=True)
class ImportSelection:
    scopes: Tuple[ImportScope, ...] = ()
    objects: Tuple[ImportObject, ...] = ()

    def to_json(self) -> Dict[str, Any]:
        """The selection as ``SYSTEM$DDL_TO_DCM_DEFINITIONS`` takes it."""
        selection: Dict[str, Any] = {}
        if self.scopes:
            selection["scopes"] = [_scope_to_json(scope) for scope in self.scopes]
        if self.objects:
            selection["objects"] = [
                {"type": obj.object_type, "name": obj.name} for obj in self.objects
            ]
        return selection


def build_selection(
    scopes: Optional[List[str]] = None,
    objects: Optional[List[str]] = None,
) -> ImportSelection:
    """Validate the selection flags and build the selection."""
    if not scopes and not objects:
        raise CliError(
            "At least one --scope or --object must be provided (for example, "
            "--scope MY_DB or --object TABLE:MY_DB.PUBLIC.MY_TABLE)."
        )
    return ImportSelection(
        scopes=tuple(_parse_scope(value) for value in scopes or []),
        objects=tuple(_parse_object_spec(spec) for spec in objects or []),
    )


def _scope_to_json(scope: ImportScope) -> Dict[str, Any]:
    entry: Dict[str, Any] = {"database": scope.database}
    if scope.schema is not None:
        entry["schemas"] = [scope.schema]
    if scope.types:
        entry["types"] = list(scope.types)
    return entry


def _parse_scope(value: str) -> ImportScope:
    location, *qualifiers = _split_outside_quotes(value)
    match = _LOCATION_PATTERN.fullmatch(location)
    if match is None:
        raise CliError(f"Invalid --scope value '{value}'. {_SCOPE_FORMAT}")

    types: List[str] = []
    for qualifier in qualifiers:
        key, separator, type_name = qualifier.partition("=")
        type_name = type_name.strip()
        if (
            not separator
            or key.strip().lower() != "type"
            or not _TYPE_PATTERN.fullmatch(type_name)
        ):
            raise CliError(
                f"Invalid --scope value '{value}': '{qualifier}' is not "
                f"type=TYPE. {_SCOPE_FORMAT}"
            )
        if type_name.upper() not in types:
            types.append(type_name.upper())
    return ImportScope(
        database=match.group("database"),
        schema=match.group("schema"),
        types=tuple(types),
    )


def _split_outside_quotes(value: str) -> List[str]:
    """Split on the commas that are not inside a quoted identifier."""
    items: List[str] = []
    current: List[str] = []
    quoted = False
    for char in value:
        if char == '"':
            quoted = not quoted
        if char == "," and not quoted:
            items.append("".join(current).strip())
            current = []
        else:
            current.append(char)
    items.append("".join(current).strip())
    return items


def _parse_object_spec(spec: str) -> ImportObject:
    type_part, separator, name_part = spec.partition(":")
    object_type = type_part.strip()
    object_name = name_part.strip()
    # The type is checked so that a name with a quoted colon and no type,
    # like DB.PUBLIC."A:B", isn't read as type DB.PUBLIC."A.
    if not separator or not _TYPE_PATTERN.fullmatch(object_type) or not object_name:
        raise CliError(
            f"Invalid --object value '{spec}'. Expected format TYPE:NAME "
            "(for example, TABLE:DB.SCHEMA.MY_TABLE)."
        )
    return ImportObject(object_type=object_type, name=object_name)
