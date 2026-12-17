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

``object_key`` gives the key a listed ``--object`` and a returned object are
compared by, since the server returns names as it resolves them.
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


@dataclass(frozen=True)
class ObjectKey:
    """The type and name of an object as Snowflake resolves them. ``arguments``
    is None for an object that isn't a procedure or function."""

    object_type: str
    name_parts: Tuple[str, ...]
    arguments: Optional[str] = None


def object_key(object_type: str, name: str) -> ObjectKey:
    """The type and name of an object as Snowflake resolves them.

    The type is upper case. Unquoted name parts are upper case and quoted parts
    are kept as written, without the quotes. The argument types of a procedure
    or function are named the way the server returns them (INT is NUMBER,
    STRING is VARCHAR, and a length or precision is dropped); they are None
    for other objects.
    """
    parts: List[str] = []
    current: List[str] = []
    arguments: Optional[str] = None
    quoted = False
    for index, char in enumerate(name):
        if char == '"':
            quoted = not quoted
        if not quoted and char == "(":
            arguments = _resolve_arguments(name[index:])
            break
        if not quoted and char == ".":
            parts.append("".join(current))
            current = []
        else:
            current.append(char)
    parts.append("".join(current))
    return ObjectKey(
        object_type="_".join(object_type.upper().split()),
        name_parts=tuple(_resolve_identifier(part) for part in parts),
        arguments=arguments,
    )


def _resolve_identifier(part: str) -> str:
    part = part.strip()
    if len(part) > 1 and part.startswith('"') and part.endswith('"'):
        return part[1:-1].replace('""', '"')
    return part.upper()


# Data type synonyms, by the name the server returns for them.
_TYPE_SYNONYMS = {
    synonym: name
    for name, synonyms in {
        "NUMBER": "DECIMAL DEC NUMERIC INT INTEGER BIGINT SMALLINT TINYINT BYTEINT",
        "FLOAT": "FLOAT4 FLOAT8 DOUBLE REAL",
        "VARCHAR": "CHAR CHARACTER NCHAR STRING TEXT NVARCHAR NVARCHAR2",
        "BINARY": "VARBINARY",
        "TIMESTAMP_NTZ": "DATETIME TIMESTAMP TIMESTAMPNTZ",
        "TIMESTAMP_LTZ": "TIMESTAMPLTZ",
        "TIMESTAMP_TZ": "TIMESTAMPTZ",
    }.items()
    for synonym in synonyms.split()
}
_TYPE_SYNONYMS.update(
    {
        "DOUBLE PRECISION": "FLOAT",
        "CHAR VARYING": "VARCHAR",
        "NCHAR VARYING": "VARCHAR",
        "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP_NTZ",
        "TIMESTAMP WITH LOCAL TIME ZONE": "TIMESTAMP_LTZ",
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMP_TZ",
    }
)
# Types whose parameters are part of the type, like VECTOR(FLOAT, 3).
_PARAMETERIZED_TYPES = {"ARRAY", "MAP", "OBJECT", "VECTOR"}


def _resolve_arguments(arguments: str) -> str:
    """``(int, string)`` as ``(NUMBER,VARCHAR)``."""
    inner = arguments.strip()[1:-1]
    return "(" + ",".join(_resolve_type(t) for t in _split_top_level(inner)) + ")"


def _resolve_type(data_type: str) -> str:
    data_type = " ".join(data_type.split()).upper()
    base, _, parameters = data_type.partition("(")
    base = base.strip()
    base = _TYPE_SYNONYMS.get(base, base)
    if base not in _PARAMETERIZED_TYPES or not parameters:
        return base
    parameters = parameters.rstrip()[:-1]
    if base == "VECTOR":
        resolved = [p.strip() for p in _split_top_level(parameters)]
    elif base == "OBJECT":
        resolved = []
        for field in _split_top_level(parameters):
            field_name, _, field_type = field.strip().partition(" ")
            resolved.append(f"{field_name} {_resolve_type(field_type)}")
    else:
        resolved = [_resolve_type(p) for p in _split_top_level(parameters)]
    return f"{base}({','.join(resolved)})"


def _split_top_level(text: str) -> List[str]:
    """Split on the commas that are not inside parentheses."""
    items: List[str] = []
    depth = 0
    current: List[str] = []
    for char in text:
        depth += {"(": 1, ")": -1}.get(char, 0)
        if char == "," and depth == 0:
            items.append("".join(current))
            current = []
        else:
            current.append(char)
    if current or items:
        items.append("".join(current))
    return [item for item in items if item.strip()]
