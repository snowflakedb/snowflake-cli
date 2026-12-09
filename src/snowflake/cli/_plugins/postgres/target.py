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

from dataclasses import dataclass
from typing import Optional
from urllib.parse import unquote, urlsplit

from snowflake.cli.api.exceptions import CliArgumentError

DEFAULT_PORT = 5432
DEFAULT_DATABASE = "postgres"
_SCHEMES = ("postgres", "postgresql")


@dataclass(frozen=True)
class UrlParts:
    host: Optional[str] = None
    port: Optional[int] = None
    database: Optional[str] = None
    username: Optional[str] = None
    password: Optional[str] = None


@dataclass(frozen=True)
class PostgresTarget:
    host: str
    port: int
    database: str
    username: Optional[str]
    password: Optional[str]


def parse_url(url: str) -> UrlParts:
    """Parse a full or partial Postgres URL.

    Error messages never include the URL, because it may hold a password.
    """
    raw = url.strip()
    if "://" not in raw:
        raw = f"postgres://{raw}"
    try:
        parts = urlsplit(raw)
        port = parts.port
    except ValueError:
        raise CliArgumentError(
            "The URL is not valid. Use postgres://user:password@host:5432/database "
            "or just a host name."
        ) from None
    if parts.scheme.lower() not in _SCHEMES:
        raise CliArgumentError(
            "The URL scheme must be postgres or postgresql. Remove the scheme to "
            "pass just a host name."
        )
    return UrlParts(
        host=parts.hostname or None,
        port=port,
        database=unquote(parts.path.lstrip("/")) or None,
        username=unquote(parts.username) if parts.username else None,
        password=unquote(parts.password) if parts.password else None,
    )


def build_target(
    url: UrlParts,
    host: Optional[str],
    port: Optional[int],
    database: Optional[str],
    username: Optional[str],
    password: Optional[str],
) -> PostgresTarget:
    """Combine URL parts and options. An option wins over the URL."""
    resolved_host = host or url.host
    if not resolved_host:
        raise CliArgumentError(
            "A host is required. Pass a URL, --pg-host, or --instance-name."
        )
    resolved_port = port if port is not None else url.port or DEFAULT_PORT
    if not 1 <= resolved_port <= 65535:
        raise CliArgumentError("The port must be between 1 and 65535.")
    return PostgresTarget(
        host=resolved_host,
        port=resolved_port,
        database=database or url.database or DEFAULT_DATABASE,
        username=username or url.username,
        password=password or url.password,
    )
