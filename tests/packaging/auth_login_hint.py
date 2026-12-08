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
"""Shared expectations for the post-install ``snow auth login`` hint."""

from __future__ import annotations

# Every installer channel that shows the hint must contain each fragment.
HINT_FRAGMENTS = (
    "snow auth login",
    "browser",
    "public preview",
    "ENABLE_AUTH_COMMANDS",
    "SNOWFLAKE_CLI_FEATURES_ENABLE_AUTH_COMMANDS=true",
    "[cli.features]",
    "enable_auth_commands = true",
    "config.toml",
)


def assert_has_hint(text: str, *, times: int = 1) -> None:
    for fragment in HINT_FRAGMENTS:
        assert fragment in text, f"missing {fragment!r} in:\n{text}"
    assert text.count("public preview") == times, text
    # install.sh prints non-ASCII spinner marks before the hint, which is last.
    assert text[text.index("snow auth login") :].isascii()


def assert_no_hint(text: str) -> None:
    lowered = text.lower()
    assert "auth login" not in lowered
    assert "enable_auth_commands" not in lowered
