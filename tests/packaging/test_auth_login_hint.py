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
"""The ``snow auth login`` hint in the macOS, .deb and Windows installers.

install.sh and the RPM scripts are covered in test_managed_install.py and
test_rpm_package_scripts.py.
"""

from __future__ import annotations

import re
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from tests.packaging.auth_login_hint import assert_has_hint, assert_no_hint

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGING = REPO_ROOT / "scripts" / "packaging"
CONCLUSION_HTML = PACKAGING / "macos" / "Resources" / "snowflake-cli_get_started.html"
UBUNTU_AFTER_INSTALL = PACKAGING / "ubuntu" / "after_install.sh"
CENTOS_AFTER_INSTALL = PACKAGING / "centos" / "after_install.sh"
INSTALL_SH = PACKAGING / "snowflake-managed" / "install.sh"

requires_posix_shell = pytest.mark.skipif(
    sys.platform == "win32", reason=".deb scripts are bash and run on Linux"
)


def test_macos_conclusion_screen_shows_hint():
    html = CONCLUSION_HTML.read_text(encoding="utf-8")

    assert_has_hint(html)
    assert html.isascii()


def test_macos_conclusion_screen_keeps_connection_steps():
    html = CONCLUSION_HTML.read_text(encoding="utf-8")

    assert "snow connection add" in html
    assert "snow connection test" in html


def test_macos_conclusion_screen_promotes_auth_login_over_connection_add():
    html = CONCLUSION_HTML.read_text(encoding="utf-8")

    assert html.index("snow auth login") < html.index("snow connection add")
    # The classic steps stay, as the alternative.
    assert "by hand" in html


def _shell_hint(path: Path) -> str:
    match = re.search(
        r"cat <<'EOF' \|\| true\n(.*?)\nEOF\n",
        path.read_text(encoding="utf-8"),
        flags=re.DOTALL,
    )
    assert match, f"no hint heredoc in {path}"
    return match.group(1)


def test_shell_installers_print_identical_hint():
    hints = {
        path.name: _shell_hint(path)
        for path in (INSTALL_SH, UBUNTU_AFTER_INSTALL, CENTOS_AFTER_INSTALL)
    }
    # install.sh sits inside a function, so compare after trimming.
    texts = {name: hint.strip() for name, hint in hints.items()}

    assert len(set(texts.values())) == 1, texts
    assert_has_hint(next(iter(texts.values())))


def test_shell_hint_names_the_command_before_the_flag_and_ends_with_usage():
    hint = _shell_hint(UBUNTU_AFTER_INSTALL).strip()

    assert hint.index("snow auth login") < hint.index("ENABLE_AUTH_COMMANDS")
    assert hint.splitlines()[-1].strip() == "snow auth login <account>"


def _deb_script(tmp_path: Path, link: Path) -> Path:
    source = UBUNTU_AFTER_INSTALL.read_text(encoding="utf-8")
    old = "SNOWFLAKE_CLI_LINK=/usr/local/bin/snow"
    assert old in source
    path = tmp_path / "after_install.sh"
    path.write_text(
        source.replace(old, "SNOWFLAKE_CLI_LINK=" + shlex.quote(str(link)), 1),
        encoding="utf-8",
        newline="\n",
    )
    path.chmod(0o755)
    return path


@requires_posix_shell
def test_deb_after_install_prints_hint_and_creates_symlink(tmp_path: Path):
    link = tmp_path / "snow"
    script = _deb_script(tmp_path, link)

    result = subprocess.run(
        ["bash", str(script)], check=True, capture_output=True, text=True
    )

    assert_has_hint(result.stdout)
    assert link.is_symlink()
    assert link.readlink() == Path("/usr/lib/snowflake/snowflake-cli/snow")


@requires_posix_shell
def test_deb_after_install_succeeds_when_stdout_is_closed(tmp_path: Path):
    link = tmp_path / "snow"
    script = _deb_script(tmp_path, link)

    result = subprocess.run(
        f"bash {shlex.quote(str(script))} >&-", shell=True, check=False
    )

    assert result.returncode == 0
    assert link.is_symlink()


def _windows_installer_sources() -> list[Path]:
    win = PACKAGING / "win"
    sources = [path for path in win.iterdir() if path.suffix not in {".ico", ".png"}]
    sources.append(PACKAGING / "snowflake-managed" / "install.ps1")
    return sources


def test_windows_installer_sources_are_found():
    names = {path.name for path in _windows_installer_sources()}

    assert {"snowflake_cli.wxs", "snowflake_cli_en-us.wxl", "install.ps1"} <= names
    assert "snowflake_cli_exitdlg.wxs" in names


@pytest.mark.parametrize(
    "path", _windows_installer_sources(), ids=lambda path: path.name
)
def test_windows_installer_sources_do_not_mention_auth_login(path: Path):
    assert_no_hint(path.read_text(encoding="utf-8"))
