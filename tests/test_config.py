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

import io
import os
import sys
import warnings
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from unittest import mock

import pytest
from click import ClickException
from snowflake.cli.api.cli_global_context import fork_cli_context
from snowflake.cli.api.config import (
    AIR_GAPPED_KEY,
    CLI_SECTION,
    IGNORE_NEW_VERSION_WARNING_KEY,
    ConfigFileTooWidePermissionsError,
    ConnectionConfig,
    _initialise_config,
    apply_stdout_encoding,
    config_init,
    get_config_section,
    get_config_value,
    get_config_value_without_env,
    get_connection_dict,
    get_default_connection_dict,
    get_encoding_diagnostics,
    get_env_variable_name,
    get_file_io_encoding,
    get_stdout_encoding,
    get_subprocess_encoding,
    is_air_gapped,
    restrict_owned_default_config_files,
    set_config_value,
    take_upgrade_restricted_paths,
)
from snowflake.cli.api.exceptions import (
    InvalidConnectionConfigurationError,
    MissingConfigurationError,
)
from snowflake.cli.api.feature_flags import FeatureFlag

from tests.testing_utils.files_and_dirs import assert_file_permissions_are_strict
from tests_common import IS_WINDOWS
from tests_common.feature_flag_utils import with_feature_flags


def test_fresh_config_does_not_persist_air_gapped_from_env(monkeypatch):
    from snowflake.cli.api.utils.path_utils import path_resolver

    from tests.conftest import clean_logging_handlers

    env_name = get_env_variable_name(CLI_SECTION, key=AIR_GAPPED_KEY)
    monkeypatch.setenv(env_name, "true")
    monkeypatch.delenv(
        get_env_variable_name(CLI_SECTION, key=IGNORE_NEW_VERSION_WARNING_KEY),
        raising=False,
    )
    with TemporaryDirectory() as tmp_dir:
        config_file = Path(path_resolver(tmp_dir)) / "config.toml"
        try:
            config_init(config_file)
            written = config_file.read_text(encoding="utf-8")
            assert "air_gapped = false" in written
            assert "ignore_new_version_warning = false" in written
            assert is_air_gapped() is True
            monkeypatch.delenv(env_name, raising=False)
            assert is_air_gapped() is False
        finally:
            clean_logging_handlers()


def test_air_gapped_from_toml_without_env(monkeypatch):
    from snowflake.cli.api.utils.path_utils import path_resolver

    from tests.conftest import clean_logging_handlers

    monkeypatch.delenv(
        get_env_variable_name(CLI_SECTION, key=AIR_GAPPED_KEY), raising=False
    )
    with TemporaryDirectory() as tmp_dir:
        config_file = Path(path_resolver(tmp_dir)) / "config.toml"
        try:
            config_file.parent.mkdir(parents=True, exist_ok=True)
            config_file.write_text("[cli]\nair_gapped = true\n", encoding="utf-8")
            config_file.chmod(0o600)
            config_init(config_file)
            assert is_air_gapped() is True
        finally:
            clean_logging_handlers()


def test_empty_config_file_is_created_if_not_present():
    from snowflake.cli.api.utils.path_utils import path_resolver

    from tests.conftest import clean_logging_handlers

    with TemporaryDirectory() as tmp_dir:
        resolved_tmp_dir = path_resolver(tmp_dir)
        config_file = Path(resolved_tmp_dir) / "sub" / "config.toml"
        assert config_file.exists() is False

        try:
            config_init(config_file)
            assert config_file.exists() is True
            assert_file_permissions_are_strict(config_file)
        finally:
            clean_logging_handlers()


@mock.patch.dict(os.environ, {}, clear=True)
def test_get_connection_from_file(test_snowcli_config):
    config_init(test_snowcli_config)

    assert get_connection_dict("full") == {
        "account": "dev_account",
        "user": "dev_user",
        "host": "dev_host",
        "port": 8000,
        "protocol": "dev_protocol",
        "role": "dev_role",
        "schema": "dev_schema",
        "database": "dev_database",
        "warehouse": "dev_warehouse",
    }


@mock.patch.dict(
    os.environ,
    {
        "SNOWFLAKE_CONNECTIONS_DEFAULT_DATABASE": "database_foo",
        "SNOWFLAKE_CONNECTIONS_DEFAULT_WAREHOUSE": "large",
        "SNOWFLAKE_CONNECTIONS_DEFAULT_ACCOUNT": "my_account_123",
        "SNOWFLAKE_CONNECTIONS_DEFAULT_PASSWORD": "my_pass",
    },
    clear=True,
)
def test_environment_variables_override_configuration_value(test_snowcli_config):
    config_init(test_snowcli_config)

    assert get_connection_dict("default") == {
        "database": "database_foo",
        "schema": "test_public",
        "role": "test_role",
        "warehouse": "large",
        "account": "my_account_123",
        "password": "my_pass",
    }


@mock.patch.dict(
    os.environ,
    {
        "SNOWFLAKE_CONNECTIONS_EMPTY_ACCOUNT": "some_account",
        "SNOWFLAKE_CONNECTIONS_EMPTY_DATABASE": "test_database",
        "SNOWFLAKE_CONNECTIONS_EMPTY_WAREHOUSE": "large",
    },
    clear=True,
)
def test_environment_variables_works_if_config_value_not_present(test_snowcli_config):
    config_init(test_snowcli_config)

    assert get_connection_dict("empty") == {
        "account": "some_account",
        "database": "test_database",
        "warehouse": "large",
    }


def test_legacy_pkce_key_is_normalized(config_file):
    config_content = """
[connections.test]
account = "legacy"
oatuh_enable_pkce = true
"""
    with config_file(config_content) as cfg:
        config_init(cfg)

        conn = get_connection_dict("test")

        assert conn["account"] == "legacy"
        assert conn["oauth_enable_pkce"] is True
        assert "oatuh_enable_pkce" not in conn


@mock.patch.dict(
    os.environ,
    {
        "SNOWFLAKE_CONNECTIONS_DEFAULT_WAREHOUSE": "large",
        "SNOWFLAKE_CONNECTIONS_EMPTY_ACCOUNT": "some_account",
        "SNOWFLAKE_CONNECTIONS_FULL_DATABASE": "test_database",
    },
    clear=True,
)
def test_get_all_connections(test_snowcli_config):
    config_init(test_snowcli_config)

    assert get_config_section("connections") == {
        "default": {
            "database": "db_for_test",
            "role": "test_role",
            "schema": "test_public",
            "warehouse": "large",
            "password": "dummy_password",
        },
        "empty": {"account": "some_account"},
        "full": {
            "account": "dev_account",
            "database": "test_database",
            "host": "dev_host",
            "port": 8000,
            "protocol": "dev_protocol",
            "role": "dev_role",
            "schema": "dev_schema",
            "user": "dev_user",
            "warehouse": "dev_warehouse",
        },
        "no_private_key": {
            "authenticator": "SNOWFLAKE_JWT",
        },
        "private_key_file": {
            "authenticator": "SNOWFLAKE_JWT",
            "private_key_file": "/private/key",
        },
        "private_key_path": {
            "authenticator": "SNOWFLAKE_JWT",
            "private_key_path": "/private/key",
        },
        "test_connections": {"user": "python"},
        "jwt": {
            "account": "testing_account",
            "authenticator": "SNOWFLAKE_JWT",
            "private_key_file": "/private/key",
            "user": "jdoe",
        },
        "wif": {
            "workload_identity_provider": "GCP",
        },
        "wif_oidc": {
            "workload_identity_provider": "OIDC",
            "token": "my-oidc-config-token",
        },
    }


@mock.patch("snowflake.cli.api.config.get_config_section")
def test_create_default_config_if_not_exists_with_proper_permissions(
    mock_get_config_section,
):
    from snowflake.cli.api.utils.path_utils import path_resolver

    from tests.conftest import clean_logging_handlers

    mock_get_config_section.return_value = {}
    with TemporaryDirectory() as tmp_dir:
        resolved_tmp_dir = path_resolver(tmp_dir)
        config_path = Path(f"{resolved_tmp_dir}/snowflake/config.toml")

        try:
            config_init(config_path)

            assert config_path.exists()
            assert_file_permissions_are_strict(config_path.parent)
            assert_file_permissions_are_strict(config_path)
        finally:
            clean_logging_handlers()


@pytest.mark.skipif(not IS_WINDOWS, reason="Windows ACL test")
def test_initialise_config_restricts_new_dir_permissions_on_windows(tmp_path):
    config_dir = tmp_path / "snowflake"
    config_file = config_dir / "config.toml"
    # Widen tmp_path with (OI)(CI) so config_dir inherits wide ACLs when created.
    # config_dir does not exist yet — _initialise_config creates and restricts it.
    _windows_grant_permissions("(OI)(CI)F", tmp_path)
    with (
        mock.patch("snowflake.cli.api.config._initialise_cli_section"),
        mock.patch("snowflake.cli.api.config._initialise_logs_section"),
        mock.patch("snowflake.cli.api.config.get_config_manager"),
    ):
        _initialise_config(config_file)
    assert_file_permissions_are_strict(config_dir)


@pytest.mark.skipif(not IS_WINDOWS, reason="Windows ACL test")
def test_initialise_config_restricts_new_file_permissions_on_windows(tmp_path):
    config_dir = tmp_path / "snowflake"
    config_file = config_dir / "config.toml"
    # Pre-create config_dir with wide inheritable ACLs so config_file inherits
    # them on touch(). parent_existed=True so the dir restriction is skipped,
    # isolating the file restriction path.
    config_dir.mkdir()
    _windows_grant_permissions("(OI)(CI)F", config_dir)
    with (
        mock.patch("snowflake.cli.api.config._initialise_cli_section"),
        mock.patch("snowflake.cli.api.config._initialise_logs_section"),
        mock.patch("snowflake.cli.api.config.get_config_manager"),
    ):
        _initialise_config(config_file)
    assert_file_permissions_are_strict(config_file)


@mock.patch.dict(
    os.environ,
    {
        "SNOWFLAKE_CONNECTIONS_DEFAULT_ACCOUNT": "default_account",
    },
    clear=True,
)
def test_default_connection_with_overwritten_values(test_snowcli_config):
    config_init(test_snowcli_config)

    assert get_default_connection_dict() == {
        "database": "db_for_test",
        "role": "test_role",
        "schema": "test_public",
        "warehouse": "xs",
        "password": "dummy_password",
        "account": "default_account",
    }


@pytest.mark.filterwarnings("ignore:Bad owner or permissions")
def test_not_found_default_connection(test_root_path):
    config_init(Path(test_root_path / "empty_config.toml"))
    with pytest.raises(MissingConfigurationError) as ex:
        get_default_connection_dict()

    assert (
        ex.value.message
        == "Couldn't find connection for default connection `default`. Specify connection name or configure default connection."
    )


@pytest.mark.filterwarnings("ignore:Bad owner or permissions")
@mock.patch.dict(
    os.environ,
    {
        "SNOWFLAKE_DEFAULT_CONNECTION_NAME": "not_existed_connection",
    },
    clear=True,
)
def test_not_found_default_connection_from_evn_variable(test_root_path):
    config_init(Path(test_root_path / "empty_config.toml"))
    with pytest.raises(MissingConfigurationError) as ex:
        get_default_connection_dict()

    assert (
        ex.value.message
        == "Couldn't find connection for default connection `not_existed_connection`. Specify connection name or configure default connection."
    )


def test_correct_updates_of_connections_on_setting_default_connection(
    test_snowcli_config, snowflake_home
):
    with fork_cli_context() as ctx:
        config = test_snowcli_config
        connections_toml = snowflake_home / "connections.toml"
        connections_toml.write_text(
            """[asdf_a]
        database = "asdf_a_database"
        user = "asdf_a"
        account = "asdf_a"
        
        [asdf_b]
        database = "asdf_b_database"
        user = "asdf_b"
        account = "asdf_b"
        """
        )

        ctx.config_file_override = config
        config_init(None)
        set_config_value(path=["default_connection_name"], value="asdf_b")

        config_manager = ctx.config_manager

        def assert_correct_connections_loaded():
            assert config_manager["default_connection_name"] == "asdf_b"
            assert config_manager["connections"] == {
                "asdf_a": {
                    "database": "asdf_a_database",
                    "user": "asdf_a",
                    "account": "asdf_a",
                },
                "asdf_b": {
                    "database": "asdf_b_database",
                    "user": "asdf_b",
                    "account": "asdf_b",
                },
            }

        # assert correct connections in memory after setting default connection name
        assert_correct_connections_loaded()

        with open(connections_toml) as f:
            connection_toml_content = f.read()
            assert (
                connection_toml_content.count("asdf_a") == 4
            )  # connection still exists in connections.toml
            assert (
                connection_toml_content.count("asdf_b") == 4
            )  # connection still exists in connections.toml
            assert (
                connection_toml_content.count("jwt") == 0
            )  # connection from config.toml isn't copied to connections.toml
        with open(config) as f:
            config_toml_content = f.read()
            assert (
                config_toml_content.count("asdf_a") == 0
            )  # connection from connections.toml isn't copied to config.toml
            assert (
                config_toml_content.count("asdf_b") == 1
            )  # only default_config_name setting, connection from connections.toml isn't copied to config.toml
            assert (
                config_toml_content.count("connections.full") == 1
            )  # connection wasn't erased from config.toml
            assert (
                config_toml_content.count("connections.jwt") == 1
            )  # connection wasn't erased from config.toml
            assert (
                config_toml_content.count("dummy_flag = true") == 1
            )  # other settings are not erased

        config_init(None)
        assert_correct_connections_loaded()


def test_correct_updates_of_connections_on_setting_default_connection_for_empty_config_file(
    config_file, snowflake_home, config_manager
):
    with config_file() as config:
        connections_toml = snowflake_home / "connections.toml"
        connections_toml.write_text(
            """[asdf_a]
        database = "asdf_a_database"
        user = "asdf_a"
        account = "asdf_a"
        
        [asdf_b]
        database = "asdf_b_database"
        user = "asdf_b"
        account = "asdf_b"
        """
        )
        config_init(config)
        set_config_value(path=["default_connection_name"], value="asdf_b")

        def assert_correct_connections_loaded():
            assert config_manager["default_connection_name"] == "asdf_b"
            assert config_manager["connections"] == {
                "asdf_a": {
                    "database": "asdf_a_database",
                    "user": "asdf_a",
                    "account": "asdf_a",
                },
                "asdf_b": {
                    "database": "asdf_b_database",
                    "user": "asdf_b",
                    "account": "asdf_b",
                },
            }

        # assert correct connections in memory after setting default connection name
        assert_correct_connections_loaded()

        with open(connections_toml) as f:
            connection_toml_content = f.read()
            assert (
                connection_toml_content.count("asdf_a") == 4
            )  # connection still exists in connections.toml
            assert (
                connection_toml_content.count("asdf_b") == 4
            )  # connection still exists in connections.toml
            assert (
                connection_toml_content.count("jwt") == 0
            )  # connection from config.toml isn't copied to connections.toml
        with open(config) as f:
            config_toml_content = f.read()
            assert (
                config_toml_content.count("asdf_a") == 0
            )  # connection from connections.toml isn't copied to config.toml
            assert (
                config_toml_content.count("asdf_b") == 1
            )  # only default_config_name setting, connection from connections.toml isn't copied to config.toml
            assert (
                config_toml_content.count("connections.full") == 0
            )  # connection wasn't erased from config.toml
            assert (
                config_toml_content.count("connections.jwt") == 0
            )  # connection wasn't erased from config.toml
            assert (
                config_toml_content.count("dummy_flag = true") == 0
            )  # other settings are not erased

        config_init(config)
        assert_correct_connections_loaded()


def test_connections_toml_override_config_toml(
    test_snowcli_config, snowflake_home, config_manager
):
    connections_toml = snowflake_home / "connections.toml"
    connections_toml.write_text(
        """[default]
    database = "overridden_database"
    """
    )
    config_init(test_snowcli_config)

    # Both legacy and config_ng: Only connections from connections.toml are present
    # connections.toml REPLACES config.toml connections (not merge)
    assert get_default_connection_dict() == {"database": "overridden_database"}
    assert config_manager["connections"] == {
        "default": {"database": "overridden_database"}
    }


parametrize_chmod_writable = pytest.mark.parametrize(
    "chmod",
    [
        0o777,
        0o770,
        0o722,
        0o720,
        0o702,
        0o677,
        0o670,
        0o622,
        0o620,
        0o602,
    ],
)
parametrize_chmod_readable = pytest.mark.parametrize(
    "chmod",
    [
        0o744,
        0o740,
        0o704,
        0o644,
        0o640,
        0o604,
    ],
)
parametrize_icacls = pytest.mark.parametrize("permissions", ["F", "R", "RX", "M", "W"])


def _windows_grant_permissions(permissions: str, file: Path) -> None:
    import subprocess

    result = subprocess.run(
        ["icacls", str(file), "/GRANT", f"Everyone:{permissions}"],
        text=True,
        capture_output=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@parametrize_chmod_writable
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_writable_permissions_on_default_config_file_causes_error(
    snowflake_home: Path, chmod
):
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(chmod)

    with pytest.raises(ConfigFileTooWidePermissionsError) as error:
        config_init(None)
    assert "config.toml has too wide permissions" in error.value.message


@parametrize_chmod_readable
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_readable_permissions_on_default_config_file_causes_error(
    snowflake_home: Path, chmod
):
    """Readable-by-others default config raises when no skip env var is set."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(chmod)

    with mock.patch.dict("os.environ", {}) as patched_env:
        patched_env.pop("SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", None)
        patched_env.pop("SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", None)
        with pytest.raises(ConfigFileTooWidePermissionsError) as error:
            config_init(None)
    assert "config.toml has too wide permissions" in error.value.message


@parametrize_icacls
@pytest.mark.skipif(not IS_WINDOWS, reason="Windows permission system test")
def test_too_wide_permissions_on_default_config_file_causes_warning_windows(
    snowflake_home: Path, permissions: str
):
    from tests.conftest import clean_logging_handlers

    config_path = snowflake_home / "config.toml"
    config_path.touch()
    _windows_grant_permissions(permissions, config_path)

    try:
        with pytest.warns(
            UserWarning,
            match=r"Unauthorized users have access to configuration file .*config\.toml",
        ):
            config_init(None)
    finally:
        clean_logging_handlers()


@pytest.mark.skipif(not IS_WINDOWS, reason="Windows permission system test")
def test_default_config_strict_permissions_no_warning_windows(snowflake_home: Path):
    from tests.conftest import clean_logging_handlers

    config_path = snowflake_home / "config.toml"
    config_path.touch()

    try:
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            config_init(None)
        permission_warnings = [
            warning for warning in w if "Unauthorized users" in str(warning.message)
        ]
        assert not permission_warnings
    finally:
        clean_logging_handlers()


@pytest.mark.parametrize(
    "chmod",
    [
        # Permissions that allow WRITE by group or others
        0o777,  # rwxrwxrwx
        0o770,  # rwxrwx---
        0o677,  # rw-rwxrwx
        0o670,  # rw-rwx---
        # Permissions that allow READ but not WRITE by group or others
        0o744,  # rwxr--r--
        0o740,  # rwxr-----
        0o704,  # rwx---r--
        0o644,  # rw-r--r--
        0o640,  # rw-r-----
        0o604,  # rw----r--
    ],
)
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_too_wide_permissions_on_custom_config_file_causes_warning(
    snowflake_home: Path, chmod
):
    """Custom config files with wide permissions should issue a warning for backwards compatibility."""
    with NamedTemporaryFile(suffix=".toml") as tmp:
        config_path = Path(tmp.name)
        config_path.chmod(chmod)
        with pytest.warns(UserWarning) as warning_list:
            config_init(config_file=config_path)
        warning_text = str(warning_list[0].message)
        assert f"Bad owner or permissions on {config_path}" in warning_text
        assert "chown" in warning_text
        assert "chmod 0600" in warning_text
        assert (
            "SNOWFLAKE_CLI_FEATURES_ENFORCE_STRICT_CONFIG_PERMISSIONS" in warning_text
        )
        assert "future versions" in warning_text


@parametrize_icacls
@pytest.mark.skipif(not IS_WINDOWS, reason="Windows permission system test")
def test_too_wide_permissions_on_custom_config_file_causes_warning_windows(permissions):
    import subprocess

    from snowflake.cli.api.utils.path_utils import path_resolver

    from tests.conftest import clean_logging_handlers

    with TemporaryDirectory() as tmp_dir:
        resolved_tmp_dir = path_resolver(tmp_dir)
        config_path = Path(resolved_tmp_dir) / "config.toml"
        config_path.touch()
        result = subprocess.run(
            ["icacls", str(config_path), "/GRANT", f"Everyone:{permissions}"],
            text=True,
            capture_output=True,
        )
        assert result.returncode == 0, result.stdout + result.stderr

        try:
            with pytest.warns(UserWarning) as warning_list:
                config_init(config_file=config_path)
            warning_text = str(warning_list[0].message)
            assert "Unauthorized users" in warning_text
            assert "Everyone" in warning_text
            assert str(config_path) in warning_text
            assert "/inheritance:r /grant" in warning_text
            assert ":(F)" in warning_text
        finally:
            clean_logging_handlers()


@pytest.mark.skipif(not IS_WINDOWS, reason="Windows permission system test")
def test_everyone_on_continuation_line_triggers_warning_windows():
    """
    icacls renders well-known SIDs such as Everyone without a domain prefix on
    indented continuation lines when they are not the first ACE in the DACL.
    This test controls the ACL explicitly to guarantee that layout
    """
    import subprocess

    from snowflake.cli.api.utils.path_utils import path_resolver

    from tests.conftest import clean_logging_handlers

    with TemporaryDirectory() as tmp_dir:
        resolved_tmp_dir = path_resolver(tmp_dir)
        config_path = Path(resolved_tmp_dir) / "config.toml"
        config_path.touch()

        # Build a controlled two-ACE DACL:
        #   1. Remove inherited ACEs and set Administrators as the only entry —
        #      icacls will place this on the file-path line.
        #   2. Add Everyone:R as a second entry — icacls renders it on an
        #      indented continuation line with no domain\ prefix:
        #        C:\...\config.toml BUILTIN\Administrators:(F)
        #                           Everyone:(R)
        result = subprocess.run(
            [
                "icacls",
                str(config_path),
                "/inheritance:r",
                "/GRANT",
                "BUILTIN\\Administrators:F",
            ],
            text=True,
            capture_output=True,
        )
        assert result.returncode == 0, result.stdout + result.stderr

        result = subprocess.run(
            ["icacls", str(config_path), "/GRANT", "Everyone:R"],
            text=True,
            capture_output=True,
        )
        assert result.returncode == 0, result.stdout + result.stderr

        try:
            with pytest.warns(
                UserWarning,
                match=r"Unauthorized users have access to configuration file .*",
            ):
                config_init(config_file=config_path)
        finally:
            clean_logging_handlers()


@parametrize_chmod_writable
@pytest.mark.skipif(condition=IS_WINDOWS, reason="Unix-based permission system test")
def test_writable_permissions_on_default_connections_file_causes_error(
    snowflake_home: Path, chmod
):
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    connections_path = snowflake_home / "connections.toml"
    connections_path.touch()
    connections_path.chmod(chmod)

    with pytest.raises(ConfigFileTooWidePermissionsError) as error:
        config_init(None)
    assert "connections.toml has too wide permissions" in error.value.message


@parametrize_chmod_readable
@pytest.mark.skipif(condition=IS_WINDOWS, reason="Unix-based permission system test")
def test_readable_permissions_on_default_connections_file_causes_error(
    snowflake_home: Path, chmod
):
    """Readable-by-others connections.toml raises when no skip env var is set."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    connections_path = snowflake_home / "connections.toml"
    connections_path.touch()
    connections_path.chmod(chmod)

    with mock.patch.dict("os.environ", {}) as patched_env:
        patched_env.pop("SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", None)
        patched_env.pop("SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", None)
        with pytest.raises(ConfigFileTooWidePermissionsError) as error:
            config_init(None)
    assert "connections.toml has too wide permissions" in error.value.message


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_restrict_owned_default_config_files_drops_group_and_other_bits(
    snowflake_home: Path,
):
    connections = snowflake_home / "connections.toml"
    config = snowflake_home / "config.toml"
    connections.write_text('password = "secret"\n', encoding="utf-8")
    config.write_text("", encoding="utf-8")
    connections.chmod(0o644)
    config.chmod(0o640)

    changed = restrict_owned_default_config_files()

    assert connections in changed
    assert config in changed
    assert_file_permissions_are_strict(connections)
    assert_file_permissions_are_strict(config)
    assert stat_mode(connections) == 0o600
    assert stat_mode(config) == 0o600


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_restrict_owned_default_config_files_leaves_strict_files(
    snowflake_home: Path,
):
    connections = snowflake_home / "connections.toml"
    connections.write_text("", encoding="utf-8")
    connections.chmod(0o600)

    assert restrict_owned_default_config_files() == []
    assert stat_mode(connections) == 0o600


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_restrict_owned_default_config_files_does_not_follow_symlink(
    snowflake_home: Path, tmp_path: Path
):
    target = tmp_path / "outside.toml"
    target.write_text('password = "secret"\n', encoding="utf-8")
    target.chmod(0o644)
    (snowflake_home / "connections.toml").symlink_to(target)

    assert restrict_owned_default_config_files() == []
    assert stat_mode(target) == 0o644


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
@pytest.mark.parametrize(
    "argv",
    [
        ["snow", "upgrade"],
        ["snow", "upgrade", "--dry-run"],
        ["snow", "--debug", "upgrade"],
        ["snow", "--config-file", "unused.toml", "upgrade"],
    ],
)
def test_config_init_restricts_owned_defaults_before_check_on_upgrade(
    snowflake_home: Path, monkeypatch, argv
):
    connections = snowflake_home / "connections.toml"
    connections.write_text("", encoding="utf-8")
    connections.chmod(0o644)
    monkeypatch.setattr(sys, "argv", argv)

    config_init(None)

    assert stat_mode(connections) == 0o600
    assert take_upgrade_restricted_paths() == [connections]


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
@pytest.mark.parametrize(
    "argv",
    [
        ["snow", "sql", "-q", "select 1"],
        ["snow", "--agent-args", "upgrade"],
    ],
)
def test_config_init_leaves_wide_default_permissions_for_other_commands(
    snowflake_home: Path, monkeypatch, argv
):
    connections = snowflake_home / "connections.toml"
    connections.write_text("", encoding="utf-8")
    connections.chmod(0o644)
    monkeypatch.setattr(sys, "argv", argv)

    with pytest.raises(ConfigFileTooWidePermissionsError):
        config_init(None)

    assert stat_mode(connections) == 0o644


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_restrict_owned_default_config_files_skips_other_owners(
    snowflake_home: Path, monkeypatch
):
    connections = snowflake_home / "connections.toml"
    connections.write_text("", encoding="utf-8")
    connections.chmod(0o644)
    monkeypatch.setattr(os, "getuid", lambda: connections.stat().st_uid + 1)

    assert restrict_owned_default_config_files() == []
    assert stat_mode(connections) == 0o644


def stat_mode(path: Path) -> int:
    return path.stat().st_mode & 0o777


@parametrize_icacls
@pytest.mark.skipif(condition=not IS_WINDOWS, reason="Windows permission system test")
def test_too_wide_permissions_on_default_connections_file_causes_warning_windows(
    snowflake_home: Path, permissions: str
):
    from tests.conftest import clean_logging_handlers

    config_path = snowflake_home / "config.toml"
    config_path.touch()
    connections_path = snowflake_home / "connections.toml"
    connections_path.touch()
    _windows_grant_permissions(permissions, connections_path)

    try:
        with pytest.warns(
            UserWarning,
            match=r"Unauthorized users have access to configuration file .*connections\.toml",
        ):
            config_init(None)
    finally:
        clean_logging_handlers()


def test_no_error_when_init_from_non_default_config(
    snowflake_home: Path, test_snowcli_config: Path
):
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(0o777)
    connections_path = snowflake_home / "connections.toml"
    connections_path.touch()
    connections_path.chmod(0o777)

    config_init(test_snowcli_config)


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
@with_feature_flags({FeatureFlag.ENFORCE_STRICT_CONFIG_PERMISSIONS: True})
def test_strict_permissions_flag_readable_causes_error(snowflake_home: Path):
    """With ENFORCE_STRICT_CONFIG_PERMISSIONS and no skip env var, readable-by-others raises."""
    with NamedTemporaryFile(suffix=".toml") as tmp:
        config_path = Path(tmp.name)
        config_path.chmod(0o644)  # Readable by group/others
        with mock.patch.dict("os.environ", {}) as patched_env:
            patched_env.pop("SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", None)
            patched_env.pop("SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", None)
            with pytest.raises(ConfigFileTooWidePermissionsError):
                config_init(config_file=config_path)


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
@with_feature_flags({FeatureFlag.ENFORCE_STRICT_CONFIG_PERMISSIONS: True})
def test_strict_permissions_flag_writable_causes_error(snowflake_home: Path):
    """When ENFORCE_STRICT_CONFIG_PERMISSIONS is enabled, writable-by-others causes error."""
    with NamedTemporaryFile(suffix=".toml") as tmp:
        config_path = Path(tmp.name)
        config_path.chmod(0o622)  # Writable by group/others
        with pytest.raises(ConfigFileTooWidePermissionsError) as error:
            config_init(config_file=config_path)
        assert "too wide permissions" in error.value.message


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
@with_feature_flags({FeatureFlag.ENFORCE_STRICT_CONFIG_PERMISSIONS: True})
def test_strict_permissions_flag_enabled_allows_strict_permissions(
    snowflake_home: Path,
):
    """When ENFORCE_STRICT_CONFIG_PERMISSIONS is enabled, strict permissions still work."""
    with NamedTemporaryFile(suffix=".toml") as tmp:
        config_path = Path(tmp.name)
        config_path.chmod(0o600)  # Only owner can read/write
        config_init(config_file=config_path)  # Should not raise


@pytest.mark.parametrize("invalid_value", ["notabool", "yesplease", "2", ""])
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_invalid_strict_permissions_flag_defaults_to_false(
    snowflake_home: Path, invalid_value
):
    """When ENFORCE_STRICT_CONFIG_PERMISSIONS has a non-boolean value, it defaults to False."""
    env_var = FeatureFlag.ENFORCE_STRICT_CONFIG_PERMISSIONS.env_variable()
    with mock.patch.dict("os.environ", {env_var: invalid_value}):
        with NamedTemporaryFile(suffix=".toml") as tmp:
            config_path = Path(tmp.name)
            config_path.chmod(0o644)  # Wide permissions
            with pytest.warns(UserWarning, match="Bad owner or permissions"):
                config_init(config_file=config_path)


# --- Permission relaxation via skip env vars ---
#
# By default a readable-by-others default config file raises. A connector skip
# env var (public SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION or SPCS-injected
# SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION) downgrades that error to a warning
# and lets the CLI proceed. Writable-by-others always raises regardless.


@parametrize_chmod_readable
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_skip_env_var_downgrades_readable_default_config_to_warning(
    snowflake_home: Path, chmod
):
    """SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION=true downgrades the readable error to a warning."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(chmod)

    with mock.patch.dict(
        "os.environ", {"SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "true"}
    ):
        with pytest.warns(UserWarning, match="Bad owner or permissions"):
            config_init(None)


@parametrize_chmod_readable
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_spcs_env_var_downgrades_readable_default_config_to_warning(
    snowflake_home: Path, chmod
):
    """SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION=true (SPCS-injected) downgrades the readable error to a warning."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(chmod)

    with mock.patch.dict(
        "os.environ", {"SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "true"}
    ) as patched_env:
        patched_env.pop("SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", None)
        with pytest.warns(UserWarning, match="Bad owner or permissions"):
            config_init(None)


@parametrize_chmod_readable
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_skip_env_var_downgrades_readable_default_connections_to_warning(
    snowflake_home: Path, chmod
):
    """Readable connections.toml is downgraded to a warning when the skip env var is set."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    connections_path = snowflake_home / "connections.toml"
    connections_path.touch()
    connections_path.chmod(chmod)

    with mock.patch.dict(
        "os.environ", {"SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "true"}
    ):
        with pytest.warns(UserWarning, match="Bad owner or permissions"):
            config_init(None)


@parametrize_chmod_readable
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_spcs_env_var_downgrades_readable_default_connections_to_warning(
    snowflake_home: Path, chmod
):
    """Readable connections.toml is downgraded to a warning when the SPCS env var is set."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    connections_path = snowflake_home / "connections.toml"
    connections_path.touch()
    connections_path.chmod(chmod)

    with mock.patch.dict(
        "os.environ", {"SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "true"}
    ) as patched_env:
        patched_env.pop("SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", None)
        with pytest.warns(UserWarning, match="Bad owner or permissions"):
            config_init(None)


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_skip_env_var_false_still_raises_on_readable_default_config(
    snowflake_home: Path,
):
    """SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION=false leaves the readable-by-others error in place."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(0o644)

    with mock.patch.dict(
        "os.environ", {"SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "false"}
    ) as patched_env:
        patched_env.pop("SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", None)
        with pytest.raises(ConfigFileTooWidePermissionsError):
            config_init(None)


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_spcs_env_var_false_still_raises_on_readable_default_config(
    snowflake_home: Path,
):
    """SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION=false leaves the readable-by-others error in place."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(0o644)

    with mock.patch.dict(
        "os.environ", {"SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "false"}
    ) as patched_env:
        patched_env.pop("SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", None)
        with pytest.raises(ConfigFileTooWidePermissionsError):
            config_init(None)


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_primary_skip_env_var_takes_precedence_over_spcs(
    snowflake_home: Path,
):
    """The public env var wins over the SPCS-injected one: primary=false raises even if SPCS=true."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(0o644)

    with mock.patch.dict(
        "os.environ",
        {
            "SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "false",
            "SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "true",
        },
    ):
        with pytest.raises(ConfigFileTooWidePermissionsError):
            config_init(None)


@parametrize_chmod_writable
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_skip_env_var_does_not_bypass_writable_default_config(
    snowflake_home: Path, chmod
):
    """Writable-by-others always raises, even with the skip env var set."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(chmod)

    with mock.patch.dict(
        "os.environ", {"SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "true"}
    ):
        with pytest.raises(ConfigFileTooWidePermissionsError):
            config_init(None)


@parametrize_chmod_writable
@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
def test_spcs_env_var_does_not_bypass_writable_default_connections(
    snowflake_home: Path, chmod
):
    """Writable-by-others connections.toml always raises, even with the SPCS env var set."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    connections_path = snowflake_home / "connections.toml"
    connections_path.touch()
    connections_path.chmod(chmod)

    with mock.patch.dict(
        "os.environ", {"SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "true"}
    ):
        with pytest.raises(ConfigFileTooWidePermissionsError):
            config_init(None)


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
@pytest.mark.parametrize("mode", [0o711, 0o710, 0o701, 0o611, 0o610, 0o601])
def test_execute_only_by_others_modes_cause_no_error_or_warning(
    snowflake_home: Path,
    mode: int,
):
    """Execute-only-by-others permissions are not flagged (matching connector behaviour)."""
    config_path = snowflake_home / "config.toml"
    config_path.touch()
    config_path.chmod(mode)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        config_init(None)  # No warning or error should be raised


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
@with_feature_flags({FeatureFlag.ENFORCE_STRICT_CONFIG_PERMISSIONS: True})
def test_custom_config_skip_env_var_downgrades_readable_to_warning_in_strict_mode(
    snowflake_home: Path,
):
    """With ENFORCE strict + skip env var, a readable custom config is downgraded to a warning."""
    with NamedTemporaryFile(suffix=".toml") as tmp:
        config_path = Path(tmp.name)
        config_path.chmod(0o644)

        with mock.patch.dict(
            "os.environ", {"SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "true"}
        ):
            with pytest.warns(UserWarning, match="Bad owner or permissions"):
                config_init(config_file=config_path)


@pytest.mark.skipif(IS_WINDOWS, reason="Unix-based permission system test")
@with_feature_flags({FeatureFlag.ENFORCE_STRICT_CONFIG_PERMISSIONS: True})
def test_custom_config_env_var_does_not_suppress_writable_error(
    snowflake_home: Path,
):
    """Writable-by-others still raises an error regardless of the skip env var."""
    with NamedTemporaryFile(suffix=".toml") as tmp:
        config_path = Path(tmp.name)
        config_path.chmod(0o622)

        with mock.patch.dict(
            "os.environ", {"SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION": "true"}
        ):
            with pytest.raises(ConfigFileTooWidePermissionsError):
                config_init(config_file=config_path)


@parametrize_icacls
@pytest.mark.skipif(not IS_WINDOWS, reason="Windows permission system test")
@with_feature_flags({FeatureFlag.ENFORCE_STRICT_CONFIG_PERMISSIONS: True})
def test_custom_config_enforce_strict_wide_permissions_warns_windows(
    snowflake_home: Path, permissions: str
):
    from snowflake.cli.api.utils.path_utils import path_resolver

    from tests.conftest import clean_logging_handlers

    with TemporaryDirectory() as tmp_dir:
        resolved_tmp_dir = path_resolver(tmp_dir)
        config_path = Path(resolved_tmp_dir) / "config.toml"
        config_path.touch()
        _windows_grant_permissions(permissions, config_path)

        try:
            with pytest.warns(
                UserWarning,
                match=r"Unauthorized users have access to configuration file .*",
            ):
                config_init(config_file=config_path)
        finally:
            clean_logging_handlers()


@pytest.mark.skipif(not IS_WINDOWS, reason="Windows permission system test")
@with_feature_flags({FeatureFlag.ENFORCE_STRICT_CONFIG_PERMISSIONS: True})
def test_custom_config_enforce_strict_strict_permissions_no_warning_windows(
    snowflake_home: Path,
):
    from snowflake.cli.api.utils.path_utils import path_resolver

    from tests.conftest import clean_logging_handlers

    with TemporaryDirectory() as tmp_dir:
        resolved_tmp_dir = path_resolver(tmp_dir)
        config_path = Path(resolved_tmp_dir) / "config.toml"
        config_path.touch()

        try:
            with warnings.catch_warnings(record=True) as w:
                warnings.simplefilter("always")
                config_init(config_file=config_path)
            permission_warnings = [
                warning for warning in w if "Unauthorized users" in str(warning.message)
            ]
            assert not permission_warnings
        finally:
            clean_logging_handlers()


@pytest.mark.skipif(not IS_WINDOWS, reason="Windows permission system test")
def test_check_custom_config_permissions_strict_enforcement_warns_windows(
    tmp_path, monkeypatch
):
    from snowflake.cli.api.config import _check_custom_config_permissions

    config_file = tmp_path / "config.toml"
    config_file.touch()
    monkeypatch.setattr(
        "snowflake.cli.api.config._should_enforce_strict_config_permissions",
        lambda: True,
    )
    monkeypatch.setattr(
        "snowflake.cli.api.config.file_permissions_are_strict", lambda _: False
    )
    with pytest.warns(UserWarning, match="have access"):
        _check_custom_config_permissions(config_file)


def test_check_file_permissions_warns_on_windows(tmp_path, monkeypatch):
    from snowflake.cli.api.config import _check_file_permissions

    config_file = tmp_path / "config.toml"
    config_file.touch()
    monkeypatch.setattr("snowflake.cli.api.config.IS_WINDOWS", True)
    monkeypatch.setattr(
        "snowflake.cli.api.config.file_permissions_are_strict", lambda _: False
    )
    monkeypatch.setattr(
        "snowflake.cli.api.config.get_windows_permission_warning",
        lambda _: "Unauthorized users have access",
    )

    with pytest.warns(UserWarning, match="Unauthorized users"):
        _check_file_permissions(config_file)


def test_check_file_permissions_skip_env_var_does_not_suppress_windows_warning(
    tmp_path, monkeypatch
):
    from snowflake.cli.api.config import _check_file_permissions

    config_file = tmp_path / "config.toml"
    config_file.touch()
    monkeypatch.setattr("snowflake.cli.api.config.IS_WINDOWS", True)
    monkeypatch.setattr(
        "snowflake.cli.api.config.file_permissions_are_strict", lambda _: False
    )
    monkeypatch.setattr(
        "snowflake.cli.api.config.get_windows_permission_warning",
        lambda _: "Unauthorized users have access",
    )
    monkeypatch.setenv("SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", "true")

    with pytest.warns(UserWarning, match="Unauthorized users"):
        _check_file_permissions(config_file)


def test_check_custom_config_permissions_warns_on_windows(tmp_path, monkeypatch):
    from snowflake.cli.api.config import _check_custom_config_permissions

    config_file = tmp_path / "config.toml"
    config_file.touch()
    monkeypatch.setattr("snowflake.cli.api.config.IS_WINDOWS", True)
    monkeypatch.setattr(
        "snowflake.cli.api.config._should_enforce_strict_config_permissions",
        lambda: True,
    )
    monkeypatch.setattr(
        "snowflake.cli.api.config.file_permissions_are_strict", lambda _: False
    )
    monkeypatch.setattr(
        "snowflake.cli.api.config.get_windows_permission_warning",
        lambda _: "Unauthorized users have access",
    )

    with pytest.warns(UserWarning, match="Unauthorized users"):
        _check_custom_config_permissions(config_file)


def test_check_custom_config_permissions_skip_env_var_does_not_suppress_windows_warning(
    tmp_path, monkeypatch
):
    from snowflake.cli.api.config import _check_custom_config_permissions

    config_file = tmp_path / "config.toml"
    config_file.touch()
    monkeypatch.setattr("snowflake.cli.api.config.IS_WINDOWS", True)
    monkeypatch.setattr(
        "snowflake.cli.api.config._should_enforce_strict_config_permissions",
        lambda: True,
    )
    monkeypatch.setattr(
        "snowflake.cli.api.config.file_permissions_are_strict", lambda _: False
    )
    monkeypatch.setattr(
        "snowflake.cli.api.config.get_windows_permission_warning",
        lambda _: "Unauthorized users have access",
    )
    monkeypatch.setenv("SF_SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", "true")

    with pytest.warns(UserWarning, match="Unauthorized users"):
        _check_custom_config_permissions(config_file)


@pytest.mark.parametrize(
    "content", ["[corrupted", "[connections.foo]\n[connections.foo]"]
)
def test_corrupted_config_raises_human_friendly_error(
    snowflake_home, runner, content, os_agnostic_snapshot
):
    with TemporaryDirectory() as tmpdir:
        config = Path(tmpdir) / "corrupted_config.toml"
        config.write_text(content)
        result = runner.invoke_with_config_file(
            config,
            ["sql", "-q", "foo"],
        )

    # Run cli help to reset state after config load error
    runner.invoke("--help")

    assert result.exit_code == 1, result.output
    assert result.output == os_agnostic_snapshot


@pytest.mark.parametrize(
    "path, key, expected",
    [
        (
            ["connections", "integration"],
            "private_key_file",
            "SNOWFLAKE_CONNECTIONS_INTEGRATION_PRIVATE_KEY_FILE",
        ),
        (["connections", "default"], "user", "SNOWFLAKE_CONNECTIONS_DEFAULT_USER"),
        ([], "mfa_passcode", "SNOWFLAKE_MFA_PASSCODE"),
        ([], "warehouse", "SNOWFLAKE_WAREHOUSE"),
    ],
)
def test_get_env_variable_name(path, key, expected):
    assert get_env_variable_name(*path, key=key) == expected


def test_get_config_value_without_env_reads_only_the_toml_file(
    config_file, monkeypatch
):
    monkeypatch.setenv("SNOWFLAKE_CLI_PROMPT_FORMAT", "from_env")

    with config_file('[cli]\nprompt_format = "from_file"\n') as cfg:
        config_init(cfg)

        assert get_config_value("cli", key="prompt_format") == "from_env"

        value = get_config_value_without_env("cli", key="prompt_format")
        assert value == "from_file"
        # Plain str, not the tomlkit item the document holds.
        assert type(value) is str


@pytest.mark.parametrize("config_content", ["[cli]\n", ""])
def test_get_config_value_without_env_falls_back_to_default(
    config_file, monkeypatch, config_content
):
    """A missing key and a missing section both fall back to the default,
    and the environment never supplies the value."""
    monkeypatch.setenv("SNOWFLAKE_CLI_PROMPT_FORMAT", "from_env")

    with config_file(config_content) as cfg:
        config_init(cfg)
        assert (
            get_config_value_without_env("cli", key="prompt_format", default=None)
            is None
        )


@pytest.mark.parametrize("configured_encoding", [None, "utf-8", "cp1252"])
def test_file_io_encoding_from_env(configured_encoding, monkeypatch):
    """Test file I/O encoding respects environment variable configuration"""
    if configured_encoding:
        monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", configured_encoding)
    else:
        monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", raising=False)

    encoding = get_file_io_encoding()
    assert encoding == configured_encoding


@pytest.mark.parametrize("configured_encoding", [None, "utf-8", "cp1252"])
def test_subprocess_encoding_from_env(configured_encoding, monkeypatch):
    """Test subprocess encoding respects environment variable configuration"""
    if configured_encoding:
        monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_SUBPROCESS", configured_encoding)
    else:
        monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_SUBPROCESS", raising=False)

    encoding = get_subprocess_encoding()
    assert encoding == configured_encoding


def test_file_io_encoding_from_config_file(config_file):
    """Test file I/O encoding can be configured in config.toml"""
    config_content = """
[cli.encoding]
file_io = "cp1252"
"""
    with config_file(config_content) as cfg:
        config_init(cfg)

        encoding = get_file_io_encoding()
        assert encoding == "cp1252"


def test_subprocess_encoding_from_config_file(config_file):
    """Test subprocess encoding can be configured in config.toml"""
    config_content = """
[cli.encoding]
subprocess = "utf-8"
"""
    with config_file(config_content) as cfg:
        config_init(cfg)

        encoding = get_subprocess_encoding()
        assert encoding == "utf-8"


@pytest.mark.parametrize("configured_encoding", [None, "utf-8", "cp1252"])
def test_stdout_encoding_from_env(configured_encoding, monkeypatch):
    """Test stdout encoding respects environment variable configuration"""
    if configured_encoding:
        monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_STDOUT", configured_encoding)
    else:
        monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_STDOUT", raising=False)

    encoding = get_stdout_encoding()
    assert encoding == configured_encoding


def test_stdout_encoding_from_config_file(config_file, monkeypatch):
    """Test stdout encoding can be configured in config.toml"""
    # Monkeypatch sys.stdout so apply_stdout_encoding does not mutate the
    # real stdout (which would corrupt subsequent tests on non-UTF-8 systems).
    fake_stdout = io.TextIOWrapper(io.BytesIO(), encoding="ascii")
    monkeypatch.setattr("sys.stdout", fake_stdout)

    config_content = """
[cli.encoding]
stdout = "cp1252"
"""
    with config_file(config_content) as cfg:
        config_init(cfg)

        encoding = get_stdout_encoding()
        assert encoding == "cp1252"


def test_apply_stdout_encoding_reconfigures_stdout(monkeypatch):
    """apply_stdout_encoding should call sys.stdout.reconfigure with the given encoding"""
    mock_stdout = mock.MagicMock()
    monkeypatch.setattr("sys.stdout", mock_stdout)

    apply_stdout_encoding("utf-8")

    mock_stdout.reconfigure.assert_called_once_with(encoding="utf-8")


def test_apply_stdout_encoding_none_is_noop(monkeypatch):
    """apply_stdout_encoding(None) must not touch sys.stdout"""
    mock_stdout = mock.MagicMock()
    monkeypatch.setattr("sys.stdout", mock_stdout)

    apply_stdout_encoding(None)

    mock_stdout.reconfigure.assert_not_called()


def test_apply_stdout_encoding_survives_unsupported_operation(monkeypatch):
    """apply_stdout_encoding must not crash when reconfigure raises UnsupportedOperation"""
    mock_stdout = mock.MagicMock()
    mock_stdout.reconfigure.side_effect = io.UnsupportedOperation("not writable")
    monkeypatch.setattr("sys.stdout", mock_stdout)

    apply_stdout_encoding("utf-8")  # should not raise


def test_encoding_defaults_to_none(config_file):
    """Test that encoding defaults to None (platform default) when not configured"""
    config_content = ""
    with config_file(config_content) as cfg:
        config_init(cfg)

        assert get_file_io_encoding() is None
        assert get_subprocess_encoding() is None
        assert get_stdout_encoding() is None


@pytest.mark.parametrize("show_warnings", [True, False, None])
def test_should_show_encoding_warnings(config_file, show_warnings):
    """Test should_show_encoding_warnings respects configuration"""
    if show_warnings is None:
        config_content = ""
    else:
        config_content = f"""
[cli.encoding]
show_warnings = {str(show_warnings).lower()}
"""
    with config_file(config_content) as cfg:
        config_init(cfg)
        from snowflake.cli.api.config import should_show_encoding_warnings

        result = should_show_encoding_warnings()
        # Default is True when not configured
        expected = True if show_warnings is None else show_warnings
        assert result == expected


@pytest.mark.skipif(sys.platform == "win32", reason="Unix only")
def test_unix_utf8_locale_no_warning(config_file, monkeypatch):
    """Test that Unix users with UTF-8 locale see no encoding warnings"""

    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "utf-8")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-8")

    config_content = ""
    with config_file(config_content) as cfg:
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            config_init(cfg)

            # Verify no warnings were issued
            encoding_warnings = [
                warning for warning in w if "encoding" in str(warning.message).lower()
            ]
            assert (
                len(encoding_warnings) == 0
            ), f"Unexpected encoding warnings: {[str(warning.message) for warning in encoding_warnings]}"

        from snowflake.cli.api.config import get_file_io_encoding

        # No configuration set - platform default will be used
        encoding = get_file_io_encoding()
        assert encoding is None


def test_detect_encoding_mismatch_warning(config_file, monkeypatch):
    """Test warning when different encodings are detected"""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "cp1252")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-16")

    config_content = ""
    with config_file(config_content) as cfg:
        with pytest.warns(UserWarning, match="Encoding mismatch detected"):
            config_init(cfg)


def test_detect_encoding_no_warning_when_configured(config_file, monkeypatch):
    """Test no warning when both encodings are explicitly configured"""

    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "cp1252")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-16")
    # Pin this so the assertion below doesn't depend on the console this
    # test happens to run in (e.g. a real Windows box with a non-UTF-8
    # console codepage).
    monkeypatch.setattr(
        "snowflake.cli.api.encoding_diagnostics._console_needs_utf8_configuration",
        lambda: False,
    )
    # Monkeypatch sys.stdout so apply_stdout_encoding does not mutate the
    # real stdout stream (which would corrupt subsequent tests on non-UTF-8 systems).
    fake_stdout = io.TextIOWrapper(io.BytesIO(), encoding="ascii")
    monkeypatch.setattr("sys.stdout", fake_stdout)

    config_content = """
[cli.encoding]
file_io = "utf-8"
subprocess = "utf-8"
stdout = "utf-8"
"""
    with config_file(config_content) as cfg:
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            config_init(cfg)

            # Verify no encoding warnings were issued
            encoding_warnings = [
                warning for warning in w if "encoding" in str(warning.message).lower()
            ]
            assert (
                len(encoding_warnings) == 0
            ), f"Unexpected encoding warnings: {[str(warning.message) for warning in encoding_warnings]}"


def test_detect_encoding_no_warning_when_warnings_disabled(config_file, monkeypatch):
    """Test no warning when show_warnings is disabled"""

    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "cp1252")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-16")

    config_content = """
[cli.encoding]
show_warnings = false
"""
    with config_file(config_content) as cfg:
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            config_init(cfg)

            # Verify no encoding warnings were issued
            encoding_warnings = [
                warning for warning in w if "encoding" in str(warning.message).lower()
            ]
            assert (
                len(encoding_warnings) == 0
            ), f"Unexpected encoding warnings: {[str(warning.message) for warning in encoding_warnings]}"


def test_detect_encoding_non_utf8_warning(config_file, monkeypatch):
    """Test warning when platform encoding is not UTF-8"""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "cp1252")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "cp1252")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "cp1252")

    config_content = ""
    with config_file(config_content) as cfg:
        with pytest.warns(UserWarning, match="Encoding mismatch detected"):
            config_init(cfg)


def test_detect_encoding_console_warning_when_platform_encoding_clean(
    config_file, monkeypatch
):
    """When platform encodings already agree, a misconfigured console still
    triggers its own warning pointing at the chcp.com fix and PS docs."""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "utf-8")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-8")
    monkeypatch.setattr(
        "snowflake.cli.api.encoding_diagnostics._console_needs_utf8_configuration",
        lambda: True,
    )

    config_content = ""
    with config_file(config_content) as cfg:
        with pytest.warns(UserWarning, match="Console is not configured"):
            config_init(cfg)


def test_detect_encoding_console_warning_when_cli_encoding_configured(
    config_file, monkeypatch
):
    """A misconfigured console still warns even when all CLI encoding
    options are explicitly configured."""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "cp1252")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-16")
    monkeypatch.setattr(
        "snowflake.cli.api.encoding_diagnostics._console_needs_utf8_configuration",
        lambda: True,
    )
    fake_stdout = io.TextIOWrapper(io.BytesIO(), encoding="ascii")
    monkeypatch.setattr("sys.stdout", fake_stdout)

    config_content = """
[cli.encoding]
file_io = "utf-8"
subprocess = "utf-8"
stdout = "utf-8"
"""
    with config_file(config_content) as cfg:
        with pytest.warns(UserWarning, match="Console is not configured"):
            config_init(cfg)


def test_detect_encoding_no_console_warning_when_console_configured(
    config_file, monkeypatch
):
    """No console warning once the console itself is UTF-8."""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "utf-8")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-8")
    monkeypatch.setattr(
        "snowflake.cli.api.encoding_diagnostics._console_needs_utf8_configuration",
        lambda: False,
    )

    config_content = ""
    with config_file(config_content) as cfg:
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            config_init(cfg)

            encoding_warnings = [
                warning for warning in w if "encoding" in str(warning.message).lower()
            ]
            assert (
                len(encoding_warnings) == 0
            ), f"Unexpected encoding warnings: {[str(warning.message) for warning in encoding_warnings]}"


def test_detect_encoding_mismatch_warning_suppresses_console_warning(
    config_file, monkeypatch
):
    """Only the mismatch warning fires when both conditions are true — the
    console-specific warning is redundant once the general one already
    points at 'snow helpers detect-encoding'."""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "cp1252")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-16")
    monkeypatch.setattr(
        "snowflake.cli.api.encoding_diagnostics._console_needs_utf8_configuration",
        lambda: True,
    )

    config_content = ""
    with config_file(config_content) as cfg:
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            config_init(cfg)

            encoding_warnings = [
                warning for warning in w if "encoding" in str(warning.message).lower()
            ]
            assert len(encoding_warnings) == 1
            assert "Encoding mismatch detected" in str(encoding_warnings[0].message)


@pytest.mark.parametrize(
    "env_value,config_value,expected",
    [
        ("utf-8", None, "utf-8"),  # env takes precedence
        (None, "cp1252", "cp1252"),  # config used when no env
        ("utf-8", "cp1252", "utf-8"),  # env overrides config
        (None, None, None),  # both unset
    ],
)
def test_encoding_env_overrides_config(
    config_file, monkeypatch, env_value, config_value, expected
):
    """Test environment variables override config file for encoding settings"""
    if env_value:
        monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", env_value)
    else:
        monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", raising=False)

    if config_value:
        config_content = f"""
[cli.encoding]
file_io = "{config_value}"
"""
    else:
        config_content = ""

    with config_file(config_content) as cfg:
        config_init(cfg)
        from snowflake.cli.api.config import get_file_io_encoding

        assert get_file_io_encoding() == expected


def test_invalid_encoding_from_env_raises_error(monkeypatch):
    monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", "not-a-real-encoding")
    monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_SUBPROCESS", "not-a-real-encoding")
    monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_STDOUT", "not-a-real-encoding")

    with pytest.raises(ClickException, match="Invalid encoding 'not-a-real-encoding'"):
        get_file_io_encoding()

    with pytest.raises(ClickException, match="Invalid encoding 'not-a-real-encoding'"):
        get_subprocess_encoding()

    with pytest.raises(ClickException, match="Invalid encoding 'not-a-real-encoding'"):
        get_stdout_encoding()


def test_invalid_encoding_from_config_file_raises_error(
    config_file,
    monkeypatch,
):
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", raising=False)
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_SUBPROCESS", raising=False)
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_STDOUT", raising=False)

    config_content = f"""
[cli.encoding]
file_io = "not-a-real-encoding"
subprocess = "not-a-real-encoding"
show_warnings = false
"""
    with config_file(config_content) as cfg:
        config_init(cfg)

        with pytest.raises(
            ClickException, match="Invalid encoding 'not-a-real-encoding'"
        ):
            get_file_io_encoding()

        with pytest.raises(
            ClickException, match="Invalid encoding 'not-a-real-encoding'"
        ):
            get_subprocess_encoding()


def test_invalid_stdout_encoding_from_config_file_raises_during_init(
    config_file,
    monkeypatch,
):
    """Invalid stdout encoding raises a ClickException during config_init (applied eagerly)."""
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_STDOUT", raising=False)

    config_content = """
[cli.encoding]
stdout = "not-a-real-encoding"
show_warnings = false
"""
    with config_file(config_content) as cfg:
        with pytest.raises(
            ClickException, match="Invalid encoding 'not-a-real-encoding'"
        ):
            config_init(cfg)


def test_read_config_file_toml_uses_platform_default_encoding():
    """_read_config_file_toml always uses platform default encoding regardless of file_io config."""
    from snowflake.cli.api.config import _read_config_file_toml

    mock_path = mock.MagicMock()
    mock_path.read_text.return_value = ""
    with mock.patch("snowflake.cli.api.config.get_config_manager") as mock_mgr:
        mock_mgr.return_value.file_path = mock_path
        _read_config_file_toml()
        mock_path.read_text.assert_called_once_with()


def test_read_connections_toml_uses_platform_default_encoding(monkeypatch, config_file):
    """_read_connections_toml always uses platform default encoding regardless of file_io config."""
    config_content = '[cli.encoding]\nfile_io = "cp1252"\n'
    with config_file(config_content) as cfg:
        config_init(cfg)
        from snowflake.cli.api.config import _read_connections_toml

        with mock.patch(
            "snowflake.cli.api.config.get_connections_file"
        ) as mock_conn_file:
            mock_path = mock.MagicMock()
            mock_path.read_text.return_value = ""
            mock_conn_file.return_value = mock_path
            _read_connections_toml()
            mock_path.read_text.assert_called_once_with()


def test_update_connections_toml_uses_platform_default_encoding(
    monkeypatch, config_file
):
    """_update_connections_toml always uses platform default encoding regardless of file_io config."""
    config_content = '[cli.encoding]\nfile_io = "cp1252"\n'
    with config_file(config_content) as cfg:
        config_init(cfg)
        from snowflake.cli.api.config import _update_connections_toml

        with mock.patch(
            "snowflake.cli.api.config.get_connections_file"
        ) as mock_conn_file, mock.patch("builtins.open") as mock_open:
            mock_conn_file.return_value = mock.MagicMock()
            mock_open.return_value.__enter__ = lambda s: s
            mock_open.return_value.__exit__ = mock.Mock(return_value=False)
            mock_open.return_value.write = mock.Mock()
            _update_connections_toml({})
            mock_open.assert_called_once_with(mock_conn_file.return_value, "w")


def test_connections_toml_round_trip(monkeypatch, tmp_path, config_file):
    """Write and read connections.toml; non-ASCII content survives the round trip."""
    from snowflake.cli.api.config import (
        _read_connections_toml,
        _update_connections_toml,
    )

    connections_toml = tmp_path / "connections.toml"
    connections_toml.write_text("")

    with config_file("") as cfg:
        config_init(cfg)
        monkeypatch.setattr(
            "snowflake.cli.api.config.get_connections_file", lambda: connections_toml
        )

        original = {"myconn": {"password": "pässwörð"}}
        _update_connections_toml(original)
        result = _read_connections_toml()

    assert result == original


@pytest.mark.parametrize("bad_value", ["just-a-string", 42, True, ["a", "b"]])
def test_connection_config_from_dict_rejects_non_mapping(bad_value):
    with pytest.raises(InvalidConnectionConfigurationError) as exc_info:
        ConnectionConfig.from_dict(bad_value)
    assert "TOML table" in exc_info.value.message
    assert type(bad_value).__name__ in exc_info.value.message
    assert "Invalid connection configuration." in exc_info.value.format_message()


def test_connection_config_from_dict_accepts_empty_mapping():
    config = ConnectionConfig.from_dict({})
    assert config.account is None
    assert config.user is None


def test_connection_config_from_dict_preserves_known_and_other_settings():
    config = ConnectionConfig.from_dict(
        {"account": "acc", "user": "u", "custom_setting": "value"}
    )
    assert config.account == "acc"
    assert config.user == "u"
    assert config.to_dict_of_all_non_empty_values() == {
        "account": "acc",
        "user": "u",
        "custom_setting": "value",
    }


@pytest.mark.parametrize(
    "alias",
    ["utf8", "UTF8", "UTF_8", "u8"],
)
def test_encoding_alias_no_false_mismatch_warning(config_file, monkeypatch, alias):
    """Platforms reporting a utf-8 alias (e.g. 'utf8') must not trigger a mismatch
    warning — they are equivalent to 'utf-8' after codecs.lookup normalisation."""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: alias)
    monkeypatch.setattr("sys.getdefaultencoding", lambda: alias)
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: alias)

    config_content = ""
    with config_file(config_content) as cfg:
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            config_init(cfg)

        encoding_warnings = [
            warning for warning in w if "encoding" in str(warning.message).lower()
        ]
        assert len(encoding_warnings) == 0, (
            f"Alias {alias!r} should normalise to 'utf-8' and produce no warning, "
            f"got: {[str(x.message) for x in encoding_warnings]}"
        )


def test_encoding_mixed_aliases_no_false_mismatch_warning(config_file, monkeypatch):
    """utf-8 and utf8 are the same codec; mixing aliases must not trigger a mismatch."""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "utf-8")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "UTF_8")

    config_content = ""
    with config_file(config_content) as cfg:
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            config_init(cfg)

        encoding_warnings = [
            warning for warning in w if "encoding" in str(warning.message).lower()
        ]
        assert len(encoding_warnings) == 0, (
            f"Mixed utf-8 aliases should produce no warning, "
            f"got: {[str(x.message) for x in encoding_warnings]}"
        )


# ── get_encoding_diagnostics tests ───────────────────────────────────────────


def test_encoding_diagnostics_clean_system(monkeypatch):
    """All three platform encodings agree on utf-8 → no issues."""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "utf-8")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-8")
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", raising=False)
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_SUBPROCESS", raising=False)
    monkeypatch.setattr(
        "snowflake.cli.api.encoding_diagnostics._console_needs_utf8_configuration",
        lambda: False,
    )

    result = get_encoding_diagnostics()
    assert result == "No encoding issues - your system is properly configured."


def test_encoding_diagnostics_mismatch(monkeypatch):
    """Different encodings across the three sources → mismatch report."""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "cp1252")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-16")
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", raising=False)
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_SUBPROCESS", raising=False)

    result = get_encoding_diagnostics()
    assert "Encoding mismatch detected" in result
    assert "cp1252" in result
    assert "utf-8" in result
    assert "utf-16" in result
    assert "PYTHONUTF8" in result


def test_encoding_diagnostics_non_utf8(monkeypatch):
    """Single consistent non-utf-8 encoding → platform encoding report."""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "cp1252")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "cp1252")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "cp1252")
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", raising=False)
    monkeypatch.delenv("SNOWFLAKE_CLI_ENCODING_SUBPROCESS", raising=False)

    result = get_encoding_diagnostics()
    assert "cp1252" in result
    assert "utf-8" in result
    assert "PYTHONUTF8" in result
    assert "No encoding issues" not in result


def test_encoding_diagnostics_both_configured(monkeypatch):
    """When all CLI encodings are explicitly configured → no issues reported."""
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "cp1252")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "utf-8")
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "utf-16")
    monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", "utf-8")
    monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_SUBPROCESS", "utf-8")
    monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_STDOUT", "utf-8")
    monkeypatch.setattr(
        "snowflake.cli.api.encoding_diagnostics._console_needs_utf8_configuration",
        lambda: False,
    )

    result = get_encoding_diagnostics()
    assert result == "No encoding issues - your system is properly configured."


@pytest.mark.skipif(not IS_WINDOWS, reason="Windows ACL test")
def test_new_config_file_has_strict_acls_despite_wide_parent_windows():
    """
    Config file created by _initialise_config must have strict ACLs even when
    the parent directory carries a broad inherited ACE (e.g. Everyone:(R)), as
    is common on domain-joined workstations where %USERPROFILE% inherits wide
    directory ACLs.
    """
    import subprocess

    from snowflake.cli.api.utils.path_utils import path_resolver

    from tests.conftest import clean_logging_handlers

    with TemporaryDirectory() as tmp_dir:
        resolved_tmp_dir = path_resolver(tmp_dir)
        result = subprocess.run(
            ["icacls", resolved_tmp_dir, "/grant", "Everyone:(R)"],
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stdout + result.stderr

        config_path = Path(resolved_tmp_dir) / "config.toml"
        try:
            config_init(config_file=config_path)
            assert_file_permissions_are_strict(config_path)
        finally:
            clean_logging_handlers()
