# Copyright (c) 2025 Snowflake Inc.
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
import datetime
import os
import re
import shutil
import time
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

import pytest
import yaml
from snowflake.cli._plugins.dbt.constants import (
    DBT_PROJECTS_PROFILES_FILENAME,
    ENV_FILENAME,
    PROFILES_FILENAME,
)
from snowflake.cli.api.feature_flags import FeatureFlag
from snowflake.cli.api.identifiers import FQN
from snowflake.cli.api.utils.types import try_cast_to_bool

from tests_common.feature_flag_utils import with_feature_flags


def _setup_dbt_profile(root_dir: Path, snowflake_session):
    with open((root_dir / PROFILES_FILENAME), "r") as f:
        profiles = yaml.safe_load(f)
    dev_profile = profiles["dbt_integration_project"]["outputs"]["dev"]
    dev_profile["database"] = snowflake_session.database
    dev_profile["role"] = snowflake_session.role
    dev_profile["schema"] = snowflake_session.schema
    dev_profile["type"] = "snowflake"

    prod_profile = dev_profile.copy()
    prod_profile["schema"] = f"{snowflake_session.schema}_PROD"
    profiles["dbt_integration_project"]["outputs"]["prod"] = prod_profile

    (root_dir / PROFILES_FILENAME).write_text(yaml.dump(profiles))


def _write_dbt_projects_profile(profiles_dir: Path, override_schema: str):
    """Write a dbt_projects_profiles.yml alongside profiles.yml in profiles_dir,
    identical except its dev target points at override_schema. The schema a model
    lands in then reveals which file the server used as the effective profiles.yml.
    """
    with open(profiles_dir / PROFILES_FILENAME, "r") as f:
        profiles = yaml.safe_load(f)
    profiles["dbt_integration_project"]["outputs"]["dev"]["schema"] = override_schema
    (profiles_dir / DBT_PROJECTS_PROFILES_FILENAME).write_text(yaml.dump(profiles))


def _assert_default_target(name, runner, default_target):
    result = runner.invoke_with_connection_json(["dbt", "list", "--like", name.upper()])
    assert result.exit_code == 0, result.output
    assert len(result.json) == 1
    if default_target is None:
        assert result.json[0]["default_target"] is None
    else:
        assert result.json[0]["default_target"].lower() == default_target


def _assert_default_environment(name, runner, default_environment):
    result = runner.invoke_with_connection_json(["dbt", "list", "--like", name.upper()])
    assert result.exit_code == 0, result.output
    assert len(result.json) == 1
    row = result.json[0]
    if default_environment is None:
        assert row.get("default_environment") in (None, "")
    else:
        assert row["default_environment"].lower() == default_environment.lower()


def _fetch_creation_date(name, runner) -> datetime.datetime:
    result = runner.invoke_with_connection_json(
        [
            "dbt",
            "list",
            "--like",
            name,
        ]
    )
    assert result.exit_code == 0, result.output
    assert len(result.json) == 1
    dbt_object = result.json[0]
    assert dbt_object["name"].lower() == name.lower()
    return datetime.datetime.fromisoformat(dbt_object["created_on"])


def _verify_dbt_project_exists(runner, name: str):
    """Verify that a dbt project exists and return its details."""
    result = runner.invoke_with_connection_json(["dbt", "list", "--like", name])
    assert result.exit_code == 0, result.output
    assert len(result.json) == 1
    dbt_object = result.json[0]
    assert dbt_object["name"].lower() == name.lower()
    return dbt_object


def _assert_dbt_version(name, runner, dbt_version):
    result = runner.invoke_with_connection_json(["dbt", "list", "--like", name.upper()])
    assert result.exit_code == 0, result.output
    assert len(result.json) == 1
    if dbt_version is None:
        assert result.json[0].get("dbt_version") is None
    else:
        assert result.json[0]["dbt_version"] == dbt_version


def _assert_last_deployed_from(name, runner, expected_commit, expected_branch):
    result = runner.invoke_with_connection_json(["dbt", "describe", name])
    assert result.exit_code == 0, result.output
    assert len(result.json) == 1
    ldf = result.json[0].get("last_deployed_from")
    assert ldf is not None, "last_deployed_from should be populated"
    assert ldf.get("git_commit") == expected_commit
    assert ldf.get("git_branch") == expected_branch
    assert ldf.get("user") is not None
    assert ldf.get("timestamp") is not None
    assert "stage_url" not in ldf


def _setup_external_access_integration(runner, integration_name: str):
    """Create external access integration for dbt hub access."""
    network_rule_name = f"{integration_name.upper()}_NETWORK_RULE"

    # Create network rule for dbt hub and GitHub access
    result = runner.invoke_with_connection_json(
        [
            "sql",
            "-q",
            f"""
        CREATE OR REPLACE NETWORK RULE {network_rule_name}
          MODE = EGRESS
          TYPE = HOST_PORT
          VALUE_LIST = (
            'hub.getdbt.com',
            'codeload.github.com'
          )
        """,
        ]
    )
    assert result.exit_code == 0, result.output

    # Create external access integration using the network rule
    result = runner.invoke_with_connection_json(
        [
            "sql",
            "-q",
            f"""
        CREATE OR REPLACE EXTERNAL ACCESS INTEGRATION {integration_name}
          ALLOWED_NETWORK_RULES = ({network_rule_name})
          ENABLED = true
        """,
        ]
    )
    assert result.exit_code == 0, result.output


def _cleanup_external_access_integration(runner, integration_name: str):
    """Clean up external access integration and network rule."""
    network_rule_name = f"{integration_name.upper()}_NETWORK_RULE"

    # Drop external access integration
    runner.invoke_with_connection_json(
        ["sql", "-q", f"DROP EXTERNAL ACCESS INTEGRATION IF EXISTS {integration_name}"]
    )
    # Don't assert on exit code as cleanup should be non-blocking

    # Drop network rule
    runner.invoke_with_connection_json(
        ["sql", "-q", f"DROP NETWORK RULE IF EXISTS {network_rule_name}"]
    )
    # Don't assert on exit code as cleanup should be non-blocking


@contextmanager
def no_db_schema_connection_context(runner):
    runner.use_config("connection_configs_no_db_schema.toml")

    env = dict(os.environ)
    env.pop("SNOWFLAKE_CONNECTIONS_INTEGRATION_DATABASE", None)
    env.pop("SNOWFLAKE_CONNECTIONS_INTEGRATION_SCHEMA", None)

    try:
        with mock.patch.dict(os.environ, env, clear=True):
            yield
    finally:
        runner.use_config("connection_configs.toml")


@pytest.mark.integration
def test_deploy_and_execute(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project") as root_dir:
        # Given a local dbt project
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_{ts}"

        # deploy for the first time
        _setup_dbt_profile(root_dir, snowflake_session)
        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        # change location of profiles.yml and redeploy
        new_profiles_directory = Path(root_dir) / "dbt_profiles"
        new_profiles_directory.mkdir(parents=True, exist_ok=True)
        profiles_file = root_dir / PROFILES_FILENAME
        profiles_file.rename(new_profiles_directory / PROFILES_FILENAME)

        result = runner.invoke_with_connection_json(
            [
                "dbt",
                "deploy",
                name,
                "--profiles-dir",
                str(new_profiles_directory.resolve()),
            ]
        )
        assert result.exit_code == 0, result.output

        _verify_dbt_project_exists(runner, name)

        # call `run` on dbt object
        result = runner.invoke_passthrough_with_connection(
            args=[
                "dbt",
                "execute",
            ],
            passthrough_args=[name, "run"],
        )

        # a successful execution should produce data in my_second_dbt_model and
        assert result.exit_code == 0, result.output
        assert "Done. PASS=2 WARN=0 ERROR=0 SKIP=0 TOTAL=2" in result.output

        result = runner.invoke_with_connection_json(
            ["sql", "-q", "select count(*) as COUNT from my_second_dbt_model;"]
        )
        assert len(result.json) == 1, result.json
        assert result.json[0]["COUNT"] == 1, result.json[0]


_FOLLOW_HINT = "--follow in another session"


def _log_lines(text: str) -> list[str]:
    """The non-empty lines of a log, which a spinner or a trailing newline can pad."""
    return [line for line in text.splitlines() if line.strip()]


# The server's dbt log endpoint is on only on QA deployments; elsewhere it answers 404.
@pytest.mark.qa_only
@pytest.mark.integration
def test_execute_streams_the_runs_log(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project") as root_dir, with_feature_flags(
        {FeatureFlag.ENABLE_DBT_LOGS: True}
    ):
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_{ts}"
        _setup_dbt_profile(root_dir, snowflake_session)
        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        result = runner.invoke_passthrough_with_connection(
            args=["dbt", "execute"],
            passthrough_args=[name, "run"],
        )

        assert result.exit_code == 0, result.output
        assert "Done. PASS=2 WARN=0 ERROR=0 SKIP=0 TOTAL=2" in result.output
        assert "Stopped showing the log" not in result.output
        query_id = re.search(r"dbt query id: (\S+)\.", result.output).group(1)
        hint_end = result.output.index(_FOLLOW_HINT) + len(_FOLLOW_HINT)
        streamed = _log_lines(result.output[hint_end:])

        # The log printed while the run went on is the run's whole log, which
        # --follow returns at once for a run that finished.
        full_log = runner.invoke_with_connection(["dbt", "logs", query_id, "--follow"])
        assert full_log.exit_code == 0, full_log.output
        assert streamed == _log_lines(full_log.output)

        result = runner.invoke_with_connection_json(
            ["sql", "-q", "select count(*) as COUNT from my_second_dbt_model;"]
        )
        assert result.json[0]["COUNT"] == 1, result.json


@pytest.mark.integration
def test_execute_of_a_missing_project_fails_fast_with_its_error(
    runner,
    test_database,
):
    name = f"no_such_dbt_project_{int(datetime.datetime.now().timestamp())}"
    with with_feature_flags({FeatureFlag.ENABLE_DBT_LOGS: True}):
        started = time.monotonic()
        result = runner.invoke_passthrough_with_connection(
            args=["dbt", "execute"],
            passthrough_args=[name, "run"],
        )
        elapsed = time.monotonic() - started

    assert result.exit_code == 1, result.output
    # Not left waiting for a log that a run which never started cannot have.
    assert "Stopped showing the log" not in result.output
    assert elapsed < 20, f"took {elapsed:.0f}s"
    # The error keeps its SQLSTATE and query ID, as without the live log.
    assert re.search(r"\d{6} \([0-9A-Z]{5}\)", result.output), result.output
    # A driver that runs the submit synchronously fails it before the hint.
    if hint := re.search(r"dbt query id: (\S+)\.", result.output):
        query_id = hint.group(1)
        assert query_id in result.output.split(_FOLLOW_HINT, 1)[1], result.output


@pytest.mark.integration
def test_deploy_writeback_and_auto_compile(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    """Deploy sets DEFAULT_WRITEBACK / AUTO_COMPILE on CREATE, then flips them via
    ALTER ... SET on redeploy; the values are read back through `dbt list`.
    """
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_writeback_{ts}"
        _setup_dbt_profile(root_dir, snowflake_session)

        # CREATE with both enabled -> properties inlined on CREATE DBT PROJECT
        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--default-writeback", "--auto-compile"]
        )
        assert result.exit_code == 0, result.output
        obj = _verify_dbt_project_exists(runner, name)
        assert try_cast_to_bool(obj["default_writeback"]) is True, obj
        assert try_cast_to_bool(obj["auto_compile"]) is True, obj

        # Redeploy with the negations -> ALTER ... SET flips both off
        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--no-default-writeback", "--no-auto-compile"]
        )
        assert result.exit_code == 0, result.output
        obj = _verify_dbt_project_exists(runner, name)
        assert try_cast_to_bool(obj["default_writeback"]) is False, obj
        assert try_cast_to_bool(obj["auto_compile"]) is False, obj


@pytest.mark.integration
def test_execute_with_writeback(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    """Per-run --writeback emits the WRITEBACK clause on EXECUTE DBT PROJECT and the
    run completes. (The writeback effect itself is applied server-side and is not
    asserted here.)
    """
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_execute_wb_{ts}"
        _setup_dbt_profile(root_dir, snowflake_session)
        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        # --writeback must be placed before the dbt command
        result = runner.invoke_passthrough_with_connection(
            args=["dbt", "execute", "--writeback"],
            passthrough_args=[name, "run"],
        )
        assert result.exit_code == 0, result.output
        assert "Done. PASS=2 WARN=0 ERROR=0 SKIP=0 TOTAL=2" in result.output


@pytest.mark.integration
def test_execute_with_imports(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    """Exercise --import against a real Snowflake DBT PROJECT.

    Verifies that the IMPORTS clause the CLI builds for EXECUTE DBT PROJECT is
    accepted end-to-end across all supported shapes: a bare stage path, a stage
    path aliased to a target folder, a SYSTEM$ function (bare and aliased), and a
    snow://dbt URL — the SYSTEM$ and snow:// grammars being the parts unit tests
    can't confirm against the server. Requires backend IMPORTS support enabled on
    the account.
    """
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_{ts}"

        # A stage whose contents are imported into the run.
        import_stage = f"dbt_import_stage_{ts}"
        snowflake_session.execute_string(f"CREATE STAGE {import_stage}")

        _setup_dbt_profile(root_dir, snowflake_session)
        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        def _execute_with_import(import_value: str):
            return runner.invoke_passthrough_with_connection(
                args=["dbt", "execute", "--import", import_value],
                passthrough_args=[name, "run"],
            )

        # A bare stage path: IMPORTS=('@dbt_import_stage_.../')
        result = _execute_with_import(f"@{import_stage}/")
        assert result.exit_code == 0, result.output

        # A stage path aliased to a target folder:
        # IMPORTS=('@dbt_import_stage_.../' AS 'imported')
        result = _execute_with_import(f"@{import_stage}/ as imported")
        assert result.exit_code == 0, result.output

        # SYSTEM$ function, bare: IMPORTS=(SYSTEM$DBT_GET_LAST_RUN_TARGET('...'))
        result = _execute_with_import(f"SYSTEM$DBT_GET_LAST_RUN_TARGET('{name}')")
        assert result.exit_code == 0, result.output

        # SYSTEM$ function, aliased:
        # IMPORTS=(SYSTEM$DBT_GET_LAST_RUN_TARGET('...') AS 'last_run')
        result = _execute_with_import(
            f"SYSTEM$DBT_GET_LAST_RUN_TARGET('{name}') as last_run"
        )
        assert result.exit_code == 0, result.output

        # snow://dbt URL (the deployed project's live version), aliased:
        # IMPORTS=('snow://dbt/<db>.<schema>.<project>/versions/live' AS 'prev')
        snow_url = (
            f"snow://dbt/{snowflake_session.database}."
            f"{snowflake_session.schema}.{name}/versions/live"
        )
        result = _execute_with_import(f"{snow_url} as prev")
        assert result.exit_code == 0, result.output


@pytest.mark.integration
def test_command_aliases(
    runner,
    snowflake_session,
    test_database,
    project_directory,
    snapshot,
):
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_{ts}".upper()
        _setup_dbt_profile(root_dir, snowflake_session)

        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        result = runner.invoke_with_connection_json(["dbt", "describe", name])
        assert result.exit_code == 0, result.output

        result = runner.invoke_with_connection_json(["dbt", "drop", name])
        assert result.exit_code == 0, result.output

        result = runner.invoke_with_connection_json(["dbt", "list"])
        assert result.exit_code == 0, result.output
        assert len(result.json) == 0, result.json


@pytest.mark.integration
def test_deploy_and_execute_with_full_fqn(
    runner,
    snowflake_session,
    test_database,
    project_directory,
    snapshot,
):
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        # Create alternative schema that differs from connection default
        alt_schema = f"{snowflake_session.schema}_FQN_TEST_{ts}"
        snowflake_session.execute_string(f"CREATE SCHEMA {alt_schema}")

        # Given a local dbt project
        name = f"dbt_project_{ts}"
        fqn = FQN.from_string(f"{snowflake_session.database}.{alt_schema}.{name}")

        _setup_dbt_profile(root_dir, snowflake_session)

        # All operations should succeed when no db and schema context in the connection,
        # relying solely on the FQN for database/schema resolution
        with no_db_schema_connection_context(runner):
            result = runner.invoke_with_connection_json(["dbt", "deploy", str(fqn)])
            assert result.exit_code == 0, result.output

            # call `run` on dbt object
            result = runner.invoke_passthrough_with_connection(
                args=[
                    "dbt",
                    "execute",
                ],
                passthrough_args=[str(fqn), "run"],
            )

            # a successful execution should produce data in my_second_dbt_model and
            assert result.exit_code == 0, result.output
            assert "Done. PASS=2 WARN=0 ERROR=0 SKIP=0 TOTAL=2" in result.output

            result = runner.invoke_with_connection_json(
                [
                    "sql",
                    "-q",
                    f"select count(*) as COUNT from {fqn.database}.{alt_schema}.my_second_dbt_model;",
                ]
            )
            assert len(result.json) == 1, result.json
            assert result.json[0]["COUNT"] == 1, result.json[0]


@pytest.mark.integration
def test_dbt_deploy_options(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project") as root_dir:
        # Given a local dbt project
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_{ts}"

        # deploy for the first time - create new dbt object
        _setup_dbt_profile(root_dir, snowflake_session)
        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        timestamp_after_create = _fetch_creation_date(name, runner)

        # deploy for the second time - alter existing object and use profiles.yml as symlink
        profiles_file = (Path(root_dir) / PROFILES_FILENAME).rename(
            Path(root_dir) / "profiles_file"
        )
        os.symlink(profiles_file, Path(root_dir) / PROFILES_FILENAME)
        assert (Path(root_dir) / PROFILES_FILENAME).is_symlink()

        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        timestamp_after_alter = _fetch_creation_date(name, runner)
        assert (
            timestamp_after_alter == timestamp_after_create
        ), f"Timestamps differ: {timestamp_after_alter} vs {timestamp_after_create}"

        # deploy for the third time - this time with --force flag to replace dbt object
        result = runner.invoke_with_connection_json(["dbt", "deploy", name, "--force"])
        assert result.exit_code == 0, result.output

        timestamp_after_replace = _fetch_creation_date(name, runner)
        assert (
            timestamp_after_replace > timestamp_after_create
        ), f"Timestamps are the same: {timestamp_after_replace} vs {timestamp_after_create}"


@pytest.mark.integration
def test_deploy_with_default_target(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_default_target_{ts}"

        _setup_dbt_profile(root_dir, snowflake_session)

        result = runner.invoke_with_connection(
            [
                "sql",
                "-q",
                f"create schema if not exists {snowflake_session.schema}_PROD",
            ]
        )
        assert result.exit_code == 0, result.output

        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--default-target", "prod"]
        )
        assert result.exit_code == 0, result.output
        _assert_default_target(name, runner, "prod")

        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--default-target", "dev"]
        )
        assert result.exit_code == 0, result.output
        _assert_default_target(name, runner, "dev")

        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--unset-default-target"]
        )
        assert result.exit_code == 0, result.output
        _assert_default_target(name, runner, None)


@pytest.mark.integration
def test_deploy_with_default_environment(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    """Exercise --default-env / --unset-default-env lifecycle."""
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_default_env_{ts}"

        _setup_dbt_profile(root_dir, snowflake_session)

        # Stage env.yml inside the project source so the server has something to
        # match the DEFAULT_ENVIRONMENT against.
        env_yml = {
            "env_config": {
                "default_environment": "dev",
                "environments": [
                    {"name": "dev", "env": {"DBT_FOO": "bar"}},
                    {"name": "prod", "env": {"DBT_FOO": "baz"}},
                ],
            }
        }
        (root_dir / ENV_FILENAME).write_text(yaml.dump(env_yml))

        # 1. CREATE path: deploy with --default-env=dev
        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--default-env", "dev"]
        )
        assert result.exit_code == 0, result.output
        _assert_default_environment(name, runner, "dev")

        # 2. ALTER SET path: change the default environment on existing object
        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--default-env", "prod"]
        )
        assert result.exit_code == 0, result.output
        _assert_default_environment(name, runner, "prod")

        # 3. ALTER UNSET path: clear the default environment
        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--unset-default-env"]
        )
        assert result.exit_code == 0, result.output
        _assert_default_environment(name, runner, None)


@pytest.mark.integration
def test_deploy_with_env_file_dir(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    """Exercise --env-file-dir injection."""
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_env_file_dir_{ts}"

        _setup_dbt_profile(root_dir, snowflake_session)

        # env.yml lives outside the project source — analogous to --profiles-dir.
        env_dir = Path(root_dir).parent / "envs"
        env_dir.mkdir(parents=True, exist_ok=True)
        env_yml = {
            "env_config": {
                "default_environment": "dev",
                "environments": [
                    {"name": "dev", "env": {"DBT_FOO": "bar"}},
                ],
            }
        }
        (env_dir / ENV_FILENAME).write_text(yaml.dump(env_yml))

        result = runner.invoke_with_connection_json(
            [
                "dbt",
                "deploy",
                name,
                "--env-file-dir",
                str(env_dir.resolve()),
                "--default-env",
                "dev",
            ]
        )
        assert result.exit_code == 0, result.output
        _assert_default_environment(name, runner, "dev")


@pytest.mark.integration
def test_deploy_preserves_yaml_key_order(
    runner,
    snowflake_session,
    test_database,
    project_directory,
    tmp_path,
):
    """profiles.yml key order must be preserved after staging; env.yml must be staged verbatim."""
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_yaml_order_{ts}"

        # Write profiles.yml with type/threads first — non-alphabetical
        # (alphabetical: account < database < password < role < schema < threads < type < user < warehouse)
        raw_profiles = (
            f"dbt_integration_project:\n"
            f"  target: dev\n"
            f"  outputs:\n"
            f"    dev:\n"
            f"      type: snowflake\n"
            f"      threads: 2\n"
            f"      account: ''\n"
            f"      user: ''\n"
            f"      password: ''\n"
            f"      role: {snowflake_session.role}\n"
            f"      warehouse: {snowflake_session.warehouse}\n"
            f"      database: {snowflake_session.database}\n"
            f"      schema: {snowflake_session.schema}\n"
        )
        (root_dir / PROFILES_FILENAME).write_text(raw_profiles)

        # Write env.yml with DBT_* keys in reverse-alphabetical order
        # (alphabetical: ALPHA < BETA < GAMMA < ZETA)
        raw_env = (
            "env_config:\n"
            "  default_environment: dev\n"
            "  environments:\n"
            "  - name: dev\n"
            "    env:\n"
            "      DBT_ZETA: z\n"
            "      DBT_GAMMA: g\n"
            "      DBT_ALPHA: a\n"
            "      DBT_BETA: b\n"
        )
        (root_dir / ENV_FILENAME).write_text(raw_env)

        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        db = snowflake_session.database
        schema = snowflake_session.schema
        stage_base = f"snow://dbt/{db}.{schema}.{name}/versions/live"

        # Download staged profiles.yml and verify key order
        result = runner.invoke_with_connection(
            ["sql", "-q", f"GET {stage_base}/profiles.yml file://{tmp_path}/"]
        )
        assert result.exit_code == 0, result.output
        profiles_text = (tmp_path / "profiles.yml").read_text()
        assert profiles_text.index("type:") < profiles_text.index("account:")
        assert profiles_text.index("threads:") < profiles_text.index("database:")

        # Download staged env.yml and verify key order
        result = runner.invoke_with_connection(
            ["sql", "-q", f"GET {stage_base}/env.yml file://{tmp_path}/"]
        )
        assert result.exit_code == 0, result.output
        env_text = (tmp_path / "env.yml").read_text()
        assert env_text.index("DBT_ZETA") < env_text.index("DBT_GAMMA")
        assert env_text.index("DBT_GAMMA") < env_text.index("DBT_ALPHA")
        assert env_text.index("DBT_ALPHA") < env_text.index("DBT_BETA")


def _list_live_files(runner, name: str, snowflake_session) -> set:
    """Return the deployed live version's files, relative to its root."""
    db = snowflake_session.database
    schema = snowflake_session.schema
    prefix = "versions/live/"
    result = runner.invoke_with_connection_json(
        ["sql", "-q", f"LIST 'snow://dbt/{db}.{schema}.{name}/versions/live/'"]
    )
    assert result.exit_code == 0, result.output
    files = set()
    for row in result.json:
        path = row["name"]
        files.add(path[path.find(prefix) + len(prefix) :] if prefix in path else path)
    return files


@pytest.mark.integration
def test_deploy_with_exclude(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project") as root_dir:
        name = f"dbt_exclude_{int(datetime.datetime.now().timestamp())}"
        _setup_dbt_profile(root_dir, snowflake_session)
        # Auto-compile writes its own target/ and logs/ into the live version,
        # so the gitignored placeholders use names the server never writes.
        extra_files = {
            "README.md": "# kept by a .gitignore negation",
            "docs/index.md": "# docs",
            "integration_tests/models/t.sql": "select 1 as id",
            "models/example/scratch.sql": "select 1 as id",
            "target/local_only_artifact.json": "{}",
            "logs/local_only.log": "log",
        }
        for rel, content in extra_files.items():
            (root_dir / rel).parent.mkdir(parents=True, exist_ok=True)
            (root_dir / rel).write_text(content)
        (root_dir / ".gitignore").write_text(
            "target/\nlogs/\nprofiles.yml\n*.md\n!README.md\n"
        )

        result = runner.invoke_with_connection(
            [
                "dbt",
                "deploy",
                name,
                "--exclude",
                "docs",
                "--exclude",
                "integration_tests",
                "--exclude",
                "models/example/scratch.sql",
                "--exclude-gitignore",
            ]
        )
        assert result.exit_code == 0, result.output
        assert "profiles.yml matches a .gitignore rule" in result.output

        deployed = _list_live_files(runner, name, snowflake_session)
        assert {
            "dbt_project.yml",
            PROFILES_FILENAME,
            "README.md",
            "models/example/my_first_dbt_model.sql",
            "models/example/my_second_dbt_model.sql",
            "models/example/schema.yml",
        } <= deployed
        for rel in extra_files.keys() - {"README.md"}:
            assert rel not in deployed, rel

        # The excluded model is not part of the deployed project.
        result = runner.invoke_passthrough_with_connection(
            args=["dbt", "execute"],
            passthrough_args=[name, "run"],
        )
        assert result.exit_code == 0, result.output
        assert "Found 2 models" in result.output
        # Newer dbt adds NO-OP=0 to the summary line, so check the counts alone.
        assert "PASS=2" in result.output and "ERROR=0" in result.output
        assert "TOTAL=2" in result.output


@pytest.mark.integration
def test_execute_with_target(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_target_{ts}"
        second_target_schema = f"{snowflake_session.schema}_PROD"
        snowflake_session.execute_string(
            f"create schema {second_target_schema}; use schema PUBLIC"
        )

        _setup_dbt_profile(root_dir, snowflake_session)

        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--default-target=dev"]
        )
        assert result.exit_code == 0, result.output

        # execute on implicit default target
        result = runner.invoke_passthrough_with_connection(
            args=[
                "dbt",
                "execute",
            ],
            passthrough_args=[name, "run"],
        )

        assert result.exit_code == 0, result.output
        assert "Done. PASS=2 WARN=0 ERROR=0 SKIP=0 TOTAL=2" in result.output

        result = runner.invoke_with_connection_json(
            [
                "sql",
                "-q",
                f"select count(*) as COUNT from {snowflake_session.database}.{snowflake_session.schema}.my_second_dbt_model;",
            ]
        )
        assert len(result.json) == 1, result.json
        assert result.json[0]["COUNT"] == 1, result.json[0]

        result = runner.invoke_with_connection_json(
            [
                "sql",
                "-q",
                f"select count(*) as COUNT from {snowflake_session.database}.{second_target_schema}.my_second_dbt_model;",
            ]
        )
        # Should fail because table doesn't exist in prod schema
        assert result.exit_code == 1, "Table should not exist in prod schema yet"
        assert (
            "does not exist" in result.output.lower()
            or "object does not exist" in result.output.lower()
        )

        # Now execute with explicit target=prod
        result = runner.invoke_passthrough_with_connection(
            args=[
                "dbt",
                "execute",
            ],
            passthrough_args=[name, "run", "--target=prod"],
        )

        assert result.exit_code == 0, result.output
        assert "Done. PASS=2 WARN=0 ERROR=0 SKIP=0 TOTAL=2" in result.output

        result = runner.invoke_with_connection_json(
            [
                "sql",
                "-q",
                f"select count(*) as COUNT from {snowflake_session.database}.{second_target_schema}.my_second_dbt_model;",
            ]
        )
        assert len(result.json) == 1, result.json
        assert result.json[0]["COUNT"] == 1, result.json[0]


@pytest.mark.integration
@pytest.mark.qa_only
def test_dbt_deploy_with_external_access_integrations(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project_with_external_deps") as root_dir:
        # Given a local dbt project with external dependencies
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_external_deps_{ts}"
        # Account-level EAIs from integration_account_setup.sql. Creating
        # integrations requires CREATE INTEGRATION, which Jenkins INTEGRATION_TESTS
        # may not have until ACCOUNTADMIN re-runs that script.
        ext_access_integration = "DBT_HUB_ACCESS_INTEGRATION"

        _setup_dbt_profile(root_dir, snowflake_session)

        # Deploy dbt project with external access integrations
        result = runner.invoke_with_connection_json(
            [
                "dbt",
                "deploy",
                name,
                "--external-access-integration",
                ext_access_integration,
            ]
        )
        assert result.exit_code == 0, result.output

        # Verify the dbt project was created
        _verify_dbt_project_exists(runner, name)

        # Run the dbt models that use external package macros
        result = runner.invoke_passthrough_with_connection(
            args=["dbt", "execute"], passthrough_args=[name, "run"]
        )
        assert result.exit_code == 0, result.output

        # Deploy dbt project once again to confirm that altering works
        second_access_integration = "DBT_HUB_ACCESS_INTEGRATION_2"

        result = runner.invoke_with_connection_json(
            [
                "dbt",
                "deploy",
                name,
                "--external-access-integration",
                ext_access_integration,
                "--external-access-integration",
                second_access_integration,
            ]
        )
        assert result.exit_code == 0, result.output

        result = runner.invoke_with_connection_json(["dbt", "describe", name])
        assert ext_access_integration in result.json[0]["external_access_integrations"]
        assert (
            second_access_integration in result.json[0]["external_access_integrations"]
        )

        # Do not drop account-setup EAIs.


@pytest.mark.integration
@pytest.mark.qa_only
def test_execute_deps_with_external_access_integration(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    """With --no-auto-compile, deploy skips dbt deps even when the object has an
    EAI, and the object's EAI doesn't grant egress to a later deps execution.
    --external-access-integration on execute supplies it for that run.
    """
    with project_directory("dbt_project_with_external_deps") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_execute_eai_{ts}"
        # Account-level EAI from integration_account_setup.sql.
        ext_access_integration = "DBT_HUB_ACCESS_INTEGRATION"

        _setup_dbt_profile(root_dir, snowflake_session)
        result = runner.invoke_with_connection_json(
            [
                "dbt",
                "deploy",
                name,
                "--external-access-integration",
                ext_access_integration,
                "--no-auto-compile",
            ]
        )
        assert result.exit_code == 0, result.output

        # Execute options must be placed before the dbt command. --writeback
        # persists the installed packages to the live version for the next run.
        result = runner.invoke_passthrough_with_connection(
            args=[
                "dbt",
                "execute",
                "--external-access-integration",
                ext_access_integration,
                "--writeback",
            ],
            passthrough_args=[name, "deps"],
        )
        assert result.exit_code == 0, result.output

        result = runner.invoke_passthrough_with_connection(
            args=["dbt", "execute"], passthrough_args=[name, "run"]
        )
        assert result.exit_code == 0, result.output
        assert "PASS=2" in result.output and "ERROR=0" in result.output

        # Do not drop account-setup EAIs.


def _allowed_authentication_secret(runner, integration_name: str) -> str:
    """Return the first secret an account-setup integration allows. Its database
    is the account's main_database, which differs between test accounts."""
    result = runner.invoke_with_connection_json(
        ["sql", "-q", f"DESC INTEGRATION {integration_name}"]
    )
    assert result.exit_code == 0, result.output
    value = next(
        row["property_value"]
        for row in result.json
        if row["property"] == "ALLOWED_AUTHENTICATION_SECRETS"
    )
    secrets = [s.strip() for s in value.strip("[]").split(",") if s.strip()]
    assert secrets, f"{integration_name} allows no secrets: {value}"
    return secrets[0]


@pytest.mark.integration
@pytest.mark.qa_only
def test_execute_with_external_access_integration_dbt_version_and_env_secrets(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    """An env.yml environment that reads a Snowflake secret needs an EAI that
    allows the secret. When the object was deployed without one, the user
    supplies it on execute, often together with --dbt-version and --env.
    """
    with project_directory("dbt_project_with_env_vars") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_execute_eai_env_secret_{ts}"
        # Account-level EAI from integration_account_setup.sql; allows test_secret.
        ext_access_integration = "SNOWFLAKE_DOCS_ACCESS_INTEGRATION"
        secret = _allowed_authentication_secret(runner, ext_access_integration)

        _setup_dbt_profile(root_dir, snowflake_session)
        # Only prod reads the secret, so deploy-time compile with dev needs no EAI.
        (root_dir / ENV_FILENAME).write_text(
            yaml.dump(
                {
                    "env_config": {
                        "default_environment": "dev",
                        "environments": [
                            {
                                "name": "dev",
                                "env": {"DBT_FOO": "dev_foo", "DBT_BAR": "dev_bar"},
                            },
                            {
                                "name": "prod",
                                "env": {"DBT_FOO": "prod_foo", "DBT_BAR": "prod_bar"},
                                "secrets": [
                                    {
                                        "snowflake_secret": secret,
                                        "env_var_name": "DBT_ENV_SECRET_TEST_TOKEN",
                                    }
                                ],
                            },
                        ],
                    }
                },
                sort_keys=False,
            )
        )

        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--dbt-version", "1.9.4"]
        )
        assert result.exit_code == 0, result.output
        _assert_dbt_version(name, runner, "1.9.4")

        # Control: the object has no EAI, so the prod secret can't be resolved.
        result = runner.invoke_passthrough_with_connection(
            args=["dbt", "execute", "--dbt-version=1.10.15", "--env=prod"],
            passthrough_args=[name, "run"],
        )
        assert result.exit_code != 0, result.output
        assert "513342" in result.output, result.output

        result = runner.invoke_passthrough_with_connection(
            args=[
                "dbt",
                "execute",
                "--external-access-integration",
                ext_access_integration,
                "--dbt-version=1.10.15",
                "--env=prod",
            ],
            passthrough_args=[name, "run"],
        )
        assert result.exit_code == 0, result.output
        assert "Running with dbt=1.10.15" in result.output
        assert "PASS=1" in result.output and "ERROR=0" in result.output

        result = runner.invoke_with_connection_json(
            ["sql", "-q", "select foo, bar from my_first_dbt_model;"]
        )
        assert result.exit_code == 0, result.output
        assert result.json == [{"FOO": "prod_foo", "BAR": "prod_bar"}], result.json

        # Do not drop account-setup EAIs.


@pytest.mark.integration
def test_deploy_project_with_local_deps(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project_with_local_deps") as root_dir:
        # Given a local dbt project
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_{ts}"
        fqn = FQN.from_string(
            f"{snowflake_session.database}.{snowflake_session.schema}.{name}"
        )

        _setup_dbt_profile(root_dir, snowflake_session)
        result = runner.invoke_with_connection_json(
            [
                "dbt",
                "deploy",
                str(fqn),
                "--install-local-deps",
            ]
        )
        assert result.exit_code == 0, result.output

        # Verify the dbt project was created
        _verify_dbt_project_exists(runner, name)

        result = runner.invoke_passthrough_with_connection(
            args=["dbt", "execute"], passthrough_args=[name, "run"]
        )
        assert result.exit_code == 0, result.output

        # Make sure that uppercasing macro was used
        result = runner.invoke_with_connection_json(
            [
                "sql",
                "-q",
                f"select uppercase_name from {snowflake_session.database}.{snowflake_session.schema}.first_model_with_local;",
            ]
        )
        assert result.exit_code == 0, result.output
        assert all(
            map(lambda x: x["UPPERCASE_NAME"].isupper(), result.json)
        ), result.json


@pytest.mark.integration
def test_redeploy_with_local_deps_when_project_has_no_external_access_integration(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project_with_local_deps") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_{ts}"
        fqn = FQN.from_string(
            f"{snowflake_session.database}.{snowflake_session.schema}.{name}"
        )
        _setup_dbt_profile(root_dir, snowflake_session)

        # Given a dbt project object created without --install-local-deps, so it
        # has no external access integration. The package is bundled in
        # dbt_packages/ so that the first deployment compiles without dbt deps.
        bundled_packages = root_dir / "dbt_packages"
        shutil.copytree(
            root_dir / "local_packages" / "uppercase_utils",
            bundled_packages / "uppercase_utils",
        )
        result = runner.invoke_with_connection_json(["dbt", "deploy", str(fqn)])
        assert result.exit_code == 0, result.output
        result = runner.invoke_with_connection_json(["dbt", "describe", name])
        assert result.exit_code == 0, result.output
        assert result.json[0]["external_access_integrations"] is None

        # When it is redeployed with --install-local-deps and without the bundle
        shutil.rmtree(bundled_packages)
        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", str(fqn), "--install-local-deps"]
        )
        assert result.exit_code == 0, result.output

        # Then the object has an empty list, and deployment ran dbt deps
        result = runner.invoke_with_connection_json(["dbt", "describe", name])
        assert result.exit_code == 0, result.output
        assert result.json[0]["external_access_integrations"] == "[]"

        result = runner.invoke_passthrough_with_connection(
            args=["dbt", "execute"], passthrough_args=[name, "run"]
        )
        assert result.exit_code == 0, result.output


@pytest.mark.integration
def test_execute_with_variables(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project_with_variables") as root_dir:
        # Given a local dbt project
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_{ts}"

        # deploy for the first time
        _setup_dbt_profile(root_dir, snowflake_session)
        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        # 1. run and provide one variable with simplified syntax.
        # The other variable should default to the value from dbt_project.yml
        result = runner.invoke_passthrough_with_connection(
            args=[
                "dbt",
                "execute",
            ],
            passthrough_args=[name, "run", "--vars", "env: local"],
        )

        assert result.exit_code == 0, result.output

        result = runner.invoke_with_connection_json(
            ["sql", "-q", "select env_tmpl, user_tmpl from my_second_dbt_model;"]
        )
        assert len(result.json) == 1, result.json
        assert result.json[0]["ENV_TMPL"] == "local", result.json[0]
        assert result.json[0]["USER_TMPL"] == "default", result.json[0]

        # 2. run and provide both variables without double quotes
        result = runner.invoke_passthrough_with_connection(
            args=[
                "dbt",
                "execute",
            ],
            passthrough_args=[name, "run", "--vars", "{env: stage, user: stage_user}"],
        )

        assert result.exit_code == 0, result.output

        result = runner.invoke_with_connection_json(
            ["sql", "-q", "select env_tmpl, user_tmpl from my_second_dbt_model;"]
        )
        assert len(result.json) == 1, result.json
        assert result.json[0]["ENV_TMPL"] == "stage", result.json[0]
        assert result.json[0]["USER_TMPL"] == "stage_user", result.json[0]

        # 3. run and provide both variables wrapped with double quotes
        result = runner.invoke_passthrough_with_connection(
            args=[
                "dbt",
                "execute",
            ],
            passthrough_args=[
                name,
                "run",
                "--vars",
                '{"env": "prod", "user": "prod_user"}',
            ],
        )

        assert result.exit_code == 0, result.output

        result = runner.invoke_with_connection_json(
            ["sql", "-q", "select env_tmpl, user_tmpl from my_second_dbt_model;"]
        )
        assert len(result.json) == 1, result.json
        assert result.json[0]["ENV_TMPL"] == "prod", result.json[0]
        assert result.json[0]["USER_TMPL"] == "prod_user", result.json[0]


@pytest.mark.integration
def test_deploy_with_dbt_version(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_version_{ts}"

        _setup_dbt_profile(root_dir, snowflake_session)

        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--dbt-version", "1.9.4"]
        )
        assert result.exit_code == 0, result.output
        _assert_dbt_version(name, runner, "1.9.4")

        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--dbt-version", "1.10.15"]
        )
        assert result.exit_code == 0, result.output
        _assert_dbt_version(name, runner, "1.10.15")


@pytest.mark.integration
@pytest.mark.qa_only
@pytest.mark.skip(
    reason="qa6 DESCRIBE dbt does not populate last_deployed_from (Jenkins #881); not an account-setup issue"
)
def test_deploy_with_git_commit_and_branch(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_git_metadata_{ts}"

        _setup_dbt_profile(root_dir, snowflake_session)

        result = runner.invoke_with_connection_json(
            [
                "dbt",
                "deploy",
                name,
                "--git-commit",
                "abc123deadbeef",
                "--git-branch",
                "main",
            ]
        )
        assert result.exit_code == 0, result.output
        _assert_last_deployed_from(name, runner, "abc123deadbeef", "main")

        result = runner.invoke_with_connection_json(
            [
                "dbt",
                "deploy",
                name,
                "--git-commit",
                "newcommithash",
                "--git-branch",
                "feature-x",
            ]
        )
        assert result.exit_code == 0, result.output
        _assert_last_deployed_from(name, runner, "newcommithash", "feature-x")


@pytest.mark.integration
@pytest.mark.qa_only
@pytest.mark.skip(
    reason="qa6 DESCRIBE dbt does not populate last_deployed_from (Jenkins #881); not an account-setup issue"
)
def test_deploy_auto_detects_git_metadata_in_github_actions(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_gha_autodetect_{ts}"

        _setup_dbt_profile(root_dir, snowflake_session)

        # Simulate a GitHub Actions push run. With no explicit flags, the commit and
        # branch are auto-detected from GITHUB_SHA / GITHUB_REF_NAME.
        gha_env = {
            "GITHUB_ACTIONS": "true",
            "GITHUB_EVENT_NAME": "push",
            "GITHUB_SHA": "autodetectedsha123",
            "GITHUB_HEAD_REF": "",
            "GITHUB_REF_NAME": "main",
        }
        with mock.patch.dict(os.environ, gha_env):
            result = runner.invoke_with_connection_json(["dbt", "deploy", name])

        assert result.exit_code == 0, result.output
        _assert_last_deployed_from(name, runner, "autodetectedsha123", "main")


@pytest.mark.integration
def test_execute_with_dbt_version(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    with project_directory("dbt_project") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_exec_version_{ts}"

        _setup_dbt_profile(root_dir, snowflake_session)

        result = runner.invoke_with_connection_json(
            ["dbt", "deploy", name, "--dbt-version", "1.9.4"]
        )
        assert result.exit_code == 0, result.output
        _assert_dbt_version(name, runner, "1.9.4")

        result = runner.invoke_passthrough_with_connection(
            args=[
                "dbt",
                "execute",
                "--dbt-version=1.10.15",
            ],
            passthrough_args=[name, "run"],
        )

        assert result.exit_code == 0, result.output
        assert "Running with dbt=1.10.15" in result.output
        assert "Done. PASS=2 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=2" in result.output


@pytest.mark.integration
def test_execute_with_env_and_env_vars(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    """Exercise --env and --env-vars against a real Snowflake DBT PROJECT.

    The fixture model reads DBT_FOO and DBT_BAR via dbt env_var() with a
    "unset" default. env.yml defines two environments (dev, prod), each
    setting both vars. We verify that:
      * --env=dev applies the dev block
      * --env=prod applies the prod block
      * --env=prod --env-vars '{"DBT_FOO": "..."}' overrides DBT_FOO while
        DBT_BAR still comes from env.yml
      * --env=NO_ENV skips env.yml so env_var() falls back to the default
    """
    with project_directory("dbt_project_with_env_vars") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_env_{ts}"

        _setup_dbt_profile(root_dir, snowflake_session)
        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        def _run_and_fetch(extra_args: list[str]) -> dict:
            run_result = runner.invoke_passthrough_with_connection(
                args=["dbt", "execute", *extra_args],
                passthrough_args=[name, "run"],
            )
            assert run_result.exit_code == 0, run_result.output

            query_result = runner.invoke_with_connection_json(
                ["sql", "-q", "select foo, bar from my_first_dbt_model;"]
            )
            assert query_result.exit_code == 0, query_result.output
            assert len(query_result.json) == 1, query_result.json
            return query_result.json[0]

        # 1. --env=dev → dev block from env.yml
        row = _run_and_fetch(["--env=dev"])
        assert row["FOO"] == "dev_foo", row
        assert row["BAR"] == "dev_bar", row

        # 2. --env=prod → prod block from env.yml
        row = _run_and_fetch(["--env=prod"])
        assert row["FOO"] == "prod_foo", row
        assert row["BAR"] == "prod_bar", row

        # 3. --env-vars overrides one key from the prod block
        row = _run_and_fetch(
            ["--env=prod", "--env-vars", '{"DBT_FOO": "override_foo"}']
        )
        assert row["FOO"] == "override_foo", row
        assert row["BAR"] == "prod_bar", row

        # 4. --env=NO_ENV skips env.yml → env_var() default fires
        row = _run_and_fetch(["--env=NO_ENV"])
        assert row["FOO"] == "unset", row
        assert row["BAR"] == "unset", row

        # 5. --env-vars without --env still applies (and env.yml's
        # default_environment 'dev' provides the un-overridden var)
        row = _run_and_fetch(["--env-vars", '{"DBT_FOO": "only_foo"}'])
        assert row["FOO"] == "only_foo", row
        assert row["BAR"] == "dev_bar", row


@pytest.mark.integration
def test_execute_with_use_shell_env_vars(
    runner,
    snowflake_session,
    test_database,
    project_directory,
    monkeypatch,
):
    """Exercise --use-shell-env-vars against a real Snowflake DBT PROJECT.

    Reuses the sibling's `dbt_project_with_env_vars` fixture project. The
    integration runner uses an in-process CliRunner, so monkeypatch.setenv
    is visible to os.environ inside the CLI code.

    Verifies:
      * shell DBT_FOO/DBT_BAR forwarded → overrides env.yml's prod block
      * shell + --env-vars → explicit --env-vars wins on collision
      * shell + --env=NO_ENV → shell vars apply, env.yml skipped
      * DBT_ENV_SECRET_* in shell → silently dropped client-side
      * empty shell + --use-shell-env-vars → env.yml provides values
    """
    # Strip any stray DBT_* leakage from the runner's env first.
    for k in list(os.environ):
        if k.startswith("DBT_"):
            monkeypatch.delenv(k, raising=False)

    with project_directory("dbt_project_with_env_vars") as root_dir:
        ts = int(datetime.datetime.now().timestamp())
        name = f"dbt_project_shell_env_{ts}"

        _setup_dbt_profile(root_dir, snowflake_session)
        result = runner.invoke_with_connection_json(["dbt", "deploy", name])
        assert result.exit_code == 0, result.output

        def _run_and_fetch(extra_args: list[str]) -> dict:
            run_result = runner.invoke_passthrough_with_connection(
                args=["dbt", "execute", *extra_args],
                passthrough_args=[name, "run"],
            )
            assert run_result.exit_code == 0, run_result.output

            query_result = runner.invoke_with_connection_json(
                ["sql", "-q", "select foo, bar from my_first_dbt_model;"]
            )
            assert query_result.exit_code == 0, query_result.output
            assert len(query_result.json) == 1, query_result.json
            return query_result.json[0]

        # 1. shell vars forwarded; override env.yml's prod block.
        monkeypatch.setenv("DBT_FOO", "shell_foo")
        monkeypatch.setenv("DBT_BAR", "shell_bar")
        row = _run_and_fetch(["--use-shell-env-vars", "--env=prod"])
        assert row["FOO"] == "shell_foo", row
        assert row["BAR"] == "shell_bar", row

        # 2. --env-vars beats shell on collision; shell still provides BAR.
        row = _run_and_fetch(
            [
                "--use-shell-env-vars",
                "--env-vars",
                '{"DBT_FOO": "explicit_foo"}',
                "--env=prod",
            ]
        )
        assert row["FOO"] == "explicit_foo", row
        assert row["BAR"] == "shell_bar", row

        # 3. --env=NO_ENV skips env.yml; shell still forwards.
        monkeypatch.delenv("DBT_BAR", raising=False)
        row = _run_and_fetch(["--use-shell-env-vars", "--env=NO_ENV"])
        assert row["FOO"] == "shell_foo", row
        assert row["BAR"] == "unset", row

        # 4. DBT_ENV_SECRET_* dropped client-side; doesn't reach the server.
        monkeypatch.setenv("DBT_ENV_SECRET_TOKEN", "should_not_appear")
        run_result = runner.invoke_passthrough_with_connection(
            args=["dbt", "execute", "--use-shell-env-vars", "--env=NO_ENV"],
            passthrough_args=[name, "run"],
        )
        assert run_result.exit_code == 0, run_result.output
        assert "should_not_appear" not in run_result.output
        monkeypatch.delenv("DBT_ENV_SECRET_TOKEN", raising=False)

        # 5. Empty shell + --use-shell-env-vars → env.yml provides values,
        # pipeline succeeds with the empty-state info message.
        monkeypatch.delenv("DBT_FOO", raising=False)
        row = _run_and_fetch(["--use-shell-env-vars", "--env=prod"])
        assert row["FOO"] == "prod_foo", row
        assert row["BAR"] == "prod_bar", row


@pytest.mark.integration
def test_deploy_dbt_projects_profiles_precedence(
    runner,
    snowflake_session,
    test_database,
    project_directory,
):
    """
    What: End to end, a dbt_projects_profiles.yml in --profiles-dir takes
          precedence over profiles.yml, and the deployed project runs with it.
    How: Put profiles.yml (dev target -> the session schema) and
         dbt_projects_profiles.yml (dev target -> a distinct override schema) in a
         separate --profiles-dir, then deploy and execute `run`.
    Expected: the model materializes in the override schema, proving
              dbt_projects_profiles.yml won over profiles.yml through the full
              deploy + execute flow.

    The server side of this feature (SNOW-3659937) is enabled by default, so no
    account setup is needed.
    """
    ts = int(datetime.datetime.now().timestamp())
    override_schema = f"{snowflake_session.schema}_DBTPROJ_{ts}"
    snowflake_session.execute_string(
        f"CREATE SCHEMA IF NOT EXISTS {snowflake_session.database}.{override_schema}"
    )
    try:
        with project_directory("dbt_project") as root_dir:
            name = f"dbt_projects_profiles_{ts}"

            # profiles.yml -> the session schema
            _setup_dbt_profile(root_dir, snowflake_session)

            # Move profiles into a separate --profiles-dir and add the
            # Snowflake-specific file (-> override schema), so the only profiles
            # file the CLI stages is the one it resolves.
            profiles_dir = Path(root_dir) / "profiles"
            profiles_dir.mkdir(parents=True, exist_ok=True)
            (root_dir / PROFILES_FILENAME).rename(profiles_dir / PROFILES_FILENAME)
            _write_dbt_projects_profile(profiles_dir, override_schema)

            result = runner.invoke_with_connection_json(
                [
                    "dbt",
                    "deploy",
                    name,
                    "--profiles-dir",
                    str(profiles_dir.resolve()),
                ]
            )
            assert result.exit_code == 0, result.output

            result = runner.invoke_passthrough_with_connection(
                args=["dbt", "execute"],
                passthrough_args=[name, "run"],
            )
            assert result.exit_code == 0, result.output
            assert "Done. PASS=2 WARN=0 ERROR=0 SKIP=0 TOTAL=2" in result.output

            # The model landed in the override schema => dbt_projects_profiles.yml
            # was used, not profiles.yml.
            result = runner.invoke_with_connection_json(
                [
                    "sql",
                    "-q",
                    f"select count(*) as COUNT from "
                    f"{snowflake_session.database}.{override_schema}.my_second_dbt_model;",
                ]
            )
            assert result.exit_code == 0, result.output
            assert len(result.json) == 1, result.json
            assert result.json[0]["COUNT"] == 1, result.json[0]
    finally:
        snowflake_session.execute_string(
            f"DROP SCHEMA IF EXISTS {snowflake_session.database}.{override_schema}"
        )
