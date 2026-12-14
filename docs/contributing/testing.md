<!--
 Copyright (c) 2024 Snowflake Inc.

 Licensed under the Apache License, Version 2.0 (the "License");
 you may not use this file except in compliance with the License.
 You may obtain a copy of the License at

 http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
 -->

# Testing

## What to run

The project has three test suites:

- **Unit tests** (`tests/`) — fast, no external dependencies, provide quick feedback during development.
  - **Snapshot tests** (subset of unit tests) — capture and verify CLI output formatting. Stored as `.ambr` files in `tests/__snapshots__/`.
- **Integration tests** (`tests_integration/`) — test against a real Snowflake backend. Require a live connection.
- **E2E tests** (`tests_e2e/`) — install the CLI from scratch in a clean virtualenv and run commands against a real Snowflake backend. Require a live connection.

```bash
hatch run test                              # full unit suite (includes snapshots)
hatch run pytest tests/<file>              # single file
hatch run pytest tests/<file>::<test>      # single test
```

| Directory | Type | Requires connection | How to run |
|-----------|------|---------------------|------------|
| `tests/` | Unit | No | `hatch run test` |
| `tests_integration/` | Integration | Yes | `hatch run integration:test` |
| `tests_e2e/` | E2E | Yes | (not for most contributors) |
| `tests_common/` | Shared fixtures | — | (not run directly) |

## Snapshot tests

The project uses [syrupy](https://github.com/toptal/syrupy) for snapshot testing.
Snapshots are stored as `.ambr` files in `tests/__snapshots__/`.

When a snapshot test fails, it means the CLI output changed. If the change is
intentional, regenerate the snapshots:

```bash
hatch run pytest tests/ --snapshot-update
```

`tests_integration/__snapshots__/` and `tests_e2e/__snapshots__/` also contain
syrupy snapshots. Updating them requires running the respective test suite with
`--snapshot-update` and a live Snowflake connection.

Always review the `.ambr` diff before committing. Look for unexpected changes
alongside the intended ones.

### Snapshots capture hidden commands

Snapshot tests capture all commands including those hidden behind feature flags.
Any change to a hidden command — adding, removing, or renaming a command, flag,
or argument — requires regenerating snapshots even if the command is not
user-visible.

## Testing feature-flagged commands

Use the `with_feature_flags` helper from `tests_common/feature_flag_utils.py`:

```python
from tests_common.feature_flag_utils import with_feature_flags
from snowflake.cli.api.feature_flags import FeatureFlag

# As a decorator
@with_feature_flags({FeatureFlag.ENABLE_MY_FEATURE: True})
def test_my_command(runner):
    result = runner.invoke(["my-group", "my-command"])
    assert result.exit_code == 0

# As a context manager (useful in parametrized tests)
def test_my_command_parametrized(runner):
    with with_feature_flags({FeatureFlag.ENABLE_MY_FEATURE: True}):
        result = runner.invoke(["my-group", "my-command"])
        assert result.exit_code == 0
```

Do not enable feature flags by setting environment variables in tests. Use the
helper — it scopes the flag correctly and avoids cross-test contamination.

## What a good unit test covers

- The happy path
- Error paths — assert `result.exit_code != 0` and check the error message
- `result.exit_code` assertion on every invoke — do not only check output

## Fixtures

Unit-only fixtures belong in `tests/conftest.py`. Fixtures shared between unit
and integration tests belong in `tests_common/conftest.py`. Do not import
fixtures from `tests_integration/` into unit tests — the two directories have
different assumptions about what's available.

The fixtures you'll reach for most often in unit tests:

| Fixture | What it gives you |
|---------|-------------------|
| `runner` | `SnowCLIRunner` — invoke CLI commands via `runner.invoke(["cmd", "subcmd"])`. Use `runner.invoke_via_typer(...)` for the Typer wrapper (see below). |
| `mock_cursor` | Factory: `mock_cursor(rows, columns)` → `MockCursor`. Use this to build fake Snowflake responses. |
| `mock_ctx` | Factory: `mock_ctx(cursor=...)` → `MockConnectionCtx`. Wraps a `mock_cursor` in a connection context. |
| `mock_connect` | Patches `snowflake.connector.connect` to return a `mock_ctx()`. Use when you need the full connection stack mocked. |
| `mock_statement_success` | Returns a `mock_cursor` pre-loaded with `"Statement executed successfully."` |
| `temporary_directory` | `Path` to a fresh temp dir; cleaned up after the test. |
| `project_directory` | Copies a test-project fixture into `temporary_directory` and `chdir`s into it. |
| `config_manager` | Isolated `ConfigManager` backed by the test config file. |

Prefer these fixtures over writing your own `@mock.patch` decorators — they
handle common setup correctly and keep tests consistent.

`runner.invoke` uses `typer.testing.CliRunner`, which unwraps to the Click
command and never runs `SnowCliMainTyper.__call__`. For spans that live on
that wrapper (`core.config.load` peek, `core.startup.auto_upgrade`), call
`runner.invoke_via_typer(...)` instead.

## Testing trace spans

Do not assert the full `completed_spans` list. Other code will add spans,
and a global pin will fail for the wrong owner. Scope with `CompletedSpans`
from `tests_common.span_assert`, then assert inside that view.

A command tree:

```python
from tests_common.span_assert import CompletedSpans, span

CompletedSpans.from_result(mock_telemetry).under("action.app.deploy").assert_exactly(
    span("action.app.deploy"),
    span("action.app_pkg.deploy", parent="action.app.deploy"),
    span("bundle", parent="action.app_pkg.deploy"),
)
```

A prefix owned by one team, ignoring everyone else:

```python
spans = CompletedSpans.from_result(mocked_ctx).prefix("cmd.dbt.deploy.")
spans.assert_exactly(
    span("cmd.dbt.deploy.validate"),
    span("cmd.dbt.deploy.upload"),
)
spans.assert_absent("core.config.load")
```

`span("name")` is a root. `span("name", parent="...")` is a child.

A failure, on the error event (a failed run sends both events):

```python
spans = CompletedSpans.from_error(mock_connect.mocked_ctx).prefix("cmd.dbt.execute.")
spans.assert_error("cmd.dbt.execute.process", "ProgrammingError", code=3001)
```

For spans recorded on `SnowCliMainTyper.__call__` (config peek,
auto-upgrade), use `runner.invoke_via_typer`, not `runner.invoke`.

For a command you instrument, test:

1. a success path for each flag that changes the flow;
2. one failure per phase and per step, with the original error class and code;
3. a canary: put a marker string in every user value, including mocked server
   responses, fail the command at each phase, and assert that the marker is in
   no event (compare in lower case). Where the failure message can carry the
   marker, first assert that it does, or the case cannot fail.

Spans come breadth-first, so `assert_exactly` lists every depth-1 span before
any depth-2 span. To fail one query, replace `mock_connect.mocked_ctx.execute_string`
with a function that dispatches on the query prefix. The root `conftest.py`
already resets metrics before each test.

See `tests/test_span_assert.py` for the rest of the helper.

## Random test order

Tests run in random order by default (via pytest-randomly). If a test fails
intermittently, re-run it in the same order using the seed printed at the top of
the test run:

```bash
hatch run pytest tests/ --randomly-seed=<number>
```

## Integration test environment setup

Integration tests connect using a dedicated `integration` connection. Set these
environment variables before running them:

```bash
SNOWFLAKE_CONNECTIONS_INTEGRATION_AUTHENTICATOR=SNOWFLAKE_JWT
SNOWFLAKE_CONNECTIONS_INTEGRATION_HOST=<host>
SNOWFLAKE_CONNECTIONS_INTEGRATION_ACCOUNT=<account>
SNOWFLAKE_CONNECTIONS_INTEGRATION_USER=<user>
SNOWFLAKE_CONNECTIONS_INTEGRATION_PRIVATE_KEY_PATH=<path>   # preferred
# SNOWFLAKE_CONNECTIONS_INTEGRATION_PRIVATE_KEY_FILE=<path> # alternative
# SNOWFLAKE_CONNECTIONS_INTEGRATION_PRIVATE_KEY_RAW=<key>   # load key from env
SNOWFLAKE_CONNECTIONS_INTEGRATION_ROLE=<role>
SNOWFLAKE_CONNECTIONS_INTEGRATION_DATABASE=<database>
SNOWFLAKE_CONNECTIONS_INTEGRATION_WAREHOUSE=<warehouse>
```

To prepare the account, run the setup script with `ACCOUNTADMIN`:

```bash
snow sql \
  -f tests_integration/scripts/integration_account_setup.sql \
  -D "user=${SNOWFLAKE_CONNECTIONS_INTEGRATION_USER}" \
  -D "role=${SNOWFLAKE_CONNECTIONS_INTEGRATION_ROLE}" \
  -D "warehouse=${SNOWFLAKE_CONNECTIONS_INTEGRATION_WAREHOUSE}" \
  -D "main_database=${SNOWFLAKE_CONNECTIONS_INTEGRATION_DATABASE}" \
  -c <your_connection_name>
```

## Integration test layout

`tests_integration/` talks to a live Snowflake account. Subdirectories:

| Path | Role |
|------|------|
| `apps/` | Snowflake App Runtime setup/deploy (no full container build unless noted) |
| `nativeapp/` | Native Apps package/app lifecycle |
| `tests_using_container_services/` | SPCS services, Streamlit container runtime, App Runtime full deploy |
| `scripts/` | Account bootstrap SQL (`integration_account_setup.sql`) |
| `test_data/` | Project fixtures copied into temp dirs |
| `config/` | Connection TOML stubs; secrets come from env vars |
| `testing_utils/` | Shared IT helpers |

Hatch suite commands (see `pyproject.toml`):

```bash
hatch run integration:test                     # ITs except qa_only and container-services
hatch run integration:test_core                # same, also ignores nativeapp/
hatch run integration:test_nativeapp           # nativeapp/ only
hatch run integration:test_container_services  # tests_using_container_services/
hatch run integration:test_qa                  # integration and not no_qa (includes qa_only)
hatch run integration:test_gov                 # integration, not no_qa, not qa_only
```

Tests that already fail on `main` go in `tests_common/quarantine.txt`, one node id per line, with the date and reason after `#`. On a pull request the listed test is xfailed after the deflake retry, and the job stays green. The daily cron and pushes to `main` do not read the list, so `main` stays red until the test is fixed. A pull request that edits the test's file does not get the xfail. A listed test that passes is reported as XPASS and does not fail the job; delete that line.

Run one nodeid without xdist/deflake (first failure stays visible):

```bash
hatch run integration:pytest -vv -n0 \
  tests_integration/test_dbt.py::test_dbt_deploy_with_external_access_integrations
```

`qa_only` tests are excluded from `integration:test` / GitHub Actions and included in `integration:test_qa` (Jenkins QA). `no_qa` tests are excluded from `integration:test_qa`. Hatch `integration:test_gov` (`scripts/run_tests_gov.sh`, Python 3.11) is the gov suite shape: the same marker intersection as QA ∩ commercial, plus the SPCS `--ignore` used by commercial `integration:test` / preprod. Extra pytest args can be passed as `PYTEST_ARGS`. The session fixture `_warm_up_spcs_compute_pool` runs only when `SNOWFLAKE_CONNECTIONS_INTEGRATION_HOST` contains `qa` (`IS_QA`).

GitHub Actions uses org secrets against a non-QA account (`integration:test_core` / `test_nativeapp`, plus a separate container-services workflow). The Jenkins RT job uses the team's QA account. Host, account, user, and credential access for that job live on the internal [Snowflake CLI Jenkins](https://snowflakecomputing.atlassian.net/wiki/spaces/EN/pages/3622371345) page — do not copy those identifiers or keys into this repository.

After changing `integration_account_setup.sql`, an ACCOUNTADMIN must re-run the script against the target account. Do not apply the full script from a developer workstation onto the shared QA account without review.

The Jenkins `RT-Snowflake-CLI` job (`run_tests_qa.sh` in the internal jenkins_utils repo) does **not** apply this setup SQL. New grants and EAIs (for example `CREATE INTEGRATION`, `dbt_hub_access_integration`) are inert on qa6 until ACCOUNTADMIN runs the script once.

## Pytest markers

| Marker | Meaning |
|--------|---------|
| `integration` | Requires live Snowflake connection |
| `e2e` | Runs against a freshly installed CLI in a clean venv |
| `no_qa` | Exclude from QA runs |
| `qa_only` | Run only in QA environments |
| `spcs` | Snowpark Container Services unit-test marker (excluded from default `hatch run test`) |
| `no_ud` | Incompatible with the Universal Driver |
| `integration_experimental` | Opt-in experimental ITs; excluded from default unit and integration suites |

The default `hatch run test` run excludes `integration`, `performance`, `e2e`,
`spcs`, `loaded_modules`, and `integration_experimental` markers.
