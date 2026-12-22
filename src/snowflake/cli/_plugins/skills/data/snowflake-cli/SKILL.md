---
name: snowflake-cli
description: "Use the Snowflake CLI (`snow`) to work with Snowflake from the terminal: install it, connect and sign in with Snowflake OAuth (`snow auth login`), run SQL, load and move files with stages, and deploy projects. Use for any request to set up Snowflake on a machine, connect or sign in to an account, run queries or SQL files, upload or download files, get a local CSV into Snowflake as a table, PUT/GET/COPY INTO, or fix and deploy a Snowpark project (snowflake.yml) with functions, procedures or apps. Triggers: snowflake cli, snow, snow auth login, snow sql, snow connection, snow stage, snow snowpark deploy, snowflake.yml, load csv into snowflake, upload to stage, download from stage, install snow, connect to snowflake, oauth."
---

# Snowflake CLI

`snow` is the Snowflake command line. Use it for anything that touches local files: PUT, GET, SQL files and deploys. Plain queries can go through the SQL tool or `snow sql -q "..."`.

## Work efficiently
- `snow sql -q` accepts several `;`-separated statements in one call. Batch related DDL, PUT, COPY, and verification statements together once approved.
- Chain each action with its verification step (e.g. `PUT ...` followed by `LIST`, or `GET ...` followed by listing the output directory).
- Run `snow <cmd> --help` only for flags not covered here.

## Resolve context first (one call)
```
snow sql -q "select current_role(), current_warehouse(), current_database(), current_schema(); show schemas in account"
```
- If the database or schema is NULL, unqualified names fail. This holds even when the request says "the current schema" or "my stage".
- Never assume a `PUBLIC` schema exists.
- **Object should exist:** find it with `SHOW STAGES LIKE '%<name>%' IN ACCOUNT` or `SHOW TABLES LIKE '%<name>%' IN ACCOUNT`.
- **Creating something new, or "the current schema" with none set:** use the schema whose name matches `CURRENT_ROLE()`. That is the session's own schema. Otherwise use the only writable scratch or user schema.
- Then use fully qualified `<database>.<schema>.<object>`, or pass `--database <database> --schema <schema>` to `snow`.
- Ask the user only if several candidates are equally plausible and nothing in the account or files decides it. Otherwise proceed with discovery and include the chosen location in the approval summary before creating objects.

## Get a local CSV into a queryable table
1. Inspect the local CSV header (first 5 lines) and total line count using your file tools or Python.
2. Resolve the target `<database>.<schema>` as described above and derive the table name from the file name (or the user's request).
3. **Approval checkpoint:** Show the source file, target `<database>.<schema>.<table>`, stage, file format, and whether the target table already exists with data. Wait for explicit user confirmation before executing.
4. Run the load and verification in one call with fully qualified names (`<database>.<schema>`). Note: `ORDER_ID` below is Snowflake's built-in column-position output column from `TABLE(INFER_SCHEMA(...))`, not a CSV column.
```
snow sql -q "
CREATE STAGE IF NOT EXISTS <database>.<schema>.<stage>;
CREATE FILE FORMAT IF NOT EXISTS <database>.<schema>.<file_format> TYPE=CSV PARSE_HEADER=TRUE FIELD_OPTIONALLY_ENCLOSED_BY='\"';
PUT file://<abs-path>/<file>.csv @<database>.<schema>.<stage> AUTO_COMPRESS=FALSE;
CREATE TABLE IF NOT EXISTS <database>.<schema>.<table> USING TEMPLATE (SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*)) WITHIN GROUP (ORDER BY ORDER_ID) FROM TABLE(INFER_SCHEMA(LOCATION=>'@<database>.<schema>.<stage>/<file>.csv', FILE_FORMAT=>'<database>.<schema>.<file_format>')));
COPY INTO <database>.<schema>.<table> FROM @<database>.<schema>.<stage>/<file>.csv FILE_FORMAT=(FORMAT_NAME='<database>.<schema>.<file_format>') MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE;
SELECT COUNT(*) FROM <database>.<schema>.<table>;"
```
5. Check that the row count equals the local CSV's line count minus the header line.
6. In the answer, name the table, stage, and file format.

If the table already exists with data, explicitly confirm before replacing or reloading it.

## Upload a file to a stage
Use `AUTO_COMPRESS=FALSE` whenever the file must stay readable as-is (e.g. plain CSV for COPY INTO).
- **Approval checkpoint:** Show the local file path, target stage, and whether `OVERWRITE=TRUE` will be used, and wait for explicit user confirmation before running `PUT`.
```
snow sql -q "PUT file://<abs-path>/<file>.csv @<database>.<schema>.<stage> AUTO_COMPRESS=FALSE; LIST @<database>.<schema>.<stage>;"
```
- Add `OVERWRITE=TRUE` only if the user explicitly asked to replace an existing staged file.
- The size `LIST` reports can differ from the local size because staged files are encrypted and padded. This is normal.

## Download from a stage
- **Whole stage or a single file:** `snow stage copy @<database>.<schema>.<stage> <out-dir>/`
- **Subset (by date, prefix, name):**
  1. Run `snow sql -q "LIST @<database>.<schema>.<stage>"` once to see the real path layout. Paths may be partitioned, such as `dt=YYYY-MM-DD/`.
  2. Create the local output directory if it does not exist (using file tools or `python -c "import pathlib; pathlib.Path('<out-dir>').mkdir(parents=True, exist_ok=True)"`), then run `GET` with an absolute `file://` path and a regex. `snow stage copy` has no `--pattern` option and does not expand globs.
  - The regex matches the full staged path, including the stage prefix, so start it with `.*/`.
  - Escape regex metacharacters where needed.
```
snow sql -q "GET @<database>.<schema>.<stage> file://<abs-path>/<out-dir>/ PATTERN='.*/<partition-or-prefix>.*'"
```
  3. List `<out-dir>` with your file tools or Python to confirm the downloaded files.
- **Strict match:** a glob like `abc-*` means names starting with `abc-`. Files like `abc.csv` or `x-abc.csv` must not match.
- **Error "file does not exist":** the pattern matched nothing. Re-check it against the `LIST` output.

## Snowpark project (snowflake.yml): fix and deploy
1. **Inspect the project upfront:** list the project files and read `snowflake.yml` along with all Python handler source files using your file tools before editing.
2. **Make `snowflake.yml` match the code:**
   - `src`/artifacts point to the directory that actually holds the code.
   - The handler is `<module>.<function>` and matches the real file and function name.
   - The function `name` matches the requested SQL name.
   - The signature arg types match the request (e.g. a whole number is `int`), and the return type matches what the code returns.
3. **Resolve the schema first**, using the context section, because deploy fails with no current database or schema.
4. **Approval checkpoint:** Show the planned `snowflake.yml` edits, the target `<database>.<schema>`, and any existing objects that `--replace` will overwrite. Wait for explicit user confirmation before writing edits or running `snow snowpark deploy`.
5. **Build, deploy, and verify** using the function name and a sample argument derived from `snowflake.yml` and the user's request:
   ```
   snow snowpark build
   snow snowpark deploy --replace --database <database> --schema <schema>
   snow sql -q "SELECT <database>.<schema>.<function_name>(<sample_arg>)"
   ```
   - If a schema name has special characters, quote it: `<database>."<schema>"`.
6. **Answer:** report what you changed in the project file, the fully qualified function, and the verified result.

## Run a SQL file with template variables
Files may contain `<% name %>` placeholders. Run the file itself and set the variables with `-D` (after confirming any state-changing statements in the file with the user):
```
snow sql -f <path/to/file.sql> -D "<key>=<value>" --database <database> --schema <schema>
```
Then verify, for example with `SELECT COUNT(*) FROM <database>.<schema>.<table>`. Unquoted identifiers are uppercased.

## Query results to a local file
Run the query with fully qualified names. Confirm the target file path with the user if writing would overwrite an existing file. Write the file with the exact header and columns requested, then read it back to verify. Keep the `ORDER BY` tie-breakers the request specifies.

## Install / set up a machine
1. **Check what exists:** run `snow --version`, `python --version` (or `python3 --version`), and check for `pipx` (`pipx --version`) or `pip` (`python -m pip --version`).
2. **Approval checkpoint (if `snow` is missing):** Show the install command (`pipx install snowflake-cli` if `pipx` is available, else `python -m pip install snowflake-cli`) and target Python environment, and wait for explicit user confirmation before installing.
3. **Confirm it resolves:** run `snow --version`. If `snow` is not found on `PATH`, find the user scripts directory via `python -m site --user-base` (its `bin` folder on macOS/Linux or `Scripts` folder on Windows), confirm with the user before updating `PATH`, and re-check `snow --version`.
4. **Check the connection:** run `snow connection list` (or `snow auth list`) and `snow connection test`. If no working connection exists, sign in with **Snowflake OAuth for local applications** (`snow auth login`) as described in **Connections** below.
5. **Answer:** report the exact version string printed by `snow --version`, how it was installed, and the connection status (name, account, user, role, warehouse).

## Connections
- Check existing connections with `snow connection list` or `snow auth list`, test with `snow connection test`, and pass `-c <name>` to select one.
- **Setting up a new connection on a developer machine (default):** Always use **Snowflake OAuth for local applications** via `snow auth login` unless the user explicitly provides static credentials (private key, PAT, or workload identity) for headless/CI automation. Do **not** try `externalbrowser`, password auth, or custom OAuth client credentials first.
  - **Approval checkpoint:** Before running `snow auth login` or writing/editing `config.toml`, show the target config file path (from `snow --info`) and the planned connection name and parameters (`account`, `role`, `warehouse`, `database`, `schema`, OAuth settings) and wait for explicit user confirmation before modifying `config.toml`.
  ```
  snow auth login <account> --role <role> --warehouse <warehouse> --database <database> --schema <schema>
  ```
  - Pass only the context flags you know (`--role`, `--warehouse`, `--database`, `--schema`, optional `--connection-name <name>`, `--no-default`). Do **not** pass `--user` (`snow auth login` discovers the session user from sign-in) and do **not** configure `oauth_client_id` or `oauth_client_secret` (local OAuth uses Snowflake's built-in client).
  - `snow auth login` writes a persistent local OAuth connection (`authenticator = "OAUTH_AUTHORIZATION_CODE"`, refresh-token `oauth_scope`, `client_store_temporary_credential = true`) to Snowflake CLI's `config.toml` (under `SNOWFLAKE_HOME` or the default `.snowflake` directory shown by `snow --info`) and sets it as the default connection.
  - **Headless / agent shell browser handoff:** When `snow auth login` cannot open a browser directly, it prints an `https://<account>.snowflakecomputing.com/oauth/authorize?...` sign-in URL. Share that exact URL verbatim with the user so they can complete sign-in in their browser. Once the user confirms sign-in (or returns a redirect URL), re-run the same `snow auth login` command (or pipe the redirect URL to stdin if provided); subsequent `snow` commands reuse the saved connection and cached tokens automatically.
  - **Windows fallback:** `snow auth login` is not supported on Windows. Locate `config.toml` via `snow --info` (in `%SNOWFLAKE_HOME%\config.toml` if set, otherwise the default `.snowflake\config.toml` in the user's home directory). After user confirmation, add `[connections.<name>]` with `authenticator = "OAUTH_AUTHORIZATION_CODE"`, `oauth_scope = "refresh_token"`, `oauth_enable_refresh_tokens = true`, `client_store_temporary_credential = true`, and no `oauth_client_id`, `oauth_client_secret`, or static credentials. Restrict `config.toml` permissions to the current user (required by `snow`), then run `snow connection test -c <name>`.

To report the role or warehouse, query `CURRENT_ROLE()` and `CURRENT_WAREHOUSE()` and write exactly the values returned.

## Safety
- Use `CREATE ... IF NOT EXISTS` for new objects.
- **⚠️ MANDATORY CHECKPOINT:** Before creating, altering, replacing, or dropping Snowflake objects, installing packages, or writing/overwriting local files (such as `config.toml` or `snowflake.yml`), present the planned changes to the user and wait for explicit confirmation before executing.
