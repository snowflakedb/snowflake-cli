---
name: snowflake-cli
description: "Use the Snowflake CLI (`snow`) to work with Snowflake from the terminal: install it, connect and sign in with Snowflake OAuth (`snow auth login`), run SQL, load and move files with stages, and deploy projects. Use for any request to set up Snowflake on a machine, connect or sign in to an account, run queries or SQL files, upload or download files, get a local CSV into Snowflake as a table, PUT/GET/COPY INTO, or fix and deploy a Snowpark project (snowflake.yml) with functions, procedures or apps. Triggers: snowflake cli, snow, snow auth login, snow sql, snow connection, snow stage, snow snowpark deploy, snowflake.yml, load csv into snowflake, upload to stage, download from stage, install snow, connect to snowflake, oauth."
---

# Snowflake CLI

`snow` is the Snowflake command line. Use it for anything that touches local files: PUT, GET, SQL files and deploys. Plain queries can go through the SQL tool or `snow sql -q "..."`.

## Work efficiently
- `snow sql -q` accepts several `;`-separated statements in one call. Batch the related DDL, PUT, COPY and the verification query together.
- Chain each action with its check in one bash call, e.g. `PUT ... && LIST`, or `GET ... && ls`.
- Run `snow <cmd> --help` only for flags not covered here.

## Resolve context first (one call)
```
snow sql -q "select current_role(), current_warehouse(), current_database(), current_schema(); show schemas in account"
```
- If the database or schema is NULL, unqualified names fail. This holds even when the request says "the current schema" or "my stage".
- Never assume a `PUBLIC` schema exists.
- **Object should exist:** find it with `SHOW STAGES LIKE '%NAME%' IN ACCOUNT` or `SHOW TABLES LIKE '%NAME%' IN ACCOUNT`.
- **Creating something new, or "the current schema" with none set:** use the schema whose name matches `CURRENT_ROLE()`. That is the session's own schema. Otherwise use the only writable scratch or user schema.
- Then use fully qualified `db.schema.obj`, or pass `--database db --schema schema` to `snow`.
- Ask the user only if several candidates are equally plausible and nothing in the account or files decides it. Otherwise proceed, and state the location you chose in the answer.

## Get a local CSV into a queryable table
1. Inspect the file in one call: `ls; head -5 file.csv; wc -l file.csv`.
2. Resolve the target schema as described above.
3. Run everything in one call, with fully qualified names (`D.S`). Name the table after the file.
```
snow sql -q "
CREATE STAGE IF NOT EXISTS D.S.T_STAGE;
CREATE FILE FORMAT IF NOT EXISTS D.S.T_CSV TYPE=CSV PARSE_HEADER=TRUE FIELD_OPTIONALLY_ENCLOSED_BY='\"';
PUT file:///abs/path/file.csv @D.S.T_STAGE AUTO_COMPRESS=FALSE;
CREATE TABLE IF NOT EXISTS D.S.T USING TEMPLATE (SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*)) WITHIN GROUP (ORDER BY ORDER_ID) FROM TABLE(INFER_SCHEMA(LOCATION=>'@D.S.T_STAGE/file.csv', FILE_FORMAT=>'D.S.T_CSV')));
COPY INTO D.S.T FROM @D.S.T_STAGE/file.csv FILE_FORMAT=(FORMAT_NAME='D.S.T_CSV') MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE;
SELECT COUNT(*) FROM D.S.T;"
```
4. Check that the row count equals `wc -l` minus the header line.
5. In the answer, name the table, stage and file format.

If the table already exists with data, ask before replacing or reloading it.

## Upload a file to a stage
Use `AUTO_COMPRESS=FALSE` whenever the file must stay readable as-is (e.g. plain CSV for COPY INTO):
```
snow sql -q "PUT file:///abs/path/data.csv @DB.SCH.MY_STAGE AUTO_COMPRESS=FALSE" && snow sql -q "LIST @DB.SCH.MY_STAGE"
```
- Add `OVERWRITE=TRUE` only if the user asked to replace an existing staged file.
- The size LIST reports can differ from the local size, because staged files are encrypted and padded. This is normal.

## Download from a stage
- **Whole stage or a single file:** `snow stage copy @DB.SCH.STAGE out/`
- **Subset (by date, prefix, name):**
  1. `LIST @DB.SCH.STAGE` once to see the real path layout. Paths may be partitioned, such as `dt=YYYY-MM-DD/`.
  2. GET with a regex. `snow stage copy` has no `--pattern` option and does not expand globs.
  - The regex matches the full staged path, including the stage prefix, so start it with `.*/`.
  - Escape regex metacharacters where needed.
```
mkdir -p out && snow sql -q "GET @DB.SCH.STAGE file://$PWD/out/ PATTERN='.*/<partition-or-prefix>.*'" && ls -A out
```
- **Strict match:** a glob like `abc-*` means names starting with `abc-`. Files like `abc.csv` or `x-abc.csv` must not match.
- **Error "file does not exist":** the pattern matched nothing. Re-check it against the LIST output.

## Snowpark project (snowflake.yml): fix and deploy
1. **Read everything in one call:**
   ```
   cd proj && find . -type f -not -path '*/.*' | head -50 && for f in snowflake.yml $(find . -name '*.py'); do echo "=== $f"; cat "$f"; done
   ```
2. **Make `snowflake.yml` match the code:**
   - `src`/artifacts point to the directory that actually holds the code.
   - The handler is `module.function` and matches the real file and function name.
   - The function `name` matches the requested SQL name.
   - The signature arg types match the request: a whole number is `int`. The return type matches what the code returns.
3. **Resolve the schema first**, using the context section, because deploy fails with no current database or schema. Then build, deploy and verify in one call:
   ```
   snow snowpark build && snow snowpark deploy --replace --database D --schema S && snow sql -q "select D.S.FUNC_NAME(200)"
   ```
   - If a schema name has special characters, quote it: `D."S"`.
4. **Answer:** report what you changed in the project file, the fully qualified function, and the verified result.

## Run a SQL file with template variables
Files may contain `<% name %>` placeholders. Run the file itself and set the variables with `-D`:
```
snow sql -f scripts/load.sql -D "env=dev" --database DB --schema SCH
```
Then verify, for example with `SELECT COUNT(*) FROM <table>`. Unquoted identifiers are uppercased, so `dev_EVENTS` becomes `DEV_EVENTS`.

## Query results to a local file
Run the query with fully qualified names. Write the file with the exact header and columns requested, then `cat` it to verify. Keep the ORDER BY tie-breakers the request specifies.

## Install / set up a machine
1. **Check what exists (one call):**
   ```
   which snow python3 pip pip3 pipx; snow --version; python3 --version
   ```
2. **Install if missing:** use `pipx install snowflake-cli` if pipx exists, else `pip install snowflake-cli`.
3. **Confirm it resolves:**
   ```
   hash -r; command -v snow && snow --version
   ```
   If not found, add pip's script directory to PATH (e.g. `~/.local/bin`) and re-check.
4. **Check the connection:** run `snow connection list` (or `snow auth list`) and `snow connection test`. If no working connection exists, sign in with **Snowflake OAuth for local applications** (`snow auth login`) as described in **Connections** below.
5. **Answer:** report the exact version string printed by `snow --version`, how it was installed, and the connection status (name, account, user, role, warehouse).

## Connections
- Check existing connections with `snow connection list` or `snow auth list`, test with `snow connection test`, and pass `-c <name>` to select one.
- **Setting up a new connection on a developer machine (default):** Always use **Snowflake OAuth for local applications** via `snow auth login` unless the user explicitly provides static credentials (private key, PAT, or workload identity) for headless/CI automation. Do **not** try `externalbrowser`, password auth, or custom OAuth client credentials first.
  ```
  snow auth login <account> \
    --role <role> --warehouse <warehouse> --database <database> --schema <schema>
  ```
  - Pass only the context flags you know (`--role`, `--warehouse`, `--database`, `--schema`, optional `--connection-name <name>`, `--no-default`). Do **not** pass `--user` (`snow auth login` discovers the session user from sign-in) and do **not** configure `oauth_client_id` or `oauth_client_secret` (local OAuth uses Snowflake's built-in client).
  - `snow auth login` writes a persistent local OAuth connection (`authenticator = "OAUTH_AUTHORIZATION_CODE"`, refresh-token `oauth_scope`, `client_store_temporary_credential = true`) to `~/.snowflake/config.toml` and sets it as the default connection.
  - **Headless / agent shell browser handoff:** When `snow auth login` cannot open a browser directly, it prints an `https://<account>.snowflakecomputing.com/oauth/authorize?...` sign-in URL. Share that exact URL verbatim with the user so they can complete sign-in in their browser. Once the user confirms sign-in (or returns a redirect URL), re-run the same `snow auth login` command (or pipe the redirect URL to stdin if provided); subsequent `snow` commands reuse the saved connection and cached tokens automatically.
  - **Windows fallback:** `snow auth login` is not supported on Windows. Configure `[connections.<name>]` in `${SNOWFLAKE_HOME:-~/.snowflake}/config.toml` (`chmod 600`) with `authenticator = "OAUTH_AUTHORIZATION_CODE"`, `oauth_scope = "refresh_token"`, `oauth_enable_refresh_tokens = true`, `client_store_temporary_credential = true`, and no `oauth_client_id`, `oauth_client_secret`, or static credentials, then run `snow connection test -c <name>`.

To report the role or warehouse, query `CURRENT_ROLE()` and `CURRENT_WAREHOUSE()` and write exactly the values returned.

## Safety
Use `CREATE ... IF NOT EXISTS` for new objects. Ask the user before dropping, replacing or overwriting existing objects or files unless the request explicitly asks for it.
