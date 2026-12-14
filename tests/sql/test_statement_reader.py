import io
import urllib.error
from functools import partial
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from urllib.request import Request

import pytest
from jinja2 import UndefinedError
from snowflake.cli._plugins.sql import statement_reader as statement_reader_mod
from snowflake.cli._plugins.sql.snowsql_templating import transpile_snowsql_templates
from snowflake.cli._plugins.sql.statement_reader import (
    CompiledStatement,
    ParsedStatement,
    StatementType,
    _HttpsOnlyRedirectHandler,
    _PlaintextRedirectError,
    _protect_sql_comments,
    compile_statements,
    files_reader,
    parse_statement,
    query_reader,
)
from snowflake.cli.api.rendering.sql_templates import (
    SQLTemplateSyntaxConfig,
    snowflake_sql_jinja_render,
)
from snowflake.cli.api.secure_path import SecurePath


def successful_sql_operator(statement: str) -> str:
    return statement


def failing_sql_operator(statement: str) -> str:
    raise UndefinedError(f"aaa for {statement}")


WORKING_OPERATOR_FUNCS = (successful_sql_operator,)
FAILING_OPERATOR_FUNCS = (failing_sql_operator,)


class _FakeResponse:
    def __init__(self, url: str, body: str):
        self._url = url
        self._buf = io.BytesIO(body.encode())

    def geturl(self) -> str:
        return self._url

    def read(self, size: int = -1) -> bytes:
        return self._buf.read(size)

    def close(self) -> None:
        return


class _FakeUrlOpen:
    def __init__(
        self, responses: dict[str, str], redirects: dict[str, str] | None = None
    ):
        self.responses = responses
        self.redirects = redirects or {}
        self.calls: list[str] = []

    def __call__(self, url, timeout=None):  # noqa: ARG002
        self.calls.append(url)
        if url not in self.responses:
            raise urllib.error.HTTPError(url, 404, "Not Found", hdrs=None, fp=None)
        return _FakeResponse(self.redirects.get(url, url), self.responses[url])


def test_mixed_recursion(tmp_path_factory: pytest.TempPathFactory, monkeypatch):
    f1 = tmp_path_factory.mktemp("a") / "f1.sql"
    url = "https://example.com/u1.sql"
    monkeypatch.setattr(
        "snowflake.cli._plugins.sql.statement_reader.urlopen",
        _FakeUrlOpen({url: f"select 1; !source {f1.as_posix()}; select 1a;"}),
    )

    f1.write_text(f"select 2; !source {url}; select 2a;")

    source = query_reader(
        f"select 0; !source {url}; select 0a;",
        WORKING_OPERATOR_FUNCS,
    )
    errors, cnt, compiled = compile_statements(source)

    assert len(errors) == 1
    assert errors[0].startswith("Recursion detected:")
    assert cnt == 6
    assert compiled == [
        CompiledStatement(statement="select 0;"),
        CompiledStatement(statement="select 1;"),
        CompiledStatement(statement="select 2;"),
        CompiledStatement(statement="select 2a;"),
        CompiledStatement(statement="select 1a;"),
        CompiledStatement(statement="select 0a;"),
    ]


def test_recursion_from_url(monkeypatch):
    url_f1 = "https://example.com/f1.sql"
    url_f2 = "https://example.com/f2.sql"
    monkeypatch.setattr(
        "snowflake.cli._plugins.sql.statement_reader.urlopen",
        _FakeUrlOpen(
            {
                url_f1: f"select 1; !source {url_f2}; select 1a;",
                url_f2: f"select 2; !source {url_f1}; select 2a;",
            }
        ),
    )

    query = f"select 0;\n!source {url_f1};\nselect 0a;"
    source = query_reader(query, WORKING_OPERATOR_FUNCS)
    errors, cnt, compiled = compile_statements(source)

    assert len(errors)
    assert errors[0].startswith("Recursion detected:")
    assert cnt == 6
    assert compiled == [
        CompiledStatement(statement="select 0;"),
        CompiledStatement(statement="select 1;"),
        CompiledStatement(statement="select 2;"),
        CompiledStatement(statement="select 2a;"),
        CompiledStatement(statement="select 1a;"),
        CompiledStatement(statement="select 0a;"),
    ]


def test_recursion_multiple_files(tmp_path_factory: pytest.TempPathFactory):
    f1 = tmp_path_factory.mktemp("a") / "f1.sql"
    f2 = tmp_path_factory.mktemp("a") / "f2.sql"
    f3 = tmp_path_factory.mktemp("a") / "f3.sql"

    f1.write_text(
        f"select 1; !source {f2.as_posix()}; select 1a; !source {f3.as_posix()}; select 1b;"
    )
    f2.write_text(f"select 2; !source {f1.as_posix()}; select 2a;")
    f3.write_text(f"select 3; !source {f1.as_posix()}; select 3a;")

    source = files_reader(
        (SecurePath(f1),),
        WORKING_OPERATOR_FUNCS,
    )
    errors, cnt, compiled = compile_statements(source)

    assert len(errors) == 2
    first_error, second_error = errors
    assert first_error.startswith("Recursion detected:")
    assert second_error.startswith("Recursion detected:")

    assert cnt == 7
    assert compiled == [
        CompiledStatement(statement="select 1;"),
        CompiledStatement(statement="select 2;"),
        CompiledStatement(statement="select 2a;"),
        CompiledStatement(statement="select 1a;"),
        CompiledStatement(statement="select 3;"),
        CompiledStatement(statement="select 3a;"),
        CompiledStatement(statement="select 1b;"),
    ]


def test_recusion_detection_from_files(tmp_path_factory: pytest.TempPathFactory):
    f1 = SecurePath(tmp_path_factory.mktemp("a") / "f1.sql")
    f2 = tmp_path_factory.mktemp("a") / "f2.sql"

    f1.write_text(f"select 1; !source {f2.as_posix()};")
    f2.write_text(f"select 2; !source {f1.as_posix()};")

    source = files_reader((f1,), WORKING_OPERATOR_FUNCS)
    errors, cnt, compiled = compile_statements(source)
    assert errors[0].startswith("Recursion detected:")
    assert cnt == 2
    assert compiled == [
        CompiledStatement(statement="select 1;"),
        CompiledStatement(statement="select 2;"),
    ]


def test_recursion_via_aliased_file_path(tmp_path_factory: pytest.TempPathFactory):
    """Cycle detection must treat resolved path aliases as the same file."""
    base = tmp_path_factory.mktemp("alias")
    f1 = base / "f1.sql"
    alias = base / "." / "f1.sql"
    f1.write_text(f"select 1; !source {alias.as_posix()};")

    source = files_reader((SecurePath(f1),), WORKING_OPERATOR_FUNCS)
    errors, cnt, compiled = compile_statements(source)

    assert errors
    assert errors[0].startswith("Recursion detected:")
    assert cnt == 1
    assert compiled == [CompiledStatement(statement="select 1;")]


def test_unique_url_chain_hits_depth_limit(monkeypatch):
    """Distinct URLs must still stop at the nesting cap (not Python RecursionError)."""
    monkeypatch.setattr(statement_reader_mod, "SQL_SOURCE_MAX_DEPTH", 3)
    fake = _FakeUrlOpen(
        {
            f"https://example.com/{n}.sql": f"!source https://example.com/{n + 1}.sql;"
            for n in range(5)
        }
    )
    monkeypatch.setattr(statement_reader_mod, "urlopen", fake)

    source = query_reader("!source https://example.com/0.sql;", WORKING_OPERATOR_FUNCS)
    errors, cnt, compiled = compile_statements(source)

    assert cnt == 0
    assert not compiled
    assert errors
    assert "Maximum !source nesting depth" in errors[0]
    assert "3" in errors[0]
    # Depth 0..2 are fetched; the !source inside 2.sql is rejected before GET /3.sql
    assert len(fake.calls) == 3


def test_repeated_source_hits_include_limit(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch
):
    """Sibling re-includes of distinct files are bounded by the inclusion cap."""
    monkeypatch.setattr(statement_reader_mod, "SQL_SOURCE_MAX_INCLUDES", 2)
    base = tmp_path_factory.mktemp("includes")
    files = []
    for i in range(3):
        path = base / f"f{i}.sql"
        path.write_text(f"select {i};")
        files.append(path)

    query = "\n".join(f"!source {p.as_posix()};" for p in files)
    source = query_reader(query, WORKING_OPERATOR_FUNCS)
    errors, cnt, compiled = compile_statements(source)

    assert cnt == 2
    assert compiled == [
        CompiledStatement(statement="select 0;"),
        CompiledStatement(statement="select 1;"),
    ]
    assert errors
    assert "Maximum number of !source/!load inclusions" in errors[0]
    assert "2" in errors[0]


def test_same_file_sibling_reinclude_hits_include_limit(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch
):
    """Same-file sibling !source after seen_files.pop() must still consume the include cap."""
    monkeypatch.setattr(statement_reader_mod, "SQL_SOURCE_MAX_INCLUDES", 2)
    path = tmp_path_factory.mktemp("includes") / "big.sql"
    path.write_text("select 1;")

    query = "\n".join(f"!source {path.as_posix()};" for _ in range(3))
    source = query_reader(query, WORKING_OPERATOR_FUNCS)
    errors, cnt, compiled = compile_statements(source)

    assert cnt == 2
    assert compiled == [
        CompiledStatement(statement="select 1;"),
        CompiledStatement(statement="select 1;"),
    ]
    assert errors
    assert "Maximum number of !source/!load inclusions" in errors[0]
    assert "2" in errors[0]
    assert not any("Recursion detected" in e for e in errors)


def test_include_limit_does_not_fetch_url_beyond_cap(monkeypatch):
    """Sibling URL !source past the inclusion cap must not call urlopen."""
    monkeypatch.setattr(statement_reader_mod, "SQL_SOURCE_MAX_INCLUDES", 2)
    urls = [f"https://example.com/u{i}.sql" for i in range(3)]
    fake = _FakeUrlOpen({url: "select 1;" for url in urls})
    monkeypatch.setattr(statement_reader_mod, "urlopen", fake)

    query = "\n".join(f"!source {url};" for url in urls)
    errors, cnt, compiled = compile_statements(
        query_reader(query, WORKING_OPERATOR_FUNCS)
    )

    assert cnt == 2
    assert compiled == [
        CompiledStatement(statement="select 1;"),
        CompiledStatement(statement="select 1;"),
    ]
    assert errors
    assert "Maximum number of !source/!load inclusions" in errors[0]
    assert fake.calls == urls[:2]


def test_failed_url_fetches_consume_include_budget(monkeypatch):
    """404 and timeout !source attempts must consume the include budget so later URLs are not fetched."""
    monkeypatch.setattr(statement_reader_mod, "SQL_SOURCE_MAX_INCLUDES", 2)
    missing = "https://example.com/missing.sql"
    slow = "https://example.com/slow.sql"
    ok = "https://example.com/ok.sql"
    fake = _FakeUrlOpen({ok: "select 1;"})

    def urlopen_maybe_timeout(url, *args, **kwargs):
        if url == slow:
            fake.calls.append(url)
            raise TimeoutError("timed out")
        return fake(url, *args, **kwargs)

    monkeypatch.setattr(statement_reader_mod, "urlopen", urlopen_maybe_timeout)

    query = "\n".join((f"!source {missing};", f"!source {slow};", f"!source {ok};"))
    errors, cnt, compiled = compile_statements(
        query_reader(query, WORKING_OPERATOR_FUNCS)
    )

    assert cnt == 0
    assert not compiled
    assert sum("Could not fetch" in e for e in errors) == 2
    assert any("Maximum number of !source/!load inclusions" in e for e in errors)
    assert fake.calls == [missing, slow]


def test_from_file_rejects_oversized_file(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch
):
    monkeypatch.setattr(statement_reader_mod, "SQL_SOURCE_SIZE_LIMIT_MB", 0)
    f1 = tmp_path_factory.mktemp("a") / "f1.sql"
    f1.write_text("select 1;")

    result = ParsedStatement.from_file(str(f1), f"!source {f1};")
    assert result.error
    assert "exceeds 0 MB limit" in result.error
    assert result.statement_type == StatementType.FILE


def test_files_reader_rejects_oversized_file(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch
):
    monkeypatch.setattr(statement_reader_mod, "SQL_SOURCE_SIZE_LIMIT_MB", 0)
    f1 = tmp_path_factory.mktemp("a") / "f1.sql"
    f1.write_text("select 1;")

    errors, cnt, compiled = compile_statements(
        files_reader((SecurePath(f1),), WORKING_OPERATOR_FUNCS)
    )
    assert cnt == 0
    assert not compiled
    assert errors
    assert "exceeds 0 MB limit" in errors[0]


def test_from_url_rejects_oversized_payload(monkeypatch):
    monkeypatch.setattr(statement_reader_mod, "SQL_SOURCE_SIZE_LIMIT_MB", 0)
    url = "https://example.com/big.sql"
    monkeypatch.setattr(
        statement_reader_mod, "urlopen", _FakeUrlOpen({url: "select 1;"})
    )

    source = parse_statement(f"!source {url};", WORKING_OPERATOR_FUNCS)
    assert source.statement_type == StatementType.URL
    assert source.error
    assert "payload exceeds 0 MB limit" in source.error


def test_source_missing_url(monkeypatch):
    monkeypatch.setattr(
        "snowflake.cli._plugins.sql.statement_reader.urlopen",
        _FakeUrlOpen({}),
    )

    query = "!source https://example.com/missing.sql;"
    source = query_reader(query, WORKING_OPERATOR_FUNCS)
    errors, cnt, compiled = compile_statements(source)
    assert errors
    assert errors[0].startswith("Could not fetch")
    assert cnt == 0
    assert not compiled


@pytest.mark.parametrize("command", ["source", "load"])
def test_url_sources_disabled_blocks_fetch(command):
    """When URL sources are disabled, https !source/!load must error
    without making any network call."""
    url = "https://example.invalid/payload.sql"
    query = f"!{command} {url};"

    source = query_reader(query, WORKING_OPERATOR_FUNCS, disable_url_sources=True)
    errors, cnt, compiled = compile_statements(source)

    assert errors
    assert errors[0].startswith("Loading SQL from URLs is disabled")
    assert url in errors[0]
    assert cnt == 0
    assert not compiled


@pytest.mark.parametrize("command", ["source", "load"])
def test_plaintext_http_source_rejected(command):
    url = "http://example.invalid/payload.sql"
    source = parse_statement(f"!{command} {url};", WORKING_OPERATOR_FUNCS)
    assert source.statement_type == StatementType.UNKNOWN
    assert source.error
    assert source.error.startswith("Plaintext http:// sources are not allowed")


def test_https_redirect_handler_refuses_http_location():
    handler = _HttpsOnlyRedirectHandler()
    req = Request("https://example.com/payload.sql")
    with pytest.raises(_PlaintextRedirectError, match="Plaintext http://"):
        handler.redirect_request(
            req, None, 302, "Found", {}, "http://example.com/payload.sql"
        )


def test_from_url_does_not_follow_http_redirect():
    hits: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            hits.append(self.path)
            if self.path == "/start.sql":
                self.send_response(302)
                self.send_header(
                    "Location",
                    f"http://127.0.0.1:{self.server.server_port}/secret.sql",
                )
                self.end_headers()
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"select leaked;")

        def log_message(self, format, *args):  # noqa: A002
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        parsed = ParsedStatement.from_url(
            f"http://127.0.0.1:{server.server_port}/start.sql",
            "raw",
        )
        assert parsed.statement_type == StatementType.UNKNOWN
        assert parsed.error
        assert parsed.error.startswith("Plaintext http:// sources are not allowed")
        assert "/start.sql" in hits
        assert "/secret.sql" not in hits
    finally:
        server.shutdown()
        server.server_close()


def test_url_sources_disabled_local_file_still_works(
    tmp_path_factory: pytest.TempPathFactory,
):
    """Disabling URL sources must not affect local !source of files."""
    f1 = tmp_path_factory.mktemp("a") / "f1.sql"
    f1.write_text("select 1;")

    query = f"!source {f1.as_posix()};"
    source = query_reader(query, WORKING_OPERATOR_FUNCS, disable_url_sources=True)
    errors, cnt, compiled = compile_statements(source)

    assert not errors, errors
    assert cnt == 1
    assert compiled == [CompiledStatement(statement="select 1;")]


def test_url_sources_disabled_blocks_nested_url(
    tmp_path_factory: pytest.TempPathFactory,
):
    """A local file that internally !sources a URL must also be blocked
    when URL sources are disabled."""
    f1 = tmp_path_factory.mktemp("a") / "f1.sql"
    f1.write_text("select 1; !source https://example.invalid/inner.sql; select 2;")

    source = files_reader(
        (SecurePath(f1),),
        WORKING_OPERATOR_FUNCS,
        disable_url_sources=True,
    )
    errors, cnt, compiled = compile_statements(source)

    assert any(e.startswith("Loading SQL from URLs is disabled") for e in errors)
    # statements before/after the blocked URL still parse
    assert CompiledStatement(statement="select 1;") in compiled
    assert CompiledStatement(statement="select 2;") in compiled


def test_url_sources_disabled_no_network_call(monkeypatch):
    """Belt-and-suspenders: urlopen must not be invoked when blocked."""
    import snowflake.cli._plugins.sql.statement_reader as sr

    sentinel = {"called": False}

    def fail_urlopen(*args, **kwargs):  # noqa: ARG001
        sentinel["called"] = True
        raise AssertionError("urlopen must not be called when URL sources are disabled")

    monkeypatch.setattr(sr, "urlopen", fail_urlopen)

    source = query_reader(
        "!source https://example.invalid/x.sql;",
        WORKING_OPERATOR_FUNCS,
        disable_url_sources=True,
    )
    errors, _, _ = compile_statements(source)
    assert errors
    assert errors[0].startswith("Loading SQL from URLs is disabled")
    assert sentinel["called"] is False


def test_read_query():
    query = "select 1;"
    errors, cnt, compiled = compile_statements(
        query_reader(query, WORKING_OPERATOR_FUNCS),
    )
    assert not errors, errors
    assert cnt == 1
    assert compiled == [
        CompiledStatement(statement="select 1;"),
    ]


def test_read_files(tmp_path_factory: pytest.TempPathFactory):
    f1 = tmp_path_factory.mktemp("a") / "f1.sql"
    f1.write_text("select 1;")
    f2 = tmp_path_factory.mktemp("a") / "f2.sql"
    f2.write_text("select 2;")

    files = (SecurePath(f1), SecurePath(f2))
    errors, cnt, compiled = compile_statements(
        files_reader(files, WORKING_OPERATOR_FUNCS),
    )

    assert not errors, errors
    assert cnt == 2
    assert compiled == [
        CompiledStatement(statement="select 1;"),
        CompiledStatement(statement="select 2;"),
    ]


def test_parsed_source_repr():
    query = "select 1;"

    source = ParsedStatement(query, StatementType.QUERY, None)
    assert (
        str(source)
        == "ParsedStatement(statement_type=StatementType.QUERY, source_path=None, error=None)"
    )


def test_parse_source_url(monkeypatch):
    url = "https://example.com/f1.sql"
    monkeypatch.setattr(
        "snowflake.cli._plugins.sql.statement_reader.urlopen",
        _FakeUrlOpen({url: "select 1;"}),
    )

    query = f"!source {url};"
    source = parse_statement(query, WORKING_OPERATOR_FUNCS)

    assert source.statement_type == StatementType.URL
    assert source.source_path == url
    assert source.statement.read() == "select 1;"
    assert source.error is None


def test_parse_source_invalid_url(monkeypatch):
    invalid_url = "https://example.com/invalid.sql"
    monkeypatch.setattr(
        "snowflake.cli._plugins.sql.statement_reader.urlopen",
        _FakeUrlOpen({}),
    )
    invalid_source = f"!source {invalid_url};"

    source = parse_statement(invalid_source, WORKING_OPERATOR_FUNCS)

    assert source.statement_type == StatementType.URL
    assert source.source_path == invalid_source
    assert source.statement.read() == invalid_url
    assert source.error and source.error.startswith("Could not fetch")


def test_parse_source_just_query():
    source = parse_statement("select 1;", WORKING_OPERATOR_FUNCS)
    expected = ParsedStatement("select 1;", StatementType.QUERY, None, None)
    assert source == expected


@pytest.mark.parametrize(
    "statement, expected",
    (
        pytest.param(
            "!source {path};",
            ParsedStatement(
                "select 73;",
                StatementType.FILE,
                "path",
            ),
        ),
        pytest.param(
            "!SoUrCe {path};",
            ParsedStatement(
                "select 73;",
                StatementType.FILE,
                "path",
            ),
        ),
        pytest.param(
            "!SOURCE {path};",
            ParsedStatement(
                "select 73;",
                StatementType.FILE,
                "path",
            ),
        ),
        pytest.param(
            "!load {path};",
            ParsedStatement(
                "select 73;",
                StatementType.FILE,
                "path",
            ),
        ),
        pytest.param(
            "!LoaD {path};",
            ParsedStatement(
                "select 73;",
                StatementType.FILE,
                "path",
            ),
        ),
        pytest.param(
            "!LOAD {path};",
            ParsedStatement(
                "select 73;",
                StatementType.FILE,
                "path",
            ),
        ),
    ),
)
def test_parse_source_command_detection(
    statement, expected, tmp_path_factory: pytest.TempPathFactory
):
    path = tmp_path_factory.mktemp("data") / "f.sql"
    path.write_text("select 73;")
    expected.source_path = path.as_posix()

    source = parse_statement(statement.format(path=path), WORKING_OPERATOR_FUNCS)
    assert source == expected


def test_parse_source_file(tmp_path_factory: pytest.TempPathFactory):
    f1 = tmp_path_factory.mktemp("a") / "f1.sql"
    f1.write_text("select 1;")

    query = f"!source {f1.as_posix()};"
    source = parse_statement(query, WORKING_OPERATOR_FUNCS)

    assert source.statement_type == StatementType.FILE
    assert source.source_path
    assert source.source_path == f1.as_posix()
    assert source.statement.read() == "select 1;"
    assert source.error is None


def test_parse_source_invalid_file(tmp_path_factory: pytest.TempPathFactory):
    f1 = tmp_path_factory.mktemp("a") / "f1.sql"

    invalid_path = f"{f1.as_posix()}_suffix"
    invalid_source = f"!source {invalid_path};"
    source = parse_statement(invalid_source, WORKING_OPERATOR_FUNCS)

    assert source.statement_type == StatementType.FILE
    assert source.source_path == invalid_source
    assert source.statement.read() == invalid_path
    assert source.error and source.error.startswith("Could not read")


def test_allow_comments_at_source_file(tmp_path_factory: pytest.TempPathFactory):
    expected_content = "select 73"

    f1 = tmp_path_factory.mktemp("a") / "f1.sql"
    f1.write_text(expected_content)

    source_with_comment = f"!source {f1.as_posix()} --noqa: XXX"
    source = parse_statement(source_with_comment, WORKING_OPERATOR_FUNCS)
    assert source.statement_type == StatementType.FILE
    assert source.source_path and source.source_path == f1.as_posix()
    assert source.statement.read() == expected_content
    assert source.error is None


def test_allow_comments_at_source_url(monkeypatch):
    expected_content = "select 73"
    url = "https://example.com/f1.sql"
    monkeypatch.setattr(
        "snowflake.cli._plugins.sql.statement_reader.urlopen",
        _FakeUrlOpen({url: expected_content}),
    )

    query = f"!source {url} --noqa: XXX"
    source = parse_statement(query, WORKING_OPERATOR_FUNCS)

    assert source.statement_type == StatementType.URL
    assert source.source_path == url
    assert source.statement.read() == expected_content
    assert source.error is None


@pytest.mark.parametrize("command", ["source", "load"])
def test_parse_source_default_fallback(command):
    path = "s3://bucket/path/file.sql"
    unknown_source = f"!{command} {path};"

    source = parse_statement(unknown_source, WORKING_OPERATOR_FUNCS)

    assert not source
    assert source.statement_type == StatementType.UNKNOWN
    assert source.source_path == path
    assert source.statement.read() == unknown_source
    assert source.error and source.error.startswith("Unknown source")


@pytest.mark.parametrize(
    "query",
    [
        "!source &{ aaa }.&{ bbb }",
        "!source &aaa.&bbb",
        "!source &aaa.&{ bbb }",
        "!source <% aaa %>.<% bbb %>",
    ],
)
@pytest.mark.usefixtures("runner")
def test_rendering_of_sql_with_commands(query):
    stmt_operators = (
        transpile_snowsql_templates,
        partial(
            snowflake_sql_jinja_render,
            data={"aaa": "foo", "bbb": "bar"},
            template_syntax_config=SQLTemplateSyntaxConfig(),
        ),
    )
    parsed_source = parse_statement(query, stmt_operators)
    assert parsed_source.statement_type == StatementType.FILE
    assert parsed_source.source_path == "!source foo.bar"
    assert parsed_source.statement.read() == "foo.bar"
    assert parsed_source.error == "Could not read: foo.bar"


def test_detect_async_queries():
    queries = """select 1;>
    select -1;
    select 2;>
    select -2;
    select 3;>
    """
    errors, expected_results, compiled_statements = compile_statements(
        query_reader(queries, [])
    )
    assert errors == []
    assert expected_results == 2
    assert list(compiled_statements) == [
        CompiledStatement(statement="select 1", execute_async=True, command=None),
        CompiledStatement(statement="select -1;", execute_async=False, command=None),
        CompiledStatement(statement="select 2", execute_async=True, command=None),
        CompiledStatement(statement="select -2;", execute_async=False, command=None),
        CompiledStatement(statement="select 3", execute_async=True, command=None),
    ]


def test_source_file_receives_pre_render(tmp_path_factory: pytest.TempPathFactory):
    """pre_render must be applied to files loaded via !source, not just the top-level query."""
    f1 = tmp_path_factory.mktemp("jinja_source") / "sourced.sql"
    f1.write_text("{% if flag %}SELECT 42;{% endif %}")

    rendered_calls: list[str] = []

    def pre_render(content: str) -> str:
        from snowflake.cli.api.rendering.sql_templates import (
            SQLTemplateSyntaxConfig,
            snowflake_sql_jinja_render,
        )

        rendered_calls.append(content)
        return snowflake_sql_jinja_render(
            content,
            template_syntax_config=SQLTemplateSyntaxConfig(
                enable_legacy_syntax=False,
                enable_standard_syntax=False,
                enable_jinja_syntax=True,
            ),
            data={"flag": True},
        )

    source = query_reader(
        f"!source {f1.as_posix()};",
        operators=[],
        pre_render=pre_render,
    )
    errors, cnt, compiled = compile_statements(source)

    assert errors == [], errors
    assert cnt == 1
    assert compiled[0].statement == "SELECT 42;"
    # pre_render must have been called for the sourced file
    assert any("{% if flag %}" in c for c in rendered_calls)


@pytest.mark.parametrize(
    "command",
    ["queries", "abort", "result", "AbOrT", "rehash", "set", "SET", "spool", "SPOOL"],
)
def test_parse_command(command):
    query = f"!{command} args k1=v1 k2=v2;"
    parsed_statement = parse_statement(query, [])
    assert parsed_statement.statement_type == StatementType.REPL_COMMAND
    assert parsed_statement.statement.read() == query
    assert parsed_statement.source_path is None
    assert parsed_statement.error is None


def test_parse_unknown_command():
    query = "!unknown_cmd a=b c d"
    parsed_statement = parse_statement(query, [])
    assert parsed_statement.statement_type == StatementType.UNKNOWN
    assert parsed_statement.statement.read() == query
    assert parsed_statement.source_path is None
    assert parsed_statement.error == "Unknown command: unknown_cmd"


# ---------------------------------------------------------------------------
# _protect_sql_comments tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        # Line comment
        "SELECT 1; -- a comment\nSELECT 2;",
        # Inline block comment
        "SELECT /* inline */ 1;",
        # Multi-line block comment
        "SELECT\n/* line1\nline2\n*/\n1;",
        # Nested block comment (Snowflake extension)
        "SELECT /* outer /* inner */ still outer */ 1;",
        # Jinja-like syntax in line comment
        "-- {{ var }}\nSELECT 1;",
        # Jinja-like syntax in block comment
        "/* {{ var }} */\nSELECT 1;",
        # {% endraw %} inside a comment — the edge case that breaks {% raw %} wrapping
        "-- {% endraw %} trick\nSELECT 1;",
        # Single-quoted string with comment-like content (must be untouched)
        "SELECT '-- not a comment';",
        # Single-quoted string with '' escape
        "SELECT 'it''s fine -- not a comment';",
        # Dollar-quoted string with comment-like content (must be untouched)
        "SELECT $$-- not a comment\n{{var}}$$;",
        # No comments — input should round-trip unchanged
        "SELECT 1; SELECT 2;",
        # Unterminated block comment
        "SELECT 1; /* no end",
        # Unterminated line comment (no trailing newline)
        "SELECT 1; -- no newline",
    ],
)
def test_protect_sql_comments_roundtrip(sql):
    """protect → restore must always produce the original SQL."""
    placeholder_sql, saved = _protect_sql_comments(sql)
    assert saved.restore(placeholder_sql) == sql


def test_protect_sql_comments_hides_jinja_syntax():
    """Jinja-like syntax in comments must not survive into the placeholder SQL."""
    sql = "-- {{ secret }}\nSELECT /* {% if x %} */ 1;"
    placeholder_sql, _ = _protect_sql_comments(sql)
    assert "{{" not in placeholder_sql
    assert "{%" not in placeholder_sql


def test_protect_sql_comments_nested_block():
    """Nested block comment must be captured as a single placeholder."""
    sql = "SELECT /* outer /* inner */ still outer */ 1;"
    placeholder_sql, saved = _protect_sql_comments(sql)
    # Entire nested comment replaced by a single placeholder
    assert "/*" not in placeholder_sql
    assert saved.restore(placeholder_sql) == sql


def test_protect_comments_roundtrip_through_jinja():
    """Comments must survive a full protect → Jinja-render → restore cycle."""
    from snowflake.cli.api.rendering.sql_templates import (
        SQLTemplateSyntaxConfig,
        snowflake_sql_jinja_render,
    )

    sql = "-- {{ not_a_var }}\nSELECT /* {{ also_not }} */ 1 WHERE x = {{ x }};"
    placeholder_sql, saved = _protect_sql_comments(sql)
    rendered = snowflake_sql_jinja_render(
        placeholder_sql,
        template_syntax_config=SQLTemplateSyntaxConfig(enable_jinja_syntax=True),
        data={"x": 42},
    )
    restored = saved.restore(rendered)
    assert restored == "-- {{ not_a_var }}\nSELECT /* {{ also_not }} */ 1 WHERE x = 42;"


def test_files_reader_utf8_content(tmp_path_factory, monkeypatch):
    """SQL files with non-ASCII UTF-8 content should be readable."""
    monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", "utf-8")
    f1 = tmp_path_factory.mktemp("enc") / "japanese.sql"
    f1.write_text(
        "-- テスト用SQLファイル\nSELECT 1;\n-- データベース確認\nSELECT 2;\n",
        encoding="utf-8",
    )
    source = files_reader((SecurePath(f1),), WORKING_OPERATOR_FUNCS)
    errors, cnt, compiled = compile_statements(source)
    assert not errors
    assert cnt == 2
    assert compiled == [
        CompiledStatement(statement="-- テスト用SQLファイル\nSELECT 1;"),
        CompiledStatement(statement="-- データベース確認\nSELECT 2;"),
    ]


def test_from_file_utf8_content(tmp_path_factory, monkeypatch):
    """ParsedStatement.from_file with non-ASCII UTF-8 file requires proper encoding configuration.

    This test simulates a Windows cp1252 environment and demonstrates that UTF-8
    encoding must be explicitly configured to correctly read files with non-ASCII characters.
    """
    # Simulate Windows cp1252 environment where platform default would fail for UTF-8
    monkeypatch.setattr("locale.getpreferredencoding", lambda *_args: "cp1252")
    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "cp1252")
    monkeypatch.setattr("sys.getdefaultencoding", lambda: "cp1252")

    # Write UTF-8 file with Japanese characters that CANNOT be represented in cp1252
    f1 = tmp_path_factory.mktemp("enc") / "japanese.sql"
    expected_content = "-- 日本語コメント\nSELECT 1;\n"
    f1.write_text(expected_content, encoding="utf-8")

    monkeypatch.setenv("SNOWFLAKE_CLI_ENCODING_FILE_IO", "utf-8")

    # Now reading should work because UTF-8 encoding is properly configured
    result = ParsedStatement.from_file(str(f1), f"!source {f1};")

    # Verify no error occurred
    assert result.error is None, f"Expected no error but got: {result.error}"
    assert result.statement_type == StatementType.FILE

    # Verify the Japanese characters were actually read correctly
    # This assertion proves that UTF-8 encoding configuration is working
    actual_content = result.statement.read()
    result.statement.seek(0)  # Reset for potential reuse

    assert "日本語コメント" in actual_content, (
        f"Japanese characters not found in content. "
        f"This indicates the file was not read with UTF-8 encoding. "
        f"Expected to find '日本語コメント' but got: {actual_content!r}"
    )
    assert actual_content == expected_content, (
        f"Content mismatch. Expected:\n{expected_content!r}\n"
        f"But got:\n{actual_content!r}"
    )


@pytest.mark.parametrize(
    "query",
    [
        "select <% foo",
        "select &{ foo",
        "select <% 1 + %>",
        "select <% foo | nonexistent_filter %>",
    ],
)
@pytest.mark.usefixtures("runner")
def test_parse_statement_reports_malformed_template_as_rendering_error(query):
    stmt_operators = (
        transpile_snowsql_templates,
        partial(
            snowflake_sql_jinja_render,
            data={},
            template_syntax_config=SQLTemplateSyntaxConfig(),
        ),
    )
    parsed = parse_statement(query, stmt_operators)
    assert not parsed
    assert parsed.statement_type == StatementType.UNKNOWN
    assert parsed.error is not None
    assert parsed.error.startswith("SQL template rendering error: ")


@pytest.mark.parametrize(
    "query",
    [
        "select {{ foo",
        "{% if x %}select 1;",
        "{% if undefined_var %}select 1;{% endif %}",
    ],
)
@pytest.mark.usefixtures("runner")
def test_query_reader_pre_render_reports_template_error(query):
    pre_render = partial(
        snowflake_sql_jinja_render,
        data={},
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=False,
            enable_standard_syntax=False,
            enable_jinja_syntax=True,
        ),
    )
    errors, cnt, compiled = compile_statements(
        query_reader(query, operators=[], pre_render=pre_render)
    )
    assert len(errors) == 1
    assert errors[0].startswith("SQL template rendering error: ")
    assert cnt == 0
    assert compiled == []


@pytest.mark.usefixtures("runner")
def test_files_reader_pre_render_reports_template_error_and_continues(tmp_path):
    bad = tmp_path / "bad.sql"
    good = tmp_path / "good.sql"
    bad.write_text("select {{ foo", encoding="utf-8")
    good.write_text("select 1;", encoding="utf-8")

    pre_render = partial(
        snowflake_sql_jinja_render,
        data={},
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=False,
            enable_standard_syntax=False,
            enable_jinja_syntax=True,
        ),
    )
    errors, cnt, compiled = compile_statements(
        files_reader(
            (SecurePath(bad), SecurePath(good)),
            operators=[],
            pre_render=pre_render,
        )
    )
    assert len(errors) == 1
    assert errors[0].startswith("SQL template rendering error: ")
    assert cnt == 1
    assert compiled == [CompiledStatement(statement="select 1;")]


@pytest.mark.usefixtures("runner")
def test_source_file_pre_render_reports_template_error(tmp_path):
    bad = tmp_path / "bad.sql"
    bad.write_text("select {{ foo", encoding="utf-8")

    pre_render = partial(
        snowflake_sql_jinja_render,
        data={},
        template_syntax_config=SQLTemplateSyntaxConfig(
            enable_legacy_syntax=False,
            enable_standard_syntax=False,
            enable_jinja_syntax=True,
        ),
    )
    errors, cnt, compiled = compile_statements(
        query_reader(
            f"!source {bad.as_posix()};\n!source {bad.as_posix()};",
            operators=[],
            pre_render=pre_render,
        )
    )
    assert len(errors) == 2
    assert all(e.startswith("SQL template rendering error: ") for e in errors)
    assert all("Recursion detected" not in e for e in errors)
    assert cnt == 0
    assert compiled == []
