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
from io import StringIO
from unittest import mock

import pytest
from snowflake.cli._plugins.dcm.glyphs import fail_mark, pass_mark, tree_leaf
from snowflake.cli._plugins.dcm.import_selection import ImportObject, ImportScope
from snowflake.cli._plugins.dcm.reporters.import_definitions import (
    ImportReporter,
    ensure_writable_output_file,
    join_definitions,
    output_file_exists,
)
from snowflake.cli.api.exceptions import CliError
from snowflake.cli.api.secure_path import SecurePath

from tests.dcm.test_reporters.utils import (
    CLI_CONSOLE_PATH,
    FakeCursor,
    capture_reporter_output,
)

SCHEMA = {
    "type": "SCHEMA",
    "name": "DB.PUBLIC",
    "status": "SUCCESS",
    "definition": "DEFINE SCHEMA DB.PUBLIC;",
}
TABLE = {
    "type": "TABLE",
    "name": "DB.PUBLIC.T1",
    "status": "SUCCESS",
    "definition": "DEFINE TABLE DB.PUBLIC.T1 (\n\tID NUMBER(38,0)\n);",
}
TEMP_VIEW = {
    "type": "VIEW",
    "name": "DB.PUBLIC.V_TEMP",
    "status": "NOT_SUPPORTED",
    "message": "DB.PUBLIC.V_TEMP is a temporary view, which isn't supported.",
}
MISSING_TABLE = {
    "type": "TABLE",
    "name": "DB.PUBLIC.MISSING",
    "status": "NOT_VISIBLE",
    "message": "TABLE 'DB.PUBLIC.MISSING' does not exist or is not authorized.",
}


def _listed(entry):
    return ImportObject(object_type=entry["type"], name=entry["name"])


def _response(*objects):
    return FakeCursor({"format_version": 1, "objects": list(objects)})


def _failure_message(reporter: ImportReporter, cursor: FakeCursor) -> str:
    with mock.patch(CLI_CONSOLE_PATH), pytest.raises(CliError) as error:
        reporter.process(cursor)
    return error.value.message


def _output_and_failure_message(
    reporter: ImportReporter, cursor: FakeCursor
) -> tuple[str, str]:
    """What was printed before the error, and the error message."""
    printed = StringIO()

    def record(text, style=None):
        printed.write(str(text))

    with mock.patch(CLI_CONSOLE_PATH, side_effect=record), pytest.raises(
        CliError
    ) as error:
        reporter.process(cursor)
    return printed.getvalue(), error.value.message


class TestOutputFile:
    def test_non_existent_path_does_not_exist(self, tmp_path):
        assert not output_file_exists(SecurePath(tmp_path) / "definitions.sql")

    def test_an_empty_file_exists(self, tmp_path):
        target = tmp_path / "definitions.sql"
        target.write_text("")
        assert output_file_exists(SecurePath(target))

    def test_non_existent_path_is_allowed(self, tmp_path):
        ensure_writable_output_file(SecurePath(tmp_path) / "definitions.sql")

    @pytest.mark.parametrize("content", ["", "DEFINE TABLE T (ID INT);\n"])
    def test_existing_file_rejected_without_force(self, tmp_path, content):
        target = tmp_path / "definitions.sql"
        target.write_text(content)
        with pytest.raises(CliError, match="already exists. Use --force"):
            ensure_writable_output_file(SecurePath(target), force=False)

    def test_existing_file_allowed_with_force(self, tmp_path):
        target = tmp_path / "definitions.sql"
        target.write_text("DEFINE TABLE T (ID INT);\n")
        ensure_writable_output_file(SecurePath(target), force=True)

    def test_directory_path_is_rejected_even_with_force(self, tmp_path):
        with pytest.raises(CliError, match="is a directory"):
            ensure_writable_output_file(SecurePath(tmp_path), force=True)


class TestJoinDefinitions:
    def test_joins_with_newlines_and_trailing_newline(self):
        assert (
            join_definitions(["DEFINE SCHEMA DB.S;", "DEFINE TABLE DB.S.T (ID INT);"])
            == "DEFINE SCHEMA DB.S;\nDEFINE TABLE DB.S.T (ID INT);\n"
        )

    def test_empty_list_returns_empty_string(self):
        assert join_definitions([]) == ""


class TestImportReporter:
    def test_writes_definitions_and_prints_statuses(self, tmp_path):
        output = SecurePath(tmp_path) / "nested" / "definitions.sql"
        reporter = ImportReporter(output_file=output)

        out = capture_reporter_output(reporter, _response(SCHEMA, TABLE, TEMP_VIEW))

        assert output.path.read_text(encoding="utf-8") == (
            "DEFINE SCHEMA DB.PUBLIC;\n"
            "DEFINE TABLE DB.PUBLIC.T1 (\n\tID NUMBER(38,0)\n);\n"
        )
        assert f"{pass_mark()} SUCCESS       SCHEMA DB.PUBLIC" in out
        assert f"{pass_mark()} SUCCESS       TABLE  DB.PUBLIC.T1" in out
        assert f"{fail_mark()} NOT SUPPORTED VIEW   DB.PUBLIC.V_TEMP" in out
        assert "NOT_SUPPORTED" not in out
        assert (
            f"  {tree_leaf()} DB.PUBLIC.V_TEMP is a temporary view, which isn't supported."
            in out
        )
        assert f"Definitions written to {output.path.resolve()}.\n" in out
        assert "2 imported, 1 not supported out of 3 total." in out
        assert out.index("Definitions written to") < out.index("2 imported")

    def test_counts_each_reason_an_object_was_not_imported(self, tmp_path):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(output_file=output)
        unknown = {"type": "TABLE", "name": "DB.PUBLIC.T2", "status": "ERROR"}

        out = capture_reporter_output(
            reporter, _response(TABLE, TEMP_VIEW, MISSING_TABLE, unknown)
        )

        assert (
            "1 imported, 1 not supported, 1 not visible, 1 failed out of 4 total."
            in out
        )
        assert f"{fail_mark()} ERROR         TABLE DB.PUBLIC.T2" in out

    def test_fails_and_writes_nothing_when_no_object_was_imported(self, tmp_path):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(output_file=output)

        out, message = _output_and_failure_message(reporter, _response(MISSING_TABLE))

        assert not output.path.exists()
        assert message == "0 imported, 1 not visible out of 1 total."
        assert f"Nothing was written to {output.path.resolve()}." in out

    def test_succeeds_when_a_scope_matches_no_object(self, tmp_path):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(
            output_file=output, scopes=[ImportScope(database="DB", schema="EMPTY")]
        )

        out = capture_reporter_output(reporter, _response())

        assert not output.path.exists()
        assert "Nothing was written to" in out
        assert "No objects found matching the selection." in out
        assert "Error" not in out

    @pytest.mark.parametrize(
        "scopes,hidden,reason",
        [
            (
                [
                    ImportScope(database="import_demi"),
                    ImportScope("DB", types=("TABLE",)),
                ],
                {"type": "DATABASE", "name": "IMPORT_DEMI", "status": "NOT_VISIBLE"},
                "Database import_demi is not visible.",
            ),
            (
                [ImportScope("db", schema="PUBLIC"), ImportScope("db", schema="nope")],
                {"type": "SCHEMA", "name": "DB.NOPE", "status": "NOT_VISIBLE"},
                "Schema db.nope is not visible.",
            ),
            (
                [ImportScope(database='"Db"', schema='"No Pe"')],
                {"type": "SCHEMA", "name": '"Db"."No Pe"', "status": "NOT_VISIBLE"},
                'Schema "Db"."No Pe" is not visible.',
            ),
        ],
    )
    def test_a_scope_database_or_schema_that_is_not_visible_fails(
        self, tmp_path, scopes, hidden, reason
    ):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(output_file=output, scopes=scopes)

        out, message = _output_and_failure_message(reporter, _response(hidden, TABLE))

        assert output.path.read_text(encoding="utf-8") == TABLE["definition"] + "\n"
        assert f"Definitions written to {output.path.resolve()}." in out
        assert message == f"1 imported, 1 not visible out of 2 total. {reason}"

    def test_an_object_a_scope_found_but_cannot_see_does_not_fail(self, tmp_path):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(
            output_file=output, scopes=[ImportScope(database="DB")]
        )

        out = capture_reporter_output(reporter, _response(TABLE, MISSING_TABLE))

        assert "1 imported, 1 not visible out of 2 total." in out
        assert "Error" not in out

    def test_keeps_an_existing_file_when_nothing_was_imported(self, tmp_path):
        target = tmp_path / "definitions.sql"
        target.write_text("DEFINE TABLE OLD (ID INT);\n")
        reporter = ImportReporter(output_file=SecurePath(target), overwrite=True)

        out, _ = _output_and_failure_message(reporter, _response(MISSING_TABLE))

        assert target.read_text() == "DEFINE TABLE OLD (ID INT);\n"
        assert "Nothing was written to" in out

    def test_a_listed_object_that_was_not_imported_fails_but_the_rest_is_written(
        self, tmp_path
    ):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(
            output_file=output, listed_objects=[_listed(TABLE), _listed(TEMP_VIEW)]
        )

        out, message = _output_and_failure_message(
            reporter, _response(TABLE, TEMP_VIEW)
        )

        assert output.path.read_text(encoding="utf-8") == TABLE["definition"] + "\n"
        assert f"Definitions written to {output.path.resolve()}." in out
        assert message == (
            "1 imported, 1 not supported out of 2 total. "
            "VIEW DB.PUBLIC.V_TEMP was listed but not imported."
        )

    def test_a_listed_object_that_was_not_imported_fails_next_to_a_scope(
        self, tmp_path
    ):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(
            output_file=output, listed_objects=[_listed(MISSING_TABLE)]
        )

        _, message = _output_and_failure_message(
            reporter, _response(SCHEMA, TABLE, TEMP_VIEW, MISSING_TABLE)
        )

        assert message == (
            "2 imported, 1 not supported, 1 not visible out of 4 total. "
            "TABLE DB.PUBLIC.MISSING was listed but not imported."
        )

    def test_objects_only_a_scope_selected_do_not_fail_when_listed_ones_imported(
        self, tmp_path
    ):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(output_file=output, listed_objects=[_listed(TABLE)])

        out = capture_reporter_output(reporter, _response(SCHEMA, TABLE, TEMP_VIEW))

        assert "2 imported, 1 not supported out of 3 total." in out
        assert "Error" not in out

    def test_succeeds_when_every_listed_object_was_imported(self, tmp_path):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(
            output_file=output, listed_objects=[_listed(SCHEMA), _listed(TABLE)]
        )

        out = capture_reporter_output(reporter, _response(SCHEMA, TABLE))

        assert "2 imported out of 2 total." in out

    @pytest.mark.parametrize(
        "listed_type,listed_name",
        [
            ("table", "db.public.t1"),
            ("TABLE", '"DB"."PUBLIC"."T1"'),
            ("TABLE", 'db . public . "T1"'),
        ],
    )
    def test_a_listed_object_matches_the_name_the_server_resolved(
        self, tmp_path, listed_type, listed_name
    ):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(
            output_file=output,
            listed_objects=[ImportObject(object_type=listed_type, name=listed_name)],
        )

        out = capture_reporter_output(reporter, _response(TABLE))

        assert "1 imported out of 1 total." in out
        assert "Error" not in out

    def test_a_listed_procedure_matches_whatever_argument_type_aliases_it_uses(
        self, tmp_path
    ):
        output = SecurePath(tmp_path) / "definitions.sql"
        procedure = {
            "type": "PROCEDURE",
            "name": "DB.PUBLIC.ADD_ONE(NUMBER, VARCHAR)",
            "status": "SUCCESS",
            "definition": "DEFINE PROCEDURE DB.PUBLIC.ADD_ONE(X NUMBER, Y VARCHAR);",
        }
        reporter = ImportReporter(
            output_file=output,
            listed_objects=[
                ImportObject(
                    object_type="procedure", name="db.public.add_one(int, string)"
                )
            ],
        )

        out = capture_reporter_output(reporter, _response(procedure))

        assert "1 imported out of 1 total." in out
        assert "Error" not in out

    @pytest.mark.parametrize(
        "scopes", [[], [ImportScope("DB", schema="S", types=("PROCEDURE",))]]
    )
    def test_a_listed_overload_matches_with_its_argument_type_aliases(
        self, tmp_path, scopes
    ):
        output = SecurePath(tmp_path) / "definitions.sql"
        no_arguments = {
            "type": "PROCEDURE",
            "name": "DB.S.P()",
            "status": "SUCCESS",
            "definition": "DEFINE PROCEDURE DB.S.P();",
        }
        number = {
            "type": "PROCEDURE",
            "name": "DB.S.P(NUMBER)",
            "status": "SUCCESS",
            "definition": "DEFINE PROCEDURE DB.S.P(X NUMBER(38,0));",
        }
        reporter = ImportReporter(
            output_file=output,
            listed_objects=[
                ImportObject(object_type="PROCEDURE", name="DB.S.P(INT)"),
                ImportObject(object_type="PROCEDURE", name="DB.S.P()"),
            ],
            scopes=scopes,
        )

        out = capture_reporter_output(reporter, _response(no_arguments, number))

        assert "2 imported out of 2 total." in out
        assert "Error" not in out

    def test_a_quoted_name_does_not_match_the_same_name_in_another_case(self, tmp_path):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(
            output_file=output,
            listed_objects=[ImportObject(object_type="TABLE", name='DB.PUBLIC."t1"')],
        )

        _, message = _output_and_failure_message(reporter, _response(TABLE))

        assert message == (
            '1 imported out of 1 total. TABLE DB.PUBLIC."t1" was listed but not imported.'
        )

    def test_a_listed_procedure_does_not_match_another_overload(self, tmp_path):
        output = SecurePath(tmp_path) / "definitions.sql"
        imported = {
            "type": "PROCEDURE",
            "name": "DB.S.P(NUMBER)",
            "status": "SUCCESS",
            "definition": "DEFINE PROCEDURE DB.S.P(X NUMBER);",
        }
        missing = {
            "type": "PROCEDURE",
            "name": "DB.S.P(VARCHAR)",
            "status": "NOT_VISIBLE",
        }
        reporter = ImportReporter(
            output_file=output,
            listed_objects=[
                ImportObject(object_type="PROCEDURE", name="DB.S.P(STRING)")
            ],
            scopes=[ImportScope("DB", schema="S", types=("PROCEDURE",))],
        )

        _, message = _output_and_failure_message(reporter, _response(imported, missing))

        assert message == (
            "1 imported, 1 not visible out of 2 total. "
            "PROCEDURE DB.S.P(STRING) was listed but not imported."
        )

    def test_a_success_without_a_definition_is_not_counted_as_imported(self, tmp_path):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(output_file=output)
        no_definition = {"type": "TABLE", "name": "DB.PUBLIC.T2", "status": "SUCCESS"}

        out = capture_reporter_output(reporter, _response(TABLE, no_definition))

        assert output.path.read_text(encoding="utf-8") == TABLE["definition"] + "\n"
        assert f"{fail_mark()} FAILED        TABLE DB.PUBLIC.T2" in out
        assert f"  {tree_leaf()} No definition was returned for this object." in out
        assert "1 imported, 1 failed out of 2 total." in out

    def test_marks_fall_back_to_ascii_on_a_console_that_is_not_utf(self, tmp_path):
        reporter = ImportReporter(output_file=SecurePath(tmp_path) / "definitions.sql")

        with mock.patch(
            "snowflake.cli._plugins.dcm.glyphs.ascii_only", return_value=True
        ):
            out = capture_reporter_output(reporter, _response(TABLE, TEMP_VIEW))

        assert "v SUCCESS       TABLE DB.PUBLIC.T1" in out
        assert "x NOT SUPPORTED VIEW  DB.PUBLIC.V_TEMP" in out
        assert "  `- DB.PUBLIC.V_TEMP is a temporary view" in out

    @pytest.mark.parametrize(
        "result",
        [
            {"objects": []},
            {"format_version": "1", "objects": []},
            {"format_version": 1.0, "objects": []},
            {"format_version": True, "objects": []},
        ],
    )
    def test_a_missing_or_non_integer_format_version_is_rejected(
        self, tmp_path, result
    ):
        reporter = ImportReporter(output_file=SecurePath(tmp_path) / "definitions.sql")

        message = _failure_message(reporter, FakeCursor(result))

        assert message == "Could not process response."

    def test_a_newer_format_version_is_processed_with_a_warning(self, tmp_path, caplog):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(output_file=output)

        out = capture_reporter_output(
            reporter, FakeCursor({"format_version": 2, "objects": [TABLE]})
        )

        assert f"{pass_mark()} SUCCESS       TABLE DB.PUBLIC.T1" in out
        assert output.path.read_text() == TABLE["definition"] + "\n"
        assert "format_version 2 is newer than supported (1)" in caplog.text

    @pytest.mark.parametrize("result", [[], "x", {"format_version": 1, "objects": "x"}])
    def test_a_result_of_the_wrong_shape_is_rejected(self, tmp_path, result):
        reporter = ImportReporter(output_file=SecurePath(tmp_path) / "definitions.sql")

        message = _failure_message(reporter, FakeCursor(result))

        assert message == "Could not process response."

    def test_entries_that_are_not_objects_are_skipped(self, tmp_path):
        output = SecurePath(tmp_path) / "definitions.sql"
        reporter = ImportReporter(output_file=output)

        out = capture_reporter_output(reporter, _response("not_a_dict", TABLE))

        assert output.path.read_text(encoding="utf-8") == TABLE["definition"] + "\n"
        assert "1 imported out of 1 total." in out

    def test_an_unknown_status_is_logged(self, tmp_path, caplog):
        reporter = ImportReporter(output_file=SecurePath(tmp_path) / "definitions.sql")
        unknown = {"type": "TABLE", "name": "DB.PUBLIC.T2", "status": "ERROR"}

        capture_reporter_output(reporter, _response(TABLE, unknown))

        assert "returned status 'ERROR' for TABLE DB.PUBLIC.T2" in caplog.text

    def test_missing_objects_are_an_empty_result(self, tmp_path):
        reporter = ImportReporter(output_file=SecurePath(tmp_path) / "definitions.sql")

        out = capture_reporter_output(reporter, FakeCursor({"format_version": 1}))

        assert "No objects found matching the selection." in out

    def test_overwrites_an_existing_file_only_when_allowed(self, tmp_path):
        target = tmp_path / "definitions.sql"
        target.write_text("DEFINE TABLE OLD (ID INT);\n")

        refused = _failure_message(
            ImportReporter(output_file=SecurePath(target)), _response(TABLE)
        )
        capture_reporter_output(
            ImportReporter(output_file=SecurePath(target), overwrite=True),
            _response(TABLE),
        )

        assert "Use --force to overwrite it." in refused
        assert target.read_text(encoding="utf-8") == TABLE["definition"] + "\n"
