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
import pytest
from snowflake.cli._plugins.dcm.import_selection import (
    ImportObject,
    ImportScope,
    ImportSelection,
    build_selection,
)
from snowflake.cli.api.exceptions import CliError


def _payload(**kwargs):
    return build_selection(**kwargs).to_json()


class TestScopes:
    def test_a_database_is_one_scope(self):
        assert build_selection(scopes=["SALES"]) == ImportSelection(
            scopes=(ImportScope(database="SALES"),)
        )
        assert _payload(scopes=["SALES"]) == {"scopes": [{"database": "SALES"}]}

    def test_a_schema_with_types_is_one_scope(self):
        assert _payload(scopes=["SALES.RAW,type=TABLE,type=view"]) == {
            "scopes": [
                {
                    "database": "SALES",
                    "schemas": ["RAW"],
                    "types": ["TABLE", "VIEW"],
                }
            ]
        }

    def test_each_scope_is_sent_as_given_in_order(self):
        assert _payload(
            scopes=["SALES.RAW,type=TABLE", "HR,type=TASK", "SALES", "SALES.RAW"]
        ) == {
            "scopes": [
                {"database": "SALES", "schemas": ["RAW"], "types": ["TABLE"]},
                {"database": "HR", "types": ["TASK"]},
                {"database": "SALES"},
                {"database": "SALES", "schemas": ["RAW"]},
            ]
        }

    def test_unquoted_and_quoted_names_are_separate_scopes(self):
        assert _payload(scopes=["a", '"a"']) == {
            "scopes": [{"database": "a"}, {"database": '"a"'}]
        }

    def test_a_repeated_type_is_kept_once(self):
        assert _payload(scopes=["SALES.RAW,type=TABLE,type=table"]) == {
            "scopes": [{"database": "SALES", "schemas": ["RAW"], "types": ["TABLE"]}]
        }

    def test_quoted_names_may_contain_commas_and_equal_signs(self):
        assert _payload(scopes=['"My,Db"."A=B", type = TABLE']) == {
            "scopes": [
                {"database": '"My,Db"', "schemas": ['"A=B"'], "types": ["TABLE"]}
            ]
        }

    def test_quoted_names_may_contain_escaped_quotes(self):
        assert _payload(scopes=['"A""B".C']) == {
            "scopes": [{"database": '"A""B"', "schemas": ["C"]}]
        }


class TestObjects:
    def test_objects_keep_colons_and_signatures_in_names(self):
        assert build_selection(
            objects=[
                "TABLE:MY_DB.PUBLIC.T1",
                "PROCEDURE:MY_DB.PUBLIC.P1(NUMBER, VARCHAR)",
                'VIEW:MY_DB.PUBLIC."A:B"',
            ]
        ) == ImportSelection(
            objects=(
                ImportObject(object_type="TABLE", name="MY_DB.PUBLIC.T1"),
                ImportObject(
                    object_type="PROCEDURE", name="MY_DB.PUBLIC.P1(NUMBER, VARCHAR)"
                ),
                ImportObject(object_type="VIEW", name='MY_DB.PUBLIC."A:B"'),
            )
        )

    def test_spaces_around_the_type_and_name_are_dropped(self):
        assert _payload(objects=[" TABLE : DB.S.T "]) == {
            "objects": [{"type": "TABLE", "name": "DB.S.T"}]
        }


class TestScopesAndObjects:
    def test_scopes_and_objects_are_sent_together(self):
        assert _payload(
            scopes=["SALES.RAW,type=TABLE", "HR"],
            objects=["TABLE:SALES.RAW.ORDERS", "VIEW:FINANCE.PUBLIC.V1"],
        ) == {
            "scopes": [
                {"database": "SALES", "schemas": ["RAW"], "types": ["TABLE"]},
                {"database": "HR"},
            ],
            "objects": [
                {"type": "TABLE", "name": "SALES.RAW.ORDERS"},
                {"type": "VIEW", "name": "FINANCE.PUBLIC.V1"},
            ],
        }


@pytest.mark.parametrize(
    "kwargs,expected_msg",
    [
        ({}, "At least one --scope or --object must be provided"),
        ({"scopes": [""]}, "Invalid --scope value ''. Expected format"),
        ({"scopes": ["A.B.C"]}, "Invalid --scope value 'A.B.C'. Expected format"),
        ({"scopes": ["A."]}, "Invalid --scope value 'A.'. Expected format"),
        ({"scopes": ['"A']}, "Invalid --scope value '\"A'. Expected format"),
        (
            {"scopes": ["A,type=TABLE,VIEW"]},
            "Invalid --scope value 'A,type=TABLE,VIEW': 'VIEW' is not type=TYPE.",
        ),
        (
            {"scopes": ["A,types=TABLE"]},
            "Invalid --scope value 'A,types=TABLE': 'types=TABLE' is not type=TYPE.",
        ),
        ({"scopes": ["A,type="]}, "'type=' is not type=TYPE."),
        ({"scopes": ["A,"]}, "'' is not type=TYPE."),
        (
            {"objects": ["MY_DB.PUBLIC.T1"]},
            "Invalid --object value 'MY_DB.PUBLIC.T1'. Expected format TYPE:NAME",
        ),
        (
            {"objects": [":MY_DB.PUBLIC.T1"]},
            "Invalid --object value ':MY_DB.PUBLIC.T1'. Expected format TYPE:NAME",
        ),
        (
            {"objects": ["TABLE:"]},
            "Invalid --object value 'TABLE:'. Expected format TYPE:NAME",
        ),
        (
            {"objects": ['MY_DB.PUBLIC."A:B"']},
            "Invalid --object value 'MY_DB.PUBLIC.\"A:B\"'. Expected format TYPE:NAME",
        ),
        (
            {"objects": ["DYNAMIC TABLE:DB.S.DT"]},
            "Invalid --object value 'DYNAMIC TABLE:DB.S.DT'. Expected format TYPE:NAME",
        ),
    ],
)
def test_invalid_selections_raise_cli_error(kwargs, expected_msg):
    with pytest.raises(CliError) as error:
        build_selection(**kwargs)
    assert expected_msg in error.value.message
