from unittest import mock

from snowflake.cli._plugins.sql.manager import SqlManager


@mock.patch("snowflake.cli.api.sql_execution.BaseSqlExecutor._execute_string")
def test_execute_passed_correct_query(mock_execute_string):
    sql_manager = SqlManager()

    _, result_generator = sql_manager.execute(
        query="select 1; select 2", files=None, std_in=False
    )
    list(result_generator)

    assert mock_execute_string.call_count == 2
    executed_queries = [call.args[0] for call in mock_execute_string.call_args_list]
    assert executed_queries == ["select 1;", "select 2"]


@mock.patch("snowflake.cli.api.sql_execution.BaseSqlExecutor._execute_string")
@mock.patch("snowflake.cli._plugins.sql.manager.SqlManager.disable_autocommit")
def test_compile_dry_run_does_not_execute_or_disable_autocommit(
    mock_disable_autocommit, mock_execute_string
):
    sql_manager = SqlManager()

    cnt, compiled = sql_manager.compile(
        query="select '<% val %>'; select 2;",
        files=None,
        std_in=False,
        data={"val": "ok"},
        single_transaction=True,
        dry_run=True,
    )

    assert cnt == 4
    assert [s.statement for s in compiled] == [
        "BEGIN;",
        "select 'ok';",
        "select 2;",
        "COMMIT;",
    ]
    mock_execute_string.assert_not_called()
    mock_disable_autocommit.assert_not_called()
