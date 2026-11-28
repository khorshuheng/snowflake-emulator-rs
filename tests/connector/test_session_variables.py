"""Session variables over the real driver.

The SQL behaviour is pinned in `crates/snowflake-emulator/tests/it/session_variables.rs`;
what is only visible over the wire is here:

* `SHOW VARIABLES` column types, which the driver parses per declared type.
* A variable belonging to *its* session: two real connections must not see each
  other's variables, and a closed session's variables are gone.
* Login `session_parameters`: the driver's `session_parameters={…}` argument is
  applied to the session it logs in, and the response echoes what the session
  actually has (the driver caches `TIMEZONE` from it).
"""

import pytest


def test_set_and_select_return_the_typed_value(connection):
    cursor = connection.cursor()
    cursor.execute("SET typed_fixed = 40")
    assert cursor.fetchall() == [("Statement executed successfully.",)]

    # The driver parses each value against the declared type, so a `$name`
    # substitution that arrived as text would fail here rather than silently
    # become a string.
    cursor.execute("SELECT $typed_fixed, $typed_fixed + 2")
    assert cursor.fetchall() == [(40, 42)]
    # Wire type 0 is FIXED: the value is a number, not the text of one.
    assert [column.type_code for column in cursor.description] == [0, 0]

    cursor.execute("SET typed_text = 'example'")
    cursor.execute("SELECT $typed_text, LENGTH($typed_text)")
    assert cursor.fetchall() == [("example", 7)]

    cursor.execute("SET typed_date = '2024-01-02'::DATE")
    cursor.execute("SELECT $typed_date")
    value = cursor.fetchone()[0]
    assert value.isoformat() == "2024-01-02"

    cursor.execute("UNSET typed_fixed, typed_text, typed_date")


def test_show_variables_declares_a_type_the_driver_can_parse(connection):
    cursor = connection.cursor()
    cursor.execute("SET shown = 10")
    cursor.execute("SHOW VARIABLES LIKE 'SHOWN'")
    # Snowflake's own lower-case labels: `SELECT "value"` (quoted) is the
    # documented way to read one, and `dict(zip(...))`/pandas keys follow.
    names = [column.name for column in cursor.description]
    assert names == [
        "session_id",
        "created_on",
        "updated_on",
        "name",
        "value",
        "type",
        "comment",
    ]
    # Every column is declared VARCHAR (type code 2), so the driver hands back
    # strings rather than failing to parse one against a narrower type.
    assert {column.type_code for column in cursor.description} == {2}
    row = cursor.fetchone()
    assert row[3] == "SHOWN"
    assert row[4] == "10"
    assert row[5] == "fixed"
    cursor.execute("UNSET shown")

    # The payoff of the lower-case labels: a client that addresses the column by
    # name finds it. With `VALUE` this row lookup silently returned None.
    import snowflake.connector

    dict_cursor = connection.cursor(snowflake.connector.DictCursor)
    dict_cursor.execute("SET shown = 10")
    dict_cursor.execute("SHOW VARIABLES LIKE 'SHOWN'")
    by_name = dict_cursor.fetchone()
    assert by_name["name"] == "SHOWN"
    assert by_name["value"] == "10"
    dict_cursor.execute("UNSET shown")


def test_variables_are_private_to_their_session(connector_factory):
    first = connector_factory()
    second = connector_factory()
    first_cursor = first.cursor()
    second_cursor = second.cursor()
    for cursor in (first_cursor, second_cursor):
        cursor.execute("USE DATABASE emulator_db")
        cursor.execute("USE SCHEMA emulator_db.public")
        cursor.execute("SHOW VARIABLES")
        cursor.fetchall()

    first_cursor.execute("SET private_variable = 'first'")
    first_cursor.execute("SELECT $private_variable")
    assert first_cursor.fetchone() == ("first",)

    # The other session has its own (empty) variable namespace.
    second_cursor.execute("SHOW VARIABLES")
    assert second_cursor.fetchall() == []
    with pytest.raises(Exception) as error:
        second_cursor.execute("SELECT $private_variable")
    assert "does not exist" in str(error.value)

    # Dropping the session drops its variables.
    first.close()
    replacement = connector_factory()
    replacement_cursor = replacement.cursor()
    replacement_cursor.execute("SHOW VARIABLES")
    assert replacement_cursor.fetchall() == []


def test_login_session_parameters_set_up_the_session(connector_factory):
    connection = connector_factory(
        session_parameters={
            "TIMEZONE": "UTC",
            "WEEK_START": "3",
            "DATE_OUTPUT_FORMAT": "DD/MM/YYYY",
        }
    )
    # The driver caches the login response's TIMEZONE and renders `TIMESTAMP_LTZ`
    # with it, so this asserts the response, not just the server state.
    assert connection._session_parameters["TIMEZONE"] == "UTC"
    cursor = connection.cursor()
    # WEEK_START=3 means a week starts on Wednesday: 2024-01-01 was a Monday, so
    # it belongs to week 52 of 2023.
    cursor.execute("SELECT WEEKOFYEAR('2024-01-01'::DATE)")
    assert cursor.fetchone() == (52,)


def test_login_ignores_parameters_the_emulator_does_not_implement(connector_factory):
    # Clients send plenty of parameters that only concern the client; rejecting
    # them would make the emulator unusable.
    connection = connector_factory(
        session_parameters={"CLIENT_SESSION_KEEP_ALIVE": "true", "QUERY_TAG": "probe"}
    )
    cursor = connection.cursor()
    cursor.execute("SELECT 1")
    assert cursor.fetchone() == (1,)


def test_an_unimplemented_session_parameter_is_an_error_over_the_wire(connection):
    cursor = connection.cursor()
    with pytest.raises(Exception) as error:
        cursor.execute("ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 60")
    assert "STATEMENT_TIMEOUT_IN_SECONDS is not implemented" in str(error.value)
    assert error.value.errno == 1001, error.value
