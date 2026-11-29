"""The transaction surface as a driver sees it.

The engine-level cases live in
``crates/snowflake-emulator/tests/it/transactions.rs``. What is left here is the
part only the driver can observe: the declared type and nullability it parses
out of ``cursor.description``, and the login parameter round-trip — the one way a
client asks for ``AUTOCOMMIT`` before any SQL runs.

No case here asserts that a transaction defers or rolls back writes: this
emulator records transactions but does not implement them yet, and a test that
claimed otherwise would be asserting the bug. See ``docs/transactions.md``.
"""

import snowflake.connector
import pytest


def test_tcl_statements_describe_a_status_column(connection):
    """`BEGIN`, `COMMIT`, and `ROLLBACK` answer with one TEXT `status` row.

    A live account reports the column lower-case and nullable, which is why the
    name is not normalised like a query column: the driver passes it through.
    """
    cursor = connection.cursor()
    for statement in ("BEGIN", "COMMIT", "ROLLBACK"):
        cursor.execute(statement)
        assert [(column.name, column.type_code) for column in cursor.description] == [
            ("status", 2)
        ], statement
        assert cursor.fetchall() == [("Statement executed successfully.",)], statement


def test_connect_autocommit_false_is_reported_back(emulator_port):
    """`autocommit=False` travels in the login body and back out again."""
    connection = snowflake.connector.connect(
        user="test_user",
        password="test_password",
        account="test_account",
        host="127.0.0.1",
        port=emulator_port,
        protocol="http",
        disable_ocsp_checks=True,
        autocommit=False,
    )
    try:
        assert connection.get_autocommit() is False
    finally:
        connection.close()


def test_transaction_context_functions_are_text_and_null(connector_factory):
    """Both are TEXT and answer NULL while no transaction is tracked.

    A fresh session, because `LAST_TRANSACTION()` keeps the last transaction of
    the session it runs in and the shared fixture has run some.
    """
    connection = connector_factory(database="emulator_db", schema="public")
    cursor = connection.cursor()
    cursor.execute("SELECT CURRENT_TRANSACTION(), LAST_TRANSACTION()")
    assert [column.name for column in cursor.description] == [
        "CURRENT_TRANSACTION()",
        "LAST_TRANSACTION()",
    ]
    assert cursor.fetchone() == (None, None)


def test_connection_commit_and_rollback_discard_or_keep_the_writes(connection):
    """`Connection.rollback()` and `commit()` reach the engine's transaction.

    The engine-level cases in `tests/it/transactions.rs` cover what a transaction
    does; this one covers the client's own handle on it, which is a different
    code path in the driver (`ROLLBACK`/`COMMIT` as a connection method rather
    than a statement).
    """
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE txn_client (i INT)")

    cursor.execute("BEGIN")
    cursor.execute("INSERT INTO txn_client VALUES (1), (2)")
    connection.rollback()
    cursor.execute("SELECT COUNT(*) FROM txn_client")
    assert cursor.fetchone() == (0,), "a rollback keeps nothing"

    cursor.execute("BEGIN")
    cursor.execute("INSERT INTO txn_client VALUES (3)")
    cursor.execute("SELECT COUNT(*) FROM txn_client")
    assert cursor.fetchone() == (1,), "a transaction reads its own writes"
    connection.commit()
    cursor.execute("SELECT i FROM txn_client")
    assert cursor.fetchall() == [(3,)]


def test_autocommit_false_holds_the_writes_until_a_commit(connector_factory):
    """`connect(autocommit=False)` reaches the engine's implicit transaction.

    This is the client contract the engine cannot check on its own: the value
    travels in the login body, and the driver closes the session without a
    `COMMIT`, which is the case the document calls an implicit `ROLLBACK` at the
    end of a session.
    """
    first = connector_factory(autocommit=False, database="emulator_db", schema="public")
    cursor = first.cursor()
    cursor.execute("CREATE OR REPLACE TABLE txn_autocommit (i INT)")

    cursor.execute("INSERT INTO txn_autocommit VALUES (1)")
    cursor.execute("SELECT COUNT(*) FROM txn_autocommit")
    assert cursor.fetchone() == (1,), "the transaction reads its own writes"
    first.rollback()
    cursor.execute("SELECT COUNT(*) FROM txn_autocommit")
    assert cursor.fetchone() == (0,), "a rollback discards them"

    cursor.execute("INSERT INTO txn_autocommit VALUES (2)")
    first.close()

    second = connector_factory(database="emulator_db", schema="public")
    other = second.cursor()
    other.execute("SELECT COUNT(*) FROM txn_autocommit")
    assert other.fetchone() == (0,), "closing the session rolled the transaction back"


def test_another_connection_sees_and_aborts_the_transaction(connector_factory):
    """The registry is shared, so a second client can see and abort it.

    Only the driver can check this one: it needs two real sessions and the
    error codes the client maps (`000624` for the ignored statement, `000670`
    for the refused commit).
    """
    victim = connector_factory(database="emulator_db", schema="public")
    victim_cursor = victim.cursor()
    victim_cursor.execute("CREATE OR REPLACE TABLE txn_abort (i INT)")
    victim_cursor.execute("BEGIN NAME victim")
    victim_cursor.execute("INSERT INTO txn_abort VALUES (1)")
    victim_cursor.execute("SELECT CURRENT_TRANSACTION()")
    transaction = victim_cursor.fetchone()[0]

    other = connector_factory(database="emulator_db", schema="public")
    other_cursor = other.cursor()
    other_cursor.execute("SHOW TRANSACTIONS")
    # `SHOW TRANSACTIONS.id` is a NUMBER while `CURRENT_TRANSACTION()` is TEXT.
    listed = [(str(row[0]), row[3], row[5]) for row in other_cursor.fetchall()]
    assert (transaction, "VICTIM", "running") in listed, listed

    other_cursor.execute(f"SELECT SYSTEM$ABORT_TRANSACTION({transaction})")
    assert other_cursor.fetchone() == (f"Aborted transaction id: {transaction}",)
    other_cursor.execute(f"SELECT SYSTEM$ABORT_TRANSACTION({transaction})")
    assert other_cursor.fetchone()[0] == f"Could not abort txn: {transaction}"

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as ignored:
        victim_cursor.execute("SELECT 1")
    assert ignored.value.errno == 624
    assert ignored.value.sqlstate == "57014"

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as refused:
        victim_cursor.execute("COMMIT")
    assert refused.value.errno == 670

    victim_cursor.execute("SELECT COUNT(*) FROM txn_abort")
    assert victim_cursor.fetchone() == (0,), "the aborted transaction published nothing"


def test_show_locks_and_show_parameters_carry_their_declared_types(connection):
    """The two monitoring statements, as the driver parses them.

    Only the driver can check the declared types: `SHOW LOCKS` reports the
    transaction as a NUMBER and the two times as `TIMESTAMP_LTZ`, and
    `SHOW PARAMETERS` is all TEXT — a wrong declaration is invisible in-process.
    """
    import datetime

    cursor = connection.cursor()
    cursor.execute("SHOW LOCKS")
    assert [(column.name, column.type_code) for column in cursor.description] == [
        ("resource", 2),
        ("type", 2),
        ("transaction", 0),
        ("transaction_started_on", 6),
        ("status", 2),
        ("acquired_on", 6),
        ("query_id", 2),
    ]
    assert cursor.fetchall() == []

    cursor.execute("SHOW PARAMETERS LIKE 'LOCK_TIMEOUT'")
    assert [(column.name, column.type_code) for column in cursor.description] == [
        ("key", 2),
        ("value", 2),
        ("default", 2),
        ("level", 2),
        ("description", 2),
        ("type", 2),
    ]
    key, value, default, level, _description, kind = cursor.fetchone()
    assert (key, value, default, level, kind) == ("LOCK_TIMEOUT", "43200", "43200", "", "NUMBER")

    # A lock held by a transaction is reported with its start time as LTZ.
    cursor.execute("CREATE OR REPLACE TABLE lock_view (i INT)")
    cursor.execute("INSERT INTO lock_view VALUES (0)")
    cursor.execute("BEGIN")
    # A statement that rewrites rows claims the table; a plain `INSERT` inside a
    # transaction writes into the session's own copy and holds nothing.
    cursor.execute("UPDATE lock_view SET i = 1")
    cursor.execute("SHOW LOCKS")
    rows = cursor.fetchall()
    holder = next(row for row in rows if row[4] == "HOLDING")
    assert holder[0] == "EMULATOR_DB.PUBLIC.LOCK_VIEW"
    assert holder[1] == "PARTITIONS"
    assert isinstance(holder[2], int)
    assert holder[3].tzinfo is not None, "transaction_started_on is TIMESTAMP_LTZ"
    assert isinstance(holder[5], datetime.datetime)
    cursor.execute("ROLLBACK")
