"""The transaction surface as a driver sees it.

The engine-level cases live in
``crates/snowflake-emulator/tests/transactions.rs``. What is left here is the
part only the driver can observe: the declared type and nullability it parses
out of ``cursor.description``, and the login parameter round-trip — the one way a
client asks for ``AUTOCOMMIT`` before any SQL runs.

No case here asserts that a transaction defers or rolls back writes: this
emulator records transactions but does not implement them yet, and a test that
claimed otherwise would be asserting the bug. See ``docs/transactions.md``.
"""

import snowflake.connector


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


def test_transaction_context_functions_are_text_and_null(connection):
    """Both are TEXT and answer NULL while no transaction is tracked."""
    cursor = connection.cursor()
    cursor.execute("SELECT CURRENT_TRANSACTION(), LAST_TRANSACTION()")
    assert [column.name for column in cursor.description] == [
        "CURRENT_TRANSACTION()",
        "LAST_TRANSACTION()",
    ]
    assert cursor.fetchone() == (None, None)


def test_connection_commit_and_rollback_discard_or_keep_the_writes(connection):
    """`Connection.rollback()` and `commit()` reach the engine's transaction.

    The engine-level cases in `tests/transactions.rs` cover what a transaction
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
