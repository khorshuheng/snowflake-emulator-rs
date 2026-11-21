"""Stages through the real driver: querying, loading, unloading, and transfers.

`PUT`/`GET` need `stageInfo.locationType = "LOCAL_FS"`, which the connector
supports up to 3.x; on newer connectors those steps are skipped and the stage is
populated through its `URL` instead.
"""

import pathlib

import pytest

URL_STAGE = "file://{directory}"


def _write(path: pathlib.Path, contents: str) -> pathlib.Path:
    path.write_text(contents)
    return path


def _skip_without_local_fs(error: Exception) -> None:
    if "LOCAL_FS" in str(error) or "location type" in str(error):
        pytest.skip(f"connector does not support LOCAL_FS stages: {error}")


def test_select_copy_and_unload_through_a_url_stage(connection, tmp_path):
    cur = connection.cursor()
    staging = tmp_path / "staging"
    staging.mkdir()
    _write(staging / "people.csv", "id,name\n1,alpha\n2,beta\n")
    _write(staging / "partial.csv", "id,name\n3,gamma\n")

    cur.execute("CREATE TABLE people (id NUMBER(38,0), name VARCHAR(20))")
    cur.execute(
        "CREATE STAGE people_stage URL='{}' FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)".format(
            URL_STAGE.format(directory=staging)
        )
    )

    cur.execute("LIST @people_stage")
    assert sorted(row[0] for row in cur.fetchall()) == [
        "PEOPLE_STAGE/partial.csv",
        "PEOPLE_STAGE/people.csv",
    ]

    # A stage is a queryable relation; `$n` addresses file columns by position.
    cur.execute(
        "SELECT $1::INT AS id, UPPER($2) AS name FROM @people_stage/people.csv ORDER BY id"
    )
    assert cur.fetchall() == [(1, "ALPHA"), (2, "BETA")]

    cur.execute(
        "SELECT metadata$filename AS file, metadata$file_row_number AS row FROM @people_stage"
    )
    assert cur.fetchall() == [
        ("partial.csv", 1),
        ("people.csv", 1),
        ("people.csv", 2),
    ]

    # A transformed load.
    cur.execute(
        "COPY INTO people FROM (SELECT $1::INT, $2 FROM @people_stage/people.csv "
        "WHERE $1::INT > 0)"
    )
    loaded = cur.fetchall()
    assert loaded[0][1] == "LOADED", loaded
    assert loaded[0][3] == 2, loaded

    # Unload a query result into the stage and read the file with Python.
    cur.execute("COPY INTO @people_stage/export FROM (SELECT id, name FROM people)")
    unloaded = cur.fetchall()
    assert unloaded[0][0] == "PEOPLE_STAGE/export/data_0_0_0.csv.gz", unloaded
    assert unloaded[0][2] == 2, unloaded

    export = staging / "export" / "data_0_0_0.csv.gz"
    assert export.is_file(), export
    import gzip

    assert gzip.decompress(export.read_bytes()).decode().splitlines() == [
        "ID,NAME",
        "1,alpha",
        "2,beta",
    ]

    cur.execute("REMOVE @people_stage/partial.csv")
    assert len(cur.fetchall()) == 1
    cur.execute("LIST @people_stage")
    assert sorted(row[0] for row in cur.fetchall()) == [
        "PEOPLE_STAGE/export/data_0_0_0.csv.gz",
        "PEOPLE_STAGE/people.csv",
    ]


def test_json_stage_loads_variant_values(connection, tmp_path):
    cur = connection.cursor()
    staging = tmp_path / "json"
    staging.mkdir()
    _write(
        staging / "docs.json",
        '{"id":1,"name":"alpha"}\n{"id":2,"name":"beta"}\n',
    )
    cur.execute("CREATE TABLE documents (doc VARIANT)")
    cur.execute(
        "CREATE STAGE json_stage URL='{}' FILE_FORMAT=(TYPE=JSON)".format(
            URL_STAGE.format(directory=staging)
        )
    )

    # A stage query sees the variant values before they are loaded.
    cur.execute("SELECT $1:name::VARCHAR FROM @json_stage ORDER BY $1:id::INT")
    assert cur.fetchall() == [("alpha",), ("beta",)]

    cur.execute("COPY INTO documents FROM @json_stage")
    assert cur.fetchall()[0][1] == "LOADED"
    cur.execute(
        "SELECT doc:id::INT AS id, doc:name::VARCHAR AS name FROM documents ORDER BY id"
    )
    assert cur.fetchall() == [(1, "alpha"), (2, "beta")]


def test_put_and_get_transfers(connection, tmp_path):
    cur = connection.cursor()
    cur.execute("CREATE TABLE uploaded (id NUMBER(38,0), name VARCHAR(20))")
    cur.execute("CREATE STAGE upload_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
    source = _write(tmp_path / "upload.csv", "id,name\n7,eta\n")

    try:
        cur.execute(f"PUT file://{source} @upload_stage AUTO_COMPRESS=FALSE")
    except Exception as error:  # noqa: BLE001 - the driver decides the message
        _skip_without_local_fs(error)

    cur.execute("LIST @upload_stage")
    assert [row[0] for row in cur.fetchall()] == ["UPLOAD_STAGE/upload.csv"]

    cur.execute("COPY INTO uploaded FROM @upload_stage")
    assert cur.fetchall()[0][3] == 1
    cur.execute("SELECT id, name FROM uploaded")
    assert cur.fetchall() == [(7, "eta")]

    target = tmp_path / "download"
    target.mkdir()
    try:
        cur.execute(f"GET @upload_stage file://{target}")
    except Exception as error:  # noqa: BLE001 - the driver decides the message
        _skip_without_local_fs(error)
    assert (target / "upload.csv").is_file()
