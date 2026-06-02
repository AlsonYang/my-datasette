"""Regression tests for the testable core of my-datasette.

These cover the pure logic (table naming, reader selection, nested-type
detection, registry round-tripping) plus an end-to-end conversion that proves
a real parquet -> sqlite build with JSON-cast nested columns.
"""

from __future__ import annotations

import socket
import sqlite3
import tempfile
from pathlib import Path

import duckdb
import pytest
import typer

from my_datasette import cli


# ----------------------------- pure helpers ------------------------------- #
@pytest.mark.parametrize(
    "name, expected",
    [
        ("data/olive_6a722a286f7e_v2.parquet", "olive_6a722a286f7e_v2"),
        ("foo-bar baz.csv", "foo_bar_baz"),
        ("123start.json", "t_123start"),
        ("/abs/path/My.File.parquet", "My_File"),
    ],
)
def test_table_for(name, expected):
    assert cli.table_for(name) == expected


@pytest.mark.parametrize(
    "path, contains",
    [
        ("/x/a.parquet", "read_parquet("),
        ("/x/a.PQ", "read_parquet("),
        ("/x/a.csv", "read_csv_auto("),
        ("/x/a.tsv", "read_csv_auto("),
        ("/x/a.json", "read_json_auto("),
        ("/x/a.ndjson", "read_json_auto("),
        ("/x/a.weird", "'/x/a.weird'"),
    ],
)
def test_reader_for(path, contains):
    sql, _params = cli.reader_for(path)
    assert contains in sql


def test_reader_for_json_has_object_cap():
    sql, _params = cli.reader_for("/x/a.json")
    assert "maximum_object_size=268435456" in sql


def test_reader_for_binds_path_as_param():
    # Path goes through a bound parameter, not string interpolation.
    sql, params = cli.reader_for("/weird/o'brien.parquet")
    assert sql == "read_parquet(?)"
    assert params == ["/weird/o'brien.parquet"]


def test_reader_for_unknown_ext_escapes_quotes():
    # Replacement-scan fallback can't bind a param, so quotes must be escaped.
    sql, params = cli.reader_for("/weird/o'brien.data")
    assert sql == "'/weird/o''brien.data'"
    assert params == []


@pytest.mark.parametrize(
    "name, expected",
    [("col", '"col"'), ('a"b', '"a""b"'), ("x);DROP", '"x);DROP"')],
)
def test_quote_ident(name, expected):
    assert cli.quote_ident(name) == expected


@pytest.mark.parametrize(
    "col_type, nested",
    [
        ("VARCHAR", False),
        ("BIGINT", False),
        ("STRUCT(a VARCHAR)", True),
        ("MAP(VARCHAR, VARCHAR)", True),
        ("INTEGER[]", True),
    ],
)
def test_is_nested(col_type, nested):
    assert cli.is_nested(col_type) is nested


def test_registry_roundtrip(tmp_path):
    info = tmp_path / "8001.info"
    cli.write_info(info, port=8001, pid=4242, db="/tmp/x/view.db", tables="a,b")
    data = cli.read_info(info)
    assert data == {"port": "8001", "pid": "4242", "db": "/tmp/x/view.db", "tables": "a,b"}


def test_remove_tmpdir_guards(tmp_path, monkeypatch):
    temp_root = tmp_path / "temproot"
    temp_root.mkdir()
    monkeypatch.setattr(tempfile, "gettempdir", lambda: str(temp_root))

    ours = temp_root / "my-datasette.abc"
    ours.mkdir()
    wrong_name = temp_root / "important"
    wrong_name.mkdir()
    outside = tmp_path / "my-datasette.evil"  # right name but NOT under temp root
    outside.mkdir()

    cli.remove_tmpdir(str(ours))        # matching + under root -> deleted
    cli.remove_tmpdir(str(wrong_name))  # under root, wrong name -> kept
    cli.remove_tmpdir(str(outside))     # right name, outside root -> kept

    assert not ours.exists()
    assert wrong_name.exists()
    assert outside.exists()


def test_iter_instances_skips_malformed(tmp_path, monkeypatch):
    # One corrupt .info must not abort iteration over the rest.
    monkeypatch.setattr(cli, "REG_DIR", tmp_path)
    (tmp_path / "8001.info").write_text("port='8001'\npid='123'\ndb='/x'\ntables='a'\n")
    (tmp_path / "8002.info").write_text("port='8002'\npid='notanint'\ndb='/y'\ntables='b'\n")
    ports = sorted(port for _info, _data, _pid, port in cli._iter_instances())
    assert ports == [8001]  # malformed 8002 skipped, 8001 still yielded


def test_pick_port_skips_taken():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        taken = s.getsockname()[1]
        s.listen()
        chosen = cli.pick_port(taken)
        assert chosen > taken


# ----------------------------- end-to-end build --------------------------- #
def test_build_db_converts_and_json_casts(tmp_path):
    src = tmp_path / "sample.parquet"
    duckdb.connect().execute(
        f"""COPY (
              SELECT 1 AS id, 'hi' AS doc,
                     {{'turns': [{{'role': 'a', 'text': 'b'}}]}} AS preview_data
            ) TO '{src}' (FORMAT parquet)"""
    )
    db = tmp_path / "view.db"
    tables = cli.build_db([src], str(db), str(tmp_path))
    assert tables == "sample"

    con = sqlite3.connect(db)
    cols = [r[1] for r in con.execute("PRAGMA table_info(sample)")]
    assert cols == ["id", "doc", "preview_data"]
    # nested column is stored as JSON text
    val = con.execute("SELECT preview_data FROM sample").fetchone()[0]
    assert val.startswith("{") and '"turns"' in val


def test_build_db_handles_hostile_identifiers(tmp_path):
    # A column name with quotes/semicolons must be quoted through, not injected.
    src = tmp_path / "weird.parquet"
    duckdb.connect().execute(
        f'''COPY (SELECT 1 AS "we""ird; id") TO '{src}' (FORMAT parquet)'''
    )
    db = tmp_path / "view.db"
    cli.build_db([src], str(db), str(tmp_path))
    con = sqlite3.connect(db)
    cols = [r[1] for r in con.execute("PRAGMA table_info(weird)")]
    assert cols == ['we"ird; id']


def test_build_db_rejects_keyed_object_json(tmp_path):
    # Many distinct keys make DuckDB read this as a non-tabular object (a single
    # MAP column, or one column per key) — either way it must be refused.
    src = tmp_path / "keyed.json"
    body = ", ".join(f'"k{i}": {{"log": [{i}]}}' for i in range(250))
    src.write_text("{" + body + "}")
    with pytest.raises(typer.Exit):
        cli.build_db([src], str(tmp_path / "view.db"), str(tmp_path))


def test_build_db_missing_file(tmp_path):
    with pytest.raises(typer.Exit):
        cli.build_db([tmp_path / "nope.parquet"], str(tmp_path / "v.db"), str(tmp_path))
