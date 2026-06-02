"""my-datasette — ad-hoc datasette viewer for data files.

Converts parquet / csv / tsv / json / ndjson into a throwaway SQLite db (in a
temporary directory) with DuckDB, then serves it with datasette. Foreground by default
(Ctrl-C quits and deletes the temp db); ``-d/--detach`` backgrounds it and
returns the URL so several can run at once, stopped with ``my-datasette stop``.

This is a 1:1 port of the bash version's behavior.
"""

from __future__ import annotations

import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import duckdb
import typer

app = typer.Typer(
    add_completion=False,
    help="Ad-hoc datasette viewer for data files (parquet/csv/json/...).",
)

REG_DIR = Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache")) / "my-datasette"
JSON_OBJECT_CAP = 268_435_456  # 256 MB, matches the bash version


def err(msg: str) -> None:
    typer.echo(msg, err=True)


# --------------------------------------------------------------------------- #
# registry helpers (shared .info format with the bash version)
# --------------------------------------------------------------------------- #
def write_info(path: Path, *, port: int, pid: int, db: str, tables: str) -> None:
    path.write_text(
        f"port='{port}'\npid='{pid}'\ndb='{db}'\ntables='{tables}'\n"
    )


def read_info(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    for line in path.read_text().splitlines():
        if "=" in line:
            key, val = line.split("=", 1)
            data[key.strip()] = val.strip().strip("'")
    return data


def pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def remove_tmpdir(directory: str) -> None:
    """Delete a temp dir, but only if it's one of ours under the temp root.

    Guards against a corrupt/hostile registry entry pointing rmtree at an
    arbitrary directory: the path must both be named ``my-datasette.*`` and live
    under the system temp root (where ``tempfile.mkdtemp`` created it).
    """
    path = Path(directory)
    if not path.is_dir() or not path.name.startswith("my-datasette."):
        return
    try:
        path.resolve().relative_to(Path(tempfile.gettempdir()).resolve())
    except ValueError:
        return  # outside the temp root — refuse to delete
    shutil.rmtree(path, ignore_errors=True)


def _iter_instances():
    """Yield ``(info_path, data, pid, port)`` for each registry file.

    Files that can't be read or parsed are skipped (not deleted) so a single
    corrupt/partial ``.info`` can't abort `list`/`stop` for everything else.
    """
    for info in sorted(REG_DIR.glob("*.info")):
        try:
            data = read_info(info)
            pid = int(data.get("pid") or 0)
            port = int(data.get("port") or 0)
        except (OSError, ValueError):
            continue
        yield info, data, pid, port


# --------------------------------------------------------------------------- #
# conversion helpers
# --------------------------------------------------------------------------- #
def reader_for(abs_path: str) -> tuple[str, list[str]]:
    """Return ``(sql_fragment, params)`` for reading the file.

    The path is bound as a query parameter (``?``) rather than interpolated into
    the SQL string, so paths containing quotes or other SQL metacharacters can't
    break or inject the statement.
    """
    ext = Path(abs_path).suffix.lower().lstrip(".")
    if ext in ("parquet", "pq"):
        return "read_parquet(?)", [abs_path]
    if ext in ("csv", "tsv", "txt"):
        return "read_csv_auto(?)", [abs_path]
    if ext in ("json", "ndjson", "jsonl"):
        return f"read_json_auto(?, maximum_object_size={JSON_OBJECT_CAP})", [abs_path]
    # Unknown extension: fall back to DuckDB's replacement scan, which needs a
    # string literal (no parameter). Escape single quotes so the path still
    # can't break out of the literal.
    return "'" + abs_path.replace("'", "''") + "'", []


def table_for(file_path: str) -> str:
    base = Path(file_path).stem
    name = re.sub(r"[^A-Za-z0-9_]", "_", base)
    if name and name[0].isdigit():
        name = f"t_{name}"
    return name


def pick_port(start: int = 8001) -> int:
    port = start
    while True:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            try:
                sock.bind(("127.0.0.1", port))
                return port
            except OSError:
                port += 1


def port_listening(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.2)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def is_nested(col_type: str) -> bool:
    return bool(re.search(r"STRUCT|MAP|\[\]", col_type))


def quote_ident(name: str) -> str:
    """Double-quote a SQL identifier, escaping any embedded double quotes."""
    return '"' + name.replace('"', '""') + '"'


def build_db(files: list[Path], db_path: str, tmpdir: str) -> str:
    """Load every file into one SQLite db. Returns comma-joined table names.

    Raises typer.Exit(1) with a clear message on unreadable / non-tabular input.
    """
    con = duckdb.connect()
    con.execute("INSTALL sqlite; LOAD sqlite;")
    db_literal = db_path.replace("'", "''")  # escape for the SQL string literal
    con.execute(f"ATTACH '{db_literal}' AS sq (TYPE sqlite);")

    tables: list[str] = []
    for f in files:
        if not f.is_file():
            err(f"my-datasette: no such file: {f}")
            raise typer.Exit(1)
        abs_path = str(f.resolve())
        reader, params = reader_for(abs_path)
        table = table_for(str(f))

        # Introspect schema first; a cryptic reader error becomes a clear one.
        try:
            schema = con.execute(f"DESCRIBE SELECT * FROM {reader}", params).fetchall()
        except duckdb.Error as exc:
            err(f"my-datasette: could not read '{f}' as a table.")
            for line in str(exc).splitlines():
                err(f"  duckdb: {line}")
            err("  Hint: this file may be non-tabular (e.g. nested JSON keyed by id).")
            err("        Flatten it to NDJSON / an array of records first, then view that.")
            raise typer.Exit(1)

        ncols = len(schema)
        if ncols > 200:
            err(f"my-datasette: '{f}' produced {ncols} columns — it is non-tabular")
            err("  (one column per top-level key) and would not be browsable.")
            err("  Flatten it to NDJSON / an array of records first, then view that.")
            raise typer.Exit(1)

        first_type = schema[0][1] if schema else ""
        if ncols == 1 and first_type.startswith("MAP("):
            err(f"my-datasette: '{f}' is a single keyed object (MAP), not a table.")
            err("  It would load as one row holding the entire file.")
            err("  Flatten it to NDJSON / an array of records first, then view that.")
            raise typer.Exit(1)

        # JSON-cast nested columns so they render readably in datasette.
        cols = []
        for name, col_type, *_ in schema:
            ident = quote_ident(name)
            if is_nested(col_type):
                cols.append(f"to_json({ident}) AS {ident}")
            else:
                cols.append(ident)
        select_list = ", ".join(cols) if cols else "*"

        err(f'my-datasette: loading {f} -> table "{table}"')
        con.execute(
            f"CREATE TABLE sq.{table} AS SELECT {select_list} FROM {reader};", params
        )
        tables.append(table)

    con.close()
    return ",".join(tables)


def datasette_argv(db_path: str, port: int, open_browser: bool) -> list[str]:
    exe = shutil.which("datasette")
    base = [exe] if exe else [sys.executable, "-m", "datasette"]
    argv = [*base, db_path, "--port", str(port)]
    if open_browser:
        argv.append("-o")
    return argv


# --------------------------------------------------------------------------- #
# commands
# --------------------------------------------------------------------------- #
@app.command()
def serve(
    files: list[Path] = typer.Argument(..., help="Data files to view."),
    detach: bool = typer.Option(
        False, "-d", "--detach", help="Run in the background and return the URL."
    ),
    open_browser: bool = typer.Option(
        False, "-o", "--open", help="Open a browser at the served URL."
    ),
) -> None:
    """Serve one or more data files in datasette (default command)."""
    REG_DIR.mkdir(parents=True, exist_ok=True)
    for bin_name in ("datasette",):
        if shutil.which(bin_name) is None and bin_name == "datasette":
            # datasette may still be importable as a module; only hard-fail if
            # neither the script nor the module is available.
            try:
                import datasette  # noqa: F401
            except ImportError:
                err("my-datasette: 'datasette' not found on PATH")
                raise typer.Exit(1)

    tmpdir = tempfile.mkdtemp(prefix="my-datasette.")
    db_path = str(Path(tmpdir) / "view.db")
    err(f"my-datasette: temp db -> {db_path}")

    reg_file: Path | None = None

    def cleanup() -> None:
        if reg_file is not None and reg_file.exists():
            reg_file.unlink()
        if Path(tmpdir).is_dir():
            shutil.rmtree(tmpdir, ignore_errors=True)
            err(f"my-datasette: cleaned up temp dir {tmpdir}")

    try:
        tables = build_db(files, db_path, tmpdir)
    except BaseException:
        cleanup()
        raise

    port = pick_port(8001)
    reg_file = REG_DIR / f"{port}.info"

    if not detach:
        # Foreground: cleanup on exit / Ctrl-C.
        write_info(reg_file, port=port, pid=os.getpid(), db=db_path, tables=tables)
        err(
            f"my-datasette: serving at http://127.0.0.1:{port} "
            "(Ctrl-C to quit; temp db auto-deleted)"
        )
        try:
            subprocess.run(datasette_argv(db_path, port, open_browser))
        except KeyboardInterrupt:
            pass
        finally:
            cleanup()
        return

    # Detached: spawn, confirm it bound, then leave the temp db for the daemon.
    logfile = Path(tmpdir) / "server.log"
    with open(logfile, "wb") as log:
        proc = subprocess.Popen(
            datasette_argv(db_path, port, open_browser),
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    write_info(reg_file, port=port, pid=proc.pid, db=db_path, tables=tables)

    ready = False
    for _ in range(50):
        if proc.poll() is not None:
            break
        if port_listening(port):
            ready = True
            break
        time.sleep(0.1)

    if not ready:
        err("my-datasette: server failed to start; last log lines:")
        for line in logfile.read_text(errors="replace").splitlines()[-10:]:
            err(f"  datasette: {line}")
        try:
            proc.terminate()
        except ProcessLookupError:
            pass
        cleanup()
        raise typer.Exit(1)

    err(f"my-datasette: serving at http://127.0.0.1:{port}")
    err(f"  tables: {tables}")
    err(f"  stop with: my-datasette stop {port}   (or: my-datasette stop all)")


@app.command("list")
def list_cmd() -> None:
    """List running instances (address + tables)."""
    REG_DIR.mkdir(parents=True, exist_ok=True)
    any_alive = False
    for info, data, pid, port in _iter_instances():
        if pid_alive(pid):
            typer.echo(f"  http://127.0.0.1:{port:<5}  {data.get('tables', '')}")
            any_alive = True
        else:
            remove_tmpdir(str(Path(data.get("db", "")).parent))
            info.unlink(missing_ok=True)
    if not any_alive:
        typer.echo("my-datasette: no running instances")


@app.command()
def stop(target: str = typer.Argument(..., help="Port number, or 'all'.")) -> None:
    """Stop one instance (by port) or all of them, cleaning up temp dbs."""
    REG_DIR.mkdir(parents=True, exist_ok=True)
    stopped = False
    for info, data, pid, port in _iter_instances():
        if target != "all" and target != str(port):
            continue
        # Only signal if something is actually serving on the recorded port —
        # avoids killing an unrelated process that recycled this PID.
        if pid_alive(pid) and port_listening(port):
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        remove_tmpdir(str(Path(data.get("db", "")).parent))
        info.unlink(missing_ok=True)
        typer.echo(f"my-datasette: stopped port {port} ({data.get('tables', '')})")
        stopped = True
    if not stopped:
        typer.echo(f"my-datasette: nothing to stop for '{target}'")


def main() -> None:
    """Entry point. Routes bare `my-datasette <files>` to the serve command."""
    from typer.main import get_command

    argv = sys.argv[1:]
    known = {"serve", "list", "stop"}
    # Route bare `my-datasette <files>` (and option-led forms like `-d file`)
    # to serve, while letting subcommands and top-level help reach the group.
    if argv and argv[0] not in known and argv[0] not in ("-h", "--help"):
        argv = ["serve", *argv]
    get_command(app)(args=argv, prog_name="my-datasette")


if __name__ == "__main__":
    main()
