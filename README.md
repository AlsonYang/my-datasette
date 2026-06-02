# my-datasette

Ad-hoc [datasette](https://datasette.io/) viewer for data files. Point it at a
`parquet` / `csv` / `tsv` / `json` / `ndjson` file and it converts the file into
a throwaway SQLite database (in a temp dir) with [DuckDB](https://duckdb.org/),
then serves it with datasette. Nothing is written into your project.

This is the Python + Typer port of the original `my-datasette` bash script; both
share the same behavior and the same on-disk instance registry, so they are
interchangeable (one can `list`/`stop` instances launched by the other).

## Install

```bash
uv tool install --from /Users/jyang2/Desktop/personal/projects/my-datasette my-datasette
# or, for development:
uv run my-datasette --help
```

## Usage

```bash
my-datasette data.parquet                 # serve in foreground; Ctrl-C quits & cleans up
my-datasette -o data.parquet              # also open a browser
my-datasette -d data.parquet              # detach: print the URL and return to the shell
my-datasette -d a.parquet b.csv           # several files -> several tables in one db
my-datasette list                         # show running instances (address + tables)
my-datasette stop 8001                    # stop one instance and delete its temp db
my-datasette stop all                     # stop every instance
```

Behavior notes:

- **Foreground by default**; `-d/--detach` backgrounds it so you can run several
  at once. Detached instances must be stopped with `my-datasette stop` (Ctrl-C
  no longer applies).
- If a port is taken, the next free one (from 8001 upward) is used.
- Nested `STRUCT`/`LIST`/`MAP` columns are auto-cast to JSON text so they render
  readably in datasette.
- Non-tabular JSON (e.g. a single object keyed by id) is refused with a clear
  message instead of a cryptic error — flatten it to NDJSON / an array of
  records first.

## Develop

```bash
uv sync
uv run pytest        # regression suite for the conversion + registry logic
```

## Requirements

`duckdb`, `datasette`, and `typer` are declared dependencies, so
`uv tool install` brings everything. `lsof`-free port selection is done with
plain sockets.
