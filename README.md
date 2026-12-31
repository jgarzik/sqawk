# Sqawk

[![Crates.io](https://img.shields.io/crates/v/sqawk.svg)](https://crates.io/crates/sqawk)

Run SQL on CSV, TSV and other delimited files from the command line. Join
files, group rows, compute window functions or edit data in memory. Sqawk
uses its own SQL engine with SQLite-like semantics. The input tables must
fit in memory.

## Quick start

Install with Rust 1.95 or newer and query a stream.

```sh
cargo install --locked sqawk
printf 'team,points\nred,4\nblue,2\nred,3\n' |
  sqawk -s 'SELECT team, sum(points) AS score FROM stdin GROUP BY team' -
```

```csv
team,score
blue,2
red,7
```

Use a file name as the table name or assign one with `name=path`. Sqawk
recognizes gzip and zstd input. Use `-i` for an interactive session.

```sh
sqawk --format jsonl -s 'SELECT * FROM sales LIMIT 10' sales=orders.csv.gz
sqawk -i customers.csv orders.tsv
```

Batch edits stay in memory unless you pass `--write`. In the interactive
shell, use `.save` to save explicitly or `.write on` to enable automatic
saves. Sqawk replaces each file atomically. A write to several files can
partially succeed.

## Development

```sh
cargo build --locked --workspace
cargo run --locked -- -s 'SELECT 6 * 7 AS answer'
cargo test --locked --workspace
```

- [User guide](doc/user-guide.md) covers installation, files and the CLI.
- [SQL reference](doc/sql-reference.md) explains syntax and SQLite differences.
- [Database design](doc/database.md) describes execution and storage.
- [Testing](doc/testing.md) covers differential tests, fuzzing and benchmarks.

Sqawk and contributions to it use the [MIT license](LICENSE).
