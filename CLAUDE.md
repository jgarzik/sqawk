# Working on Sqawk

Start with the [build commands](README.md#development), [engine
design](doc/database.md) and [testing guide](doc/testing.md).

- Preserve complete stdout, row order and exit status in regression tests.
  Use the helpers in `tests/golden/` for exact comparisons and put defect
  reproductions in `tests/defects/`. Reproduce the failure before fixing it.
- Route diagnostics through `diag!` and REPL output through `outln!` so
  closed streams cannot panic. Keep each error on one line.
- Mark modified tables through `Database::mark_modified`. Verify unchanged
  rows, transaction rollback and read-only targets for writeback changes.
- Document intentional SQLite differences in the
  [SQL reference](doc/sql-reference.md#differences-from-sqlite) before
  changing the differential tester's rules in `tsq/src/diff/allow.rs`.
- Run `cargo fmt --all --check`, workspace tests and Clippy with warnings
  denied. Keep the bundled SQLite flags in `.cargo/config.toml` active by
  running Cargo from the workspace root.
