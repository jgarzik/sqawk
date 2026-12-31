# Testing Sqawk

Run these commands from the workspace root. The workspace includes `tsq`,
an unpublished developer tool. Build both binaries together so the runner
can find `sqawk` next to it. Use `--sqawk PATH` or `SQAWK` to compare a
different build.

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
RUST_TEST_THREADS=1 cargo test --locked --workspace
cargo build --locked --release --workspace
```

Run a subset with `cargo test --test mod join`. For line coverage, install
`cargo-llvm-cov` and the `llvm-tools-preview` Rust component. Linux CI runs
the debug tests under coverage.

```sh
RUST_TEST_THREADS=1 cargo llvm-cov --locked --workspace --summary-only
```

## Reproduce a SQL difference

```sh
target/release/tsq diff --seed 1 --queries 20000 --keep-going --shrink
target/release/tsq corpus tsq/corpus/*.sql
```

The oracle loads the same values into bundled SQLite 3.45 and compares
rendered results. An empty field can mean either NULL or empty text.
Use `IS NULL` or `TYPEOF` in a focused test to distinguish them. Check the
[documented differences](sql-reference.md#differences-from-sqlite) before
classifying a mismatch.

Use the reported seed and `--only N --print` to replay case N. Keep the
same generator options. With `--shrink --out DIR`, inspect the reduced SQL,
input tables, outputs and replay command under `DIR`.

## Exercise files and the command line

```sh
target/release/tsq gen --seed 42 --rows 1000 --output-dir sample
target/release/sqawk -s 'SELECT count(*) FROM customers' sample/data/customers.csv
target/release/tsq wb --seed 1 --iterations 2000
target/release/tsq cli --seed 1 --iterations 2000
```

`wb` compares saved files against SQLite's final rows and checks that
untouched rows retain their original bytes. On Unix it also interrupts
writes. `cli` exercises flags, invalid input, closed pipes and piped REPL
sessions. Both accept `--only N` for replay.

## Compare performance

```sh
target/release/tsq stress --list
target/release/tsq stress --seed 1 --rows 1000000 --repeat 3 --json base.json
target/release/tsq stress --seed 1 --rows 1000000 --repeat 3 \
  --baseline base.json --tolerance 15
```

Run the first measurement before changing the binary. Repeat on the same
host with the same seed, row count and workloads. The runner reports the
best wall time and, on Linux, the lowest peak resident memory. A regression
above the tolerance and noise floor returns exit status 1.
