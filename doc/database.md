# Sqawk In-Memory Database Documentation

## Overview

Sqawk implements a lightweight in-memory database engine that supports SQL operations on delimiter-separated data (CSV, TSV, etc.). The database is designed for performance and simplicity, focusing on providing essential SQL functionality for data analysis tasks directly on delimiter-separated files without requiring an external database engine.

## Table of Contents

1. [Data Model](#data-model)
2. [Architecture](#architecture)
3. [File I/O Patterns](#file-io-patterns)
4. [Storage](#storage)
5. [Performance Considerations](#performance-considerations)
6. [Join Implementation](#join-implementation)
7. [Current System Limitations](#current-system-limitations)

## Data Model

### Tables

Tables in Sqawk are in-memory representations of delimiter-separated files. Each table has:

- A unique name (derived from the file's filename or explicitly provided)
- A set of named columns (see [Where Columns Come From](#where-columns-come-from))
- Zero or more rows of data
- Optional metadata including the source file path and delimiter information

Column names are looked up case-insensitively (`Table::column_index`), the
one lookup used by SELECT, INSERT column lists and UPDATE SET.

### Rows and Columns

- **Rows**: Represented as vectors of values with one element per column
- **Columns**: Identified by name, with automatic type inference based on content
- **Schema**: The column names come from one of the sources listed under
  [Where Columns Come From](#where-columns-come-from)
- **Column Types**: A loaded column has no declared type; a column created by
  CREATE TABLE or ALTER TABLE ADD COLUMN records its declared type name and
  that name's SQLite affinity (`Column::decl_type`, `Column::data_type`), but
  never converts a value. Types live **per value**, so a single column may
  hold integers, floats and text
- **NULL**: An empty field reads as NULL. Comparisons follow SQL three-valued
  logic, so a comparison involving NULL is UNKNOWN and its row is filtered out
  rather than raising an error. Sorting and grouping treat NULL as equal to
  NULL, which SQL comparison must not — the two use separate paths deliberately
- **Comparison**: One rule everywhere (`=`, `<`, IN lists and subqueries,
  joins, ORDER BY, MIN/MAX): two values that both read as numbers -- numbers,
  or text spelling a number such as `'007'` or `'1e3'` -- compare as numbers,
  text against text included (`'10' > '9'`); numbers sort before other text;
  other text compares byte by byte, or under an explicit `COLLATE NOCASE` /
  `RTRIM` (`src/vm/collate.rs`). DISTINCT, GROUP BY and the compound
  operators keep text `'1'` and integer `1` apart. See
  [SQL Reference](sql_reference.md#type-coercion) for the exact rules

### Where Columns Come From

A table's columns are defined in exactly one of these ways:

1. **The file's header line** (the default for an input file): the first
   line names the columns and is not data. An empty name becomes `columnN`
   and a repeated one (ignoring case) gets `:1`, `:2`, ..., as sqlite3 names
   them. On `--write` the line is written back as it was read.
2. **`--no-header`**: every line of every input file is data and the
   columns are named `a`, `b`, `c`, ...; writeback emits no header line.
3. **`--tabledef=table:col1,col2,...`**: the names are declared before the
   file loads, and that file's first line is data (as with `--no-header`).
   `--tabledef` takes names only, never types.
4. **`CREATE TABLE t (col TYPE, ...) LOCATION 'path'`**: the declared names
   and types are the schema of the file, as for a Hive external table.
   - When the file exists it is loaded under the declared names. Its first
     line is a header by default: it is skipped as data, must have exactly
     one field per declared column (else an error naming the file and both
     counts), and is written back verbatim -- the declared names do not
     replace its text. With `WITH (HEADER=false)` the first line is data and
     writeback emits no header.
   - When the file does not exist the table starts empty and `--write`
     creates the file, with a header line of the declared names (none under
     `HEADER=false`).
5. **`CREATE TABLE t AS SELECT ...`**: the query's result columns. The
   table has no file and is never written.

`CREATE TABLE t (col TYPE, ...)` without `LOCATION` declares the columns of
a scratch table, which has no file and is never written. Declared types are
recorded (`.schema` shows them) but not enforced: every value keeps its own
type.

### Table Lifecycle

Tables are loaded from delimiter-separated files at startup and can be modified through SQL operations. Sqawk uses a safe, sed-like writeback model:

1. **Default Behavior**: All modifications remain in memory only
2. **Tracking Changes**: The database keeps the set of modified tables
   (`Database::modified`, set by `Database::mark_modified`): INSERT, UPDATE,
   DELETE, ALTER TABLE and TRUNCATE mark a table, CREATE TABLE marks the new
   one unless its `LOCATION` file already exists (so a new `CREATE TABLE ...
   LOCATION` file is written even with no rows, while loading an existing
   one is not a modification), and DROP TABLE removes the mark with the
   table
3. **Write on Exit**: Modified tables are only written back to their source files if:
   - The `--write` (or `-w`) flag is explicitly provided
   - The table was actually modified by one of those statements
   - The table has a file: a scratch table (CREATE TABLE without LOCATION,
     CREATE TABLE ... AS) is skipped. A table read from standard input or
     from several files is an error instead
4. **Safe Execution**: Without the `--write` flag, source files remain untouched regardless of operations performed
5. **Write Only Modified**: Only tables that were changed are written; unmodified tables are not rewritten
6. **Check First**: Every target is checked before any file is written; a
   read-only file, or a directory that cannot take the temp file, fails the
   run with no file written
7. **Format Preservation**: The file's delimiter, layout and compression
   (gzip / zstd) are kept on writeback

### Transactions

`BEGIN` / `COMMIT` (`END`) / `ROLLBACK` are handled in `vm/mod.rs` before
compilation and act on the `Database` directly. The undo state is
copy-on-write: `BEGIN` records only the modified-table set; the first
`get_table_mut` of a table inside the transaction stores a deep copy of it
(rows, source bytes, layout), `remove_table` moves the dropped table into
the undo state, and `add_table` records that the name did not exist.
`ROLLBACK` puts every recorded table back and restores the modified set;
`COMMIT` discards the undo state. A transaction that only reads copies
nothing, and one that changes a table copies it once. A transaction still
open at the end of the run (or REPL session) is rolled back before writeback.
Savepoints are not supported.

`-v` lists every file written.

## Architecture

The in-memory database system consists of these primary components:

### Table Module

The `Table` struct represents an in-memory table with:
- Column metadata
- Row data
- Methods for accessing and manipulating rows
- The source file's layout (`FileLayout`) and, when the run can write it
  back, its bytes (`RawRows`, see Storage)

### SQL Execution: a bytecode VM

SQL is not interpreted against the tables directly. It is compiled to bytecode
and run on a register virtual machine, following SQLite's architecture:

1. **Parse** — `vm::parse::parse_sql` produces an AST (the `sqlparser` crate
   with `SqawkDialect`)
2. **Compile** — `vm::compiler` lowers the AST to a bytecode program
3. **Execute** — `vm::engine` runs that program against table cursors

Modification tracking belongs to `Database`: `vm::execute_vm` applies each
statement's changes and calls `database.mark_modified(name)` for every table
it changed, and `Database::is_modified` / `modified_tables` report the set.
Code that changes a table outside that path must call
`database.mark_modified` itself, or `--write` will not save the table.
`SqlExecutor` is a thin facade over the pipeline: it forwards SQL to
`vm::execute_vm`, and its `save_modified_tables()` writes back the tables in
`Database::modified_tables()` that have a file.

The compiler has one recursive expression compiler, `code_expr` (the analogue
of SQLite's `sqlite3ExprCode`), used from every position an expression can
appear: the SELECT list, WHERE, HAVING, ORDER BY, SET clauses, join conditions,
function arguments and subqueries. Name resolution is carried separately in a
`NameCtx`, which models the visible FROM sources, whether a column lives
behind a cursor or in an already-loaded register, and -- for a subquery -- a
link to the enclosing query's scope. A node supported in one position is
therefore supported in all of them.

### SELECT Pipeline

Every SELECT core runs one pipeline (`src/vm/compiler_select.rs`):

    FROM planner -> WHERE -> [aggregate stage -> HAVING] -> [window stage] -> output stage

- A SELECT without FROM is a FROM plan with zero sources, producing one row,
  so WHERE, ORDER BY, DISTINCT and LIMIT apply to it as to any other query.
- The aggregate stage collects aggregate calls from the SELECT list, HAVING
  and ORDER BY. Without GROUP BY there is always exactly one output row (COUNT
  of no rows is 0, SUM/AVG/MIN/MAX of no rows NULL); with GROUP BY, no input
  rows means no output rows.
- The window stage runs after aggregation, so a window may range over
  grouped rows (`SUM(COUNT(*)) OVER ()`) and over any join. Each finished row
  goes into an ephemeral table with everything the output needs (all FROM
  columns, or the GROUP BY keys and aggregates) plus each window's partition
  keys, order keys and arguments. For each distinct window definition
  (PARTITION BY + ORDER BY) one `WindowCompute` stably sorts the table by its
  keys, walks the partitions and peer groups, and writes each function's
  value -- each with its own state and frame -- into a result column. The
  definitions are computed last-first, so without ORDER BY rows come out in
  the first window's order, as in SQLite. The output stage then reads the
  rows back, with every window call bound to its value like an aggregate, so
  a window call may appear in any expression and in ORDER BY; anywhere else
  (WHERE, GROUP BY, HAVING, an aggregate argument) it is an error.
- The output stage computes the output columns, then ORDER BY (an ordinal, a
  SELECT alias, a projected expression, or else a hidden sort key such as an
  unprojected column or aggregate; a COLLATE on the term is the key's
  collation), DISTINCT, and LIMIT/OFFSET. HAVING and
  sort-key expressions may name SELECT aliases. LIMIT and OFFSET accept any
  expression yielding an integer; a negative LIMIT means no limit.
  For a simple ordered SELECT with a limit from 1 to 64 and no DISTINCT
  or OFFSET, the output sorter retains only the first N rows in stable
  sort order. It still evaluates every input row.
- Compound SELECTs (UNION [ALL], INTERSECT, EXCEPT, in any chain) take their
  header from the leftmost SELECT; ORDER BY (ordinals or leftmost column
  names) and LIMIT/OFFSET apply to the whole compound, and a DISTINCT on one
  arm applies to that arm only. As in SQLite, set operators use keyed
  ephemeral tables (`OpenEphemeral` with p3 = 1, `IdxInsert`, `IdxDelete`,
  `Found`/`NotFound`), and without ORDER BY a UNION, INTERSECT or EXCEPT
  result comes out sorted. INTERSECT ALL / EXCEPT ALL are not supported.

### Subqueries

A subquery (scalar, `EXISTS`, `IN`) is compiled by the same query compiler as
a statement, as a fragment of the enclosing statement's program placed where
the expression is evaluated (`src/vm/compiler_subquery.rs`), as in SQLite. So
every SELECT feature works inside one. Only the destination differs: a scalar
subquery copies its first row's value into a register and stops, EXISTS sets
a flag on its first row and stops, and IN inserts its rows into a keyed
ephemeral table that the left operand probes with `Found`, with SQL's
three-valued result (a NULL member makes a miss NULL; an empty set makes IN
false even for a NULL operand).

- **Name resolution**: the subquery's FROM scope links to the scope of the
  expression containing it. A name is resolved innermost scope first, then
  outward, so the inner table shadows an outer one with the same column and an
  outer table is found by its alias or, unaliased, by its own name even when
  the subquery reads the same table under another alias.
- **Correlation**: a subquery that resolves any name outward -- itself or
  through a subquery nested in it -- is correlated. This is decided during
  name resolution, not by matching qualifier strings. An uncorrelated
  subquery's fragment is guarded by `Once` and runs for the first evaluation
  only; a correlated one reruns on every evaluation, i.e. per outer row.
- **Correlated execution**: a subquery's cursors and hash indexes do not
  depend on the outer row, so they are set up once (`Once` around the
  `OpenRead`s and hash builds). In any loop nest, an inner level's table is
  opened and its hash index built when the nest first reaches that level
  (a `Once` there), so a join whose outer loop has no rows never reads its
  inner tables -- a CTE or derived table there is never computed. (Not in a
  FULL JOIN, nor for a RIGHT JOIN group's inner levels, which can be
  NULL-extended unreached.) An equality between an inner column and an
  outer column -- `WHERE d.k = f.k` -- becomes a hash probe, so a correlated
  `EXISTS`/`IN`/scalar lookup costs one probe per outer row instead of a
  rescan. Aggregate accumulators, sorters and DISTINCT tables are reset at
  the start of every run.
- A subquery's cursors are numbered apart from the statement's, so it never
  disturbs an enclosing scan.

### Statement Execution Model

A script is parsed once, then each statement is compiled and executed on its
own, with its modifications applied before the next statement compiles. Two
consequences follow:

- Each statement produces its own result set, with its own column schema. They
  are not merged.
- A statement observes the database as the previous one left it, which is what
  `CREATE TABLE t; INSERT INTO t ...; SELECT * FROM t` requires.

### Derived Tables and CTEs: the pre-pass

The compiler only opens cursors on named tables. Before a statement compiles,
a pre-pass (`src/vm/prepass.rs`) turns every derived table and CTE reference
into one. It walks the statement with `parse::for_each_child` -- the same
enumeration of queries, FROM items and expressions the parser's limit check
uses (CTE bodies, the statement inside `WITH ... INSERT`, JOIN ON, GROUP BY,
window specs, function arguments, LIMIT, UPDATE SET, ...) -- and for each FROM
item that is:

- a **derived table** `(SELECT ...) d`: walks its query (innermost first),
  compiles it, registers the result as `sqawk_derived_N` and rewrites the
  item to that table with alias `d`;
- a **one-part name of a CTE in scope**: compiles the CTE on its first
  reference (every other reference reuses the table) as `sqawk_cte_N`, and rewrites
  the item to it, aliased as written or else by the CTE's name -- so `c.col`
  resolves and the internal name never appears in output or errors;
- **any other one-part name that a CTE of the statement declares**: rewrites
  it to `main.name`, the loaded table.

A registered derived table or (non-recursive) CTE is a *lazy table*
(`Database::add_lazy_table`): its columns come from the compiled query and
its rows from running that program the first time an `OpenRead` opens it
(`VmEngine::fill_lazy`), as SQLite runs a FROM subquery behind `OP_Once`
where it is first read. Since the FROM planner tests WHERE terms that read
no table before opening any cursor, a CTE read only under a false WHERE --
or only in a CASE branch not taken -- is never run. A recursive CTE is
computed in the pre-pass.

CTE scopes are a stack of WITH lists. A CTE is Pending, InProgress (being
computed: a reference now is `circular reference`) or Done. Its body is
walked with the stack cut back to its own WITH list, so it sees its siblings
and itself but not the scopes around the reference. The WITH is removed from
the query; an unused CTE's body is never walked or run; `WITH ... DML`
becomes the DML statement.

**Guard**: the compiler receives the set of CTE names declared in the
statement (`SqlCompiler::cte_names`). Since the pre-pass rewrote every
reference it reached -- to an internal name or to `main.name` -- a one-part
table name from that set reaching `get_table_name` is a reference the walk
missed, and is the error `internal error: unresolved CTE c` instead of a
silent read of the loaded table of that name.

**Recursive CTEs** run in Rust, as SQLite does: the setup arms run as one
query whose rows seed a queue; recursive arms are compiled once, with their
self-reference rewritten to a registered working table; each row taken from
the queue is output (OFFSET / LIMIT) and becomes the working table's content
for a run of each arm's program, whose rows join the queue (UNION: only rows
not seen before, by the compound row key). The queue is FIFO, or a stable
heap ordered by the CTE body's ORDER BY. A FIFO queue is breadth-first, so
when no arm has DISTINCT or a wildcard, a whole generation is loaded into
the working table at once with a position column, and the children are put
back in queue order by (position, arm): the same rows in the same order, one
run per generation instead of per row.

Everything registered lasts until the statement ends, success or failure.
A derived table or CTE body is computed up front, so one that reads a column
of an enclosing query fails to resolve (`no such column`).

### File Handlers

- `FileHandler` (`file_handler.rs`) resolves `[table_name=]path` operands
  (`parse_table_spec`: the prefix names the table only when it is
  identifier-like; `.gz` / `.zst` is not part of the name), makes one table
  of a repeated `NAME=` or a `NAME=pattern` (`load_files`), records each
  file's canonical absolute path (so the same
  file cannot be loaded twice, and REPL `.cd` does not change what `.save`
  writes), chooses the delimiter (`-F`, else tab for `.tsv`/`.tab`, comma for
  everything else and stdin) and the header policy (the first line is the
  header unless `--no-header`/`--tabledef`; `#` lines are comments only
  under `--comments`), and routes writeback. `load_location` loads the file
  of `CREATE TABLE ... LOCATION` the same way, under the declared columns,
  with the `WITH` options in place of the command-line flags.
- `compress.rs` recognizes gzip and zstd input by its magic bytes and
  decodes it as a stream; writeback encodes in the same format.
- `csv_handler.rs` does all parsing and writing. Every format is read by the
  `csv` crate with one configuration (RFC 4180 quoting, multi-line quoted
  fields, no trimming, ragged rows padded, an unclosed quote is an error,
  empty and repeated header names renamed as above). Untouched rows
  are written back as their source bytes; changed and inserted rows by a
  small RFC 4180 record writer that also quotes fields with leading or
  trailing whitespace.

## File I/O Patterns

### Atomic File Writes

When saving modified tables back to disk (via the `--write` flag), Sqawk uses an atomic write pattern to ensure data integrity:

1. **Write to Temporary File**: Data is first written to a temporary file in the same directory as the target file
2. **Keep Permissions**: The original file's permissions are copied onto the temporary file
3. **Sync to Disk**: The temporary file is explicitly synced (`fsync`) to ensure data is durably stored on the physical device
4. **Atomic Rename**: The temporary file is renamed to the target filename using an atomic rename operation

This pattern provides several safety guarantees:

- **Crash Safety**: If the process crashes during writing, the original file remains intact
- **Disk Full Protection**: If the disk runs out of space, the original file is preserved
- **All-or-Nothing Semantics**: Either the complete new file exists, or the original file is unchanged

The temporary file is created in the same directory as the target file to ensure the rename operation is atomic (same filesystem requirement on POSIX systems). A symlinked path is resolved first, so the link's target is rewritten and the link itself is left in place. The rename replaces the directory entry, so a file with several hard links is split from them: the other links keep the old contents.

Because the rename would replace even a read-only file, `csv_handler::check_writable` runs for every target before anything is written: a file whose mode is read-only, or that cannot be opened for appending, is refused (`cannot write 'x.csv': file is read-only`), and a temp file is created and removed in its directory to prove the rename can happen.

### Delimiter Consistency

Sqawk maintains delimiter consistency between input and output:

- When a file is loaded with a specific delimiter (via `-F` flag or file extension detection), that delimiter is preserved in the table metadata
- When files are written back, the original delimiter format is preserved

This ensures that TSV files remain TSV, colon-separated files remain colon-separated, and so on. The principle of least surprise: output format matches input format unless explicitly overridden.

### Output Modes

Sqawk supports two primary output modes:

1. **Stdout Output**: Query results (SELECT) are written to standard output
   in the `--format` (csv by default, with the `--output-delimiter`
   delimiter, else the `-F` delimiter, else comma; or tsv, json, jsonl,
   markdown, table). This is independent of how a source table was parsed
2. **File Writeback**: Modified tables (via INSERT, UPDATE, DELETE, ALTER TABLE, TRUNCATE) are written back to their source files when `--write` is specified, preserving that file's delimiter

A statement's result rows are printed as the VM produces them (SQLite's
step model: `ResultRow` hands one row to the output sink, `src/output.rs`),
through a 64 KiB buffer flushed at the end of each statement. A result is
never held whole in memory unless the query itself needs it (ORDER BY,
DISTINCT, GROUP BY, window functions), or the format needs column widths
(markdown and table hold one result set). When a statement fails, the rows it
and the statements before it produced have already been printed; the run
still exits 1 and writes nothing back. For file writeback, the atomic write
pattern described above is used.

## Storage

Every table holds its rows in memory as owned values (`Vec<Row>`). Files are
decompressed when they are gzip or zstd and parsed by the `csv` crate -- RFC
4180 quoting, quoted fields spanning lines, no trimming, UTF-8 byte order
mark set aside -- and each
cell's type is inferred with a rule that round-trips (see "Type inference"
below), so an unmodified cell of a changed row keeps its text.

When the run can write a table back (see below), the loaded table also
keeps the file's bytes (`RawRows` in `table.rs`; decompressed, for a
compressed file): the whole file in one buffer plus a start/end offset per
row, parallel to the rows. That costs the file's size plus 16 bytes per row. A row keeps its
offsets while no statement changes it -- an UPDATE that sets every column to
an identical value (same type, same value) counts as no change -- and is
written back as exactly those bytes. INSERT adds rows without source bytes;
DELETE drops a row's offsets with it; ALTER TABLE ADD COLUMN and TRUNCATE
discard the source bytes of every row (every line changes).

The bytes are kept only when the run can write the table back: under
`--write`, and in the REPL (whose `.write` and `.save` can write at any
time). Otherwise, and always for standard input, the file is parsed as it
is read (`csv_handler::read_table_from` over a `Feed` that holds only the
current record's bytes, in 64 KiB chunks) and never held whole
(`ReadOptions::keep_source`, set from `Database::set_keep_source`). Rows,
line numbers and errors are the same either way (a unit test parses
thousands of generated files both ways, one byte per chunk). Such a table
refuses writeback with an internal error rather than writing regenerated
bytes.

Standard input (the `-` operand) is read the same way, streamed from the pipe.
The resulting table has no file path, so `--write` reports it as unwritable
rather than writing anywhere.

### Type inference

- empty field: NULL
- canonical integer (`42`, `-7`, where formatting the number back gives the
  same text): INTEGER
- canonical float (`1.5`, `-0.25`, `2.0`, `1.0e+20`, where printing the real
  the way SQLite's `CAST(x AS TEXT)` does gives the same text): REAL
- anything else, verbatim: TEXT -- including `007`, `1.50`, `1e3`, `-0.0`,
  `0.30000000000000004`, ` 42`, `true`, `NaN`

Text that spells a number still acts as one where a number is needed:
arithmetic, `SUM`/`AVG`, every comparison (against a number or against other
numeric text), and sort order.

### Source layout

Each table records how its file was laid out -- whether it had a header line,
a UTF-8 byte order mark, whether records ended in CRLF, and whether `#` lines
were comments -- and writeback reproduces it. Writeback also keeps the file's
permissions and, for a symlink, rewrites the link's target and leaves the
link in place. When the file's last line had no line ending and a row is
written after it, the file's line ending is inserted first.

The lines between records -- blank lines, and under `--comments` each `#`
comment line -- are kept verbatim, with their own line endings, and anchored
to the data that follows: lines before the header (or, in a headerless file,
before the first row) stay at the top, lines before a row stay with that
row, and lines after the last row stay at the end. So a no-op UPDATE writes
any file back byte for byte. When rows change:

- UPDATE replaces rows in place, so every comment stays where it was.
- DELETE leaves a deleted row's comments where they were: in front of the
  next surviving row, or of the trailing comments. Deleting every row (or
  TRUNCATE) keeps all comments, in order.
- INSERT appends rows after the last row and before the trailing comments.

Without `--comments`, `#` lines are data, not comments.

### Row Identity Across Updates

UPDATE replaces a row in place rather than deleting and re-appending it, so a
table keeps its row order and `--write` does not reorder the user's file.

## Performance Considerations

- **Loading** streams the file (and its decompression) through the parser,
  unless writeback needs the file's bytes
- **Filtering**: WHERE conjuncts are tested at the outermost loop level that
  has all their tables, and conjuncts that read no table before any is
  opened
- **Joins**: an equality with an outer table becomes a hash probe
- **Output** streams row by row (see Output Modes)

Memory: every table is resident for the whole run. A loaded table takes
about four to five times its file's size -- each cell is a 24-byte `Value`,
whose text is stored inline up to 24 bytes (`CompactString`), and each row
a `Vec` of them. The file's bytes are kept as well only under `--write` or
`-i`, for verbatim writeback. A 66 MB, one-million-row, 10-column CSV peaks
at about 285 MB for `SELECT COUNT(*)` and for `SELECT *` (rows stream to
stdout), 595 MB with `ORDER BY` (the sorter holds its copy of every row);
`--write` adds the file's size and its 16 bytes of offsets per row.

## Join Implementation

The database engine supports combining data from multiple tables through SQL-standard join operations.

### Supported Join Types

- **INNER JOIN**: Returns rows when there is a match in both tables
- **LEFT OUTER JOIN**: Returns all rows from the left table, with matched rows from the right (or NULLs)
- **RIGHT OUTER JOIN**: Returns all rows from the right table, with matched rows from the left (or NULLs)
- **FULL OUTER JOIN**: Returns all rows from both tables, with NULLs where no match exists
- **CROSS JOIN**: Returns the Cartesian product of both tables

### Join Syntax

- **ON constraints**: Supported, and the condition is a full expression, not
  just a single comparison: `ON a.id = b.id AND UPPER(a.name) = 'X'`
- **Table aliases**: Supported (`FROM users u JOIN orders o ON u.id = o.user_id`)
- **USING / NATURAL**: Supported; the shared columns are merged into one
  output column (the first non-NULL of the joined columns)
- **Multi-table joins**: Any chain of INNER / LEFT / CROSS joins and comma
  lists. RIGHT JOIN is supported when everything to its left is inner-joined;
  FULL JOIN must be the last join
- **Expressions**: The SELECT list, ON, WHERE, GROUP BY, HAVING and ORDER BY
  of a join accept the same expressions as a single-table query
- **Aggregates over joins**: Supported for every join type, including the
  NULL-extended rows of outer joins

### Technical Implementation

- One FROM planner (`src/vm/compiler_from.rs`) serves every SELECT: each
  source table is a cursor and a loop level, outermost first
- ON conditions are evaluated at their join's level; WHERE conditions after
  outer-join NULL-extension, at the innermost level that has all their tables
- Outer joins keep a per-level match flag; an unmatched row re-runs the inner
  levels once with the inner tables on a NULL row (`NullRow`). RIGHT JOIN is a
  LEFT JOIN with the loop order swapped; FULL JOIN adds a pass over the right
  table for rows that never matched
- An equality between the inner table and the outer tables becomes a hash
  join (`HashInsert` / `HashProbe` / `HashNext`). Keys are normalized so that
  values `=` treats as equal (1, 1.0, '1') share a bucket; NULL keys never
  match; the full join condition is re-checked on every candidate

## Current System Limitations

The database engine has several architectural limitations:

- **No Index Structure**: Tables are scanned in full; the only index is the
  temporary hash index an equi-join builds for its inner table
- **Transactions without savepoints**: BEGIN / COMMIT / ROLLBACK are
  supported (see "Transactions" above); SAVEPOINT, RELEASE and ROLLBACK TO
  are not
- **Schema Flexibility**: Types are inferred per value rather than enforced
- **No Constraints System**: Referential integrity not enforced
- **Whole-dataset residency**: A table must fit in memory

Unsupported SQL of note: correlated derived tables and CTE bodies,
parenthesized joins, and RANGE frames with an offset, GROUPS frames and
FILTER on window functions.
