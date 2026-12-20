# Editor: open the SQL people write

The editor's reader (`internal/editor/load.go`) draws only the SQL shapes
that the editor writes itself. On 19 December it refused 28 of the 37
SQL files and SQL blocks in the repo. These include two of the three
pipelines in `examples/sql-many-pipelines`. This plan lists each construct
that it could not draw, and what the editor does with it now.

## Inventory

We ran `FromSQL` over every `.sql` file in the repo (`examples/`,
`testdata/`, `cmd/stream/testdata/`, `internal/scenario/`) and over every
```` ```sql ```` block in the Markdown files that parses.

| Construct | Where | Before |
|---|---|---|
| `CONSTRAINT … EXPECT (…) [ON VIOLATION DROP ROW \| QUARANTINE \| FAIL UPDATE]` in the table's brackets | `sql-many-pipelines` ingest, `sql-medallion` and `sql-many-files` silver, `guarantees`, README, `testdata/medallion`, scenarios | refused: "declarations the canvas cannot preserve" |
| `CONSTRAINT … GATE (…)` table rules | `guarantees`, README | refused, as above |
| `CONTRACT (…)`, `TBLPROPERTIES (…)`, and in the grammar `PARTITIONED BY`, `CLUSTER BY` and column definitions | `guarantees`, `contracts` README, README | refused, as above |
| A join without the `left_rows` and `right_rows` aliases: `FROM orders JOIN customers ON customer_id = id` | `sql-many-pipelines` reports, `sql-medallion` gold, `testdata/medallion` gold, `cmd/stream` testdata | refused: "unsupported FROM or alias" |
| A table of another pipeline or another file, read by its name: `FROM orders`, `STREAM(orders_raw)` | reports, `run-serve` reports, `sql-many-files` gold | refused: "choose a table location from the catalog" |
| `CREATE STREAMING TABLE t;` with no query, and `CREATE FLOW … AS AUTO CDC INTO …` | ingest, `sql-medallion` customers, `testdata` users | refused: "has no query", or the statement itself |
| `read_files` options other than `format` and `maxFilesPerEpoch` (`schemaEvolutionMode`, `ingestMode`, …) | `internal/scenario` bronze, README | refused: "read_files option …" |
| Grammar the examples do not use: `HAVING`, `WITH`, `UNION`, `ORDER BY`, `LIMIT`, `GROUP BY ALL`, group keys that are not first, an alias on a single source, `schema.table` names, `USING`, `SEMI`, `ANTI` and `CROSS` joins, `PRIVATE` tables, `INSERT INTO` flows, `{{name}}` outside a string | none | refused |

## What the editor does now

- **Expectations and table rules.** An output step has an *Expectations*
  field that holds what is between the brackets, as written:
  expectations, `GATE` rules and column definitions. The canvas shows a
  badge with the number of rules, and the step's settings list each rule
  with what it does to a failing row. The rules can be changed in the field.
- **Table options.** An output step has a *Table options* field that holds
  `CONTRACT`, `TBLPROPERTIES`, `PARTITIONED BY` and `CLUSTER BY`, as
  written. If a `COMMENT` comes between two of these clauses, the editor
  cannot keep both, so the statement becomes a SQL statement step (below).
- **Joins of any form.** A join step has two alias fields (empty means no
  alias, as in `orders JOIN customers`) and a *Matching columns* field for
  `USING (…)`. It also has the join types `semi`, `anti` and `cross`. A
  chain `a JOIN b ON … JOIN c ON …` is drawn as two join steps, and it is
  written back without brackets, so the qualifiers keep their meaning. The
  planner still refuses `USING` and `CROSS JOIN`, and validation shows its
  message. A side with no alias is named by the table it reads, both in
  validation and in the browser's column lists. A join saved before this
  change has no alias fields, and still names its inputs `left_rows` and
  `right_rows`.
- **Tables read by name.** A *Read table* step accepts the name of a table
  that another pipeline of the project writes, or that a SQL statement
  step of this pipeline writes. The server gives validation the tables of
  the other running pipelines, as the SQL project loader does, so
  `reports` validates against `ingest`.
- **More `read_files` options.** *Read files* has an *Other options*
  field for the named arguments it has no own field for.
- **Fallback, a SQL step.** A query the canvas cannot draw becomes a *SQL
  query* step that holds the query as written and feeds the output. A
  statement it cannot draw (a flow, a table with no query, a `PRIVATE`
  table, a statement with a `{{name}}` reference outside a string) becomes
  a *SQL statement* step. Both are edited as text. A subquery inside a
  drawn query becomes a SQL query step of its own.
- **Still refused.** A file that does not parse (and that a `{{name}}`
  reference does not explain), two outputs with the same name, and the
  existing reasons of the project (several files, a Go pipeline, another
  file name). In those cases the round trip cannot hold.

## The round trip

The test `TestExamplesRoundTrip` loads every example SQL file, saves it
without a change and checks that the bytes are the same. It then writes
the SQL that the document alone gives (with no original text to keep),
compiles the project with that file in its place, and compares the
fingerprint of every table with the fingerprints of the original project.

## Known limits

- A SQL step names the tables it reads in its text. The canvas does not
  draw a line from those tables, and the preview of a SQL step can show
  only tables it does not need to build first.
- A *Read table* step by name counts as a table that can take rows back.
  A streaming table that reads another pipeline's streaming table by name
  is still drawn, but validation asks for a materialized view.
- A `{{name}}` reference outside a string is kept in a SQL statement step.
  Validation does not fill in the parameter, so it reports the braces.

## The SQL people port first (2026-12-20)

The binder now takes four more forms ([ADR-0043](../architecture/2026/2026-12.md#adr-0043--bind-temporary-views-in-and-exists-subqueries-row_number--1-and-window-as-rewrites-onto-the-operators-we-have-with-one-new-top-one-operator)).
The editor opens each of them, with the steps it has:

- `CREATE TEMPORARY VIEW` is a *SQL statement* step. A query reads the
  view by name, as it reads a table of a SQL statement step.
- A query with `IN (SELECT ...)` or `EXISTS` in WHERE, with `QUALIFY`, or
  with a window function in its select list is a *SQL query* step. A
  subquery that numbers rows with `row_number()` stays in one SQL query
  step with the query around it, because the number binds only with the
  filter `rn = 1` of that query.
- `GROUP BY window(ts, '1 hour')` with `window.start` in the select list
  is a *SQL query* step, because the select list does not repeat the
  group key.

The test `TestThePortedSQLOpens` opens a file with every form, validates
it, and checks that the document alone writes the same plans.
