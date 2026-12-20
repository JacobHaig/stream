# Exact numbers: no integer wrap, and a real DECIMAL

- **Status:** Done. The core landed with PR #14; the follow-on work of §9
  landed on branch `feat/decimal-followups` (PR #22).
- **Written:** 2026-12-19.
- **Why:** release blockers 1 and 2 of the
  [direction review](2026-12-17-direction-review.md). Until they are
  closed, nobody should run money totals through stream.
- **Decision record:** [ADR-0026](../architecture/2026/2026-12.md#adr-0026--store-decimal-as-an-exact-128-bit-scaled-integer-with-its-type-on-the-column),
  Proposed. It changes the stored formats, so the owner must accept it.

## 1. Where things stood

| Problem | State on `main` before this work |
| --- | --- |
| SUM and AVG over DOUBLE go wrong after an update or delete (blocker 1) | **Fixed** by the exact sums (`5534936`, `6732f48`). A group keeps the exact total of its values and rounds once, when it is read. The property test draws tenths, 1e16, 1e308, subnormals, infinities and NaN. An engine test covers updates, a restart and a late record. |
| A BIGINT `sum` wraps | **Fixed** by the same work: a sum that BIGINT cannot hold fails the epoch and names the group. |
| BIGINT `+`, `-`, `*` wrap (9e18 + 9e18 gave -446744073709551616) | **Open.** Fixed by step 1 below. |
| `DECIMAL(10, 2)` is a float | **Open.** Steps 2 to 5 below. |
| Bare `FLOAT` is read as DOUBLE | **Open.** Step 6. |

The review's reproduction now has an end-to-end test that runs
`stream run` and `stream show` (`internal/cli/exactnumbers_test.go`).

### Why not recompute the changed groups over DOUBLE?

Feldera keeps exact running values for integers and decimals, and
recomputes the changed groups for DOUBLE, because a running float total
cannot take a value out again. stream already solves the same problem a
cheaper way: the exact float sum (`internal/dataflow/exactsum.go`) holds
the mathematical total of the group's values, so the result depends only
on the rows in the group, which is exactly what a recompute gives. It
needs no group contents kept in state, and it costs one 128-bit addition
per row in the common case. So this work does not add a recompute path.
VAR and STDDEV came later (§9) and use the same exact sums, of the values
and of their squares, not running floats.

## 2. Integer overflow is an error

BIGINT `+`, `-`, `*`, unary minus, `abs` and `round(x, -n)` that leave
the range of an int64 stop the run. The error names the expression and
its operands, and wraps `dataflow.ErrOverflow`, which the engine does not
retry: the rows are the cause.

Why an error and not NULL, as for a failed cast or a division by zero?
A NULL is dropped by every aggregate, so it would make a total silently
wrong, which is what this work is for. Spark's ANSI mode (the default in
Spark 4 and Databricks SQL) and Feldera raise an error too.

A row function has no error result, so it raises the error with
`dataflow.Raise`. The graph, its parallel parts and the partition
executor turn that back into the error, without a stack. Constant folding
leaves an expression that overflows unfolded, so it fails when it runs and
not when the query is compiled.

## 3. DECIMAL: the representation

A decimal is an integer `unscaled` and a scale `s`: the number is
`unscaled × 10^-s`. Its type is `DECIMAL(p, s)`, with precision `p` from 1
to 38 and `0 <= s <= p`. A value of the type has `|unscaled| < 10^p`.

- **In memory (row.Value).** A new kind, `KindDecimal = 8`. `unscaled` is
  a 128-bit two's-complement number: 10^38 is below 2^127, so 38 digits
  always fit. The low 64 bits go in the word that holds an Int, and the
  scale in a new byte field, which takes room the struct already pads, so
  a Value stays 32 bytes. When `unscaled` fits an int64, which is every
  amount below 92 quadrillion cents, that is all; otherwise the high 64
  bits go in the string field as 8 bytes. A Value is still comparable and
  `==` still means the same element: two decimals are equal when the
  number and the scale are. A column holds one type, so its values share
  a scale and equal numbers are equal values.
- **Precision is on the column, not the value.** `row.Column` gets
  `Precision` and `Scale`, written in a table's schema as
  `"precision"` and `"scale"`, and only for a decimal column. A schema
  prints a decimal column as `decimal(10,2)`.
- **Arithmetic** is in a new package `internal/decimal`: 128-bit add,
  subtract, multiply, divide with rounding, rescale, compare, parse and
  format. Rounding is half away from zero (Spark's HALF_UP) everywhere.

## 4. DECIMAL: the stored forms

| Where | Form |
| --- | --- |
| Encoded row (state, keys, checkpoints) | Kind tag 8, then the payload: one byte of scale and the unscaled number as big-endian two's complement in the fewest bytes (1 to 16). Equal values give equal bytes. |
| Table data files (rowblock, version 2) | A new kind 8 in the column section. Its payload is the same bytes as in an encoded row, written like a string column: per value a length and the bytes, or a dictionary when that is smaller. An older binary meets kind 8 and refuses the file with `rowblock: bad format: kind 8`; it never misreads it. The file version stays 2: files without decimals are as before. |
| Table schema (log) | `{"type":"decimal","precision":10,"scale":2}`. |
| Aggregate state | A SUM or AVG over decimals keeps an exact sum: three `IntegerSum`s, of the high 64 bits and of the two 32-bit halves of the low 64 bits of each unscaled value. Each is exact for up to 2^63 rows, so the total is exact however large it gets on the way, and taking a value out undoes adding it. It is read once, with `math/big`, and checked against the result type. The state version of aggregates (`dataflow.ExactSums`) does not change: no older state can hold a decimal. |
| JSON (API, `stream show --json`, JSON output) | A JSON **string** with the exact digits, `"12.50"`, like timestamps and bytes. A JSON number would be read as a float by JavaScript and by most JSON libraries, so the dashboard would show 12.5, or round 38 digits. |
| Text (`stream show`, the dashboard) | The exact digits with the scale: `12.50`, `-0.05`, `100`. |
| CSV output | The same text. |
| Aggregate state of VAR and STDDEV (§9) | The count, the exact sum as for SUM, and the exact sum of squares: a `SquareSum` of eight 32-bit parts for integers and decimals, a `FloatSum` for floats. A sum of squares of floats reaches from 2^-2148 to 2^2048, so the saved form of a `FloatSum` now allows exponents to ±8192 and 1,024 bytes of digits. The state version does not change: no older state holds a VAR or a sum of squares. |
| Delta copy (§9) | Delta `decimal(p,s)`; Parquet `DECIMAL` on `INT32` (p ≤ 9), `INT64` (p ≤ 18) or a `FIXED_LEN_BYTE_ARRAY` of the fewest bytes for p digits, as Spark writes it. |

Reading: a JSON or CSV source does not infer decimals; a number is BIGINT
or DOUBLE as before. A decimal comes from `CAST`, from a declared column
(`CREATE STREAMING TABLE t (amount DECIMAL(10, 2)) AS ...`, which is a
CAST of each column), from a decimal literal, or from a schema hint of a
file source (§9), which reads the column from the digits in the file. `CAST` of a string reads
its digits exactly, so `CAST(amount_text AS DECIMAL(10,2))` loses nothing.
`CAST` of a DOUBLE rounds the double's exact binary value to the scale,
so `CAST(0.1 AS DECIMAL(10,2))` is `0.10`.

Delta (§9): the Delta copy prototype (`internal/proto/deltamirror`) maps a
decimal column to Delta's `decimal(p,s)` and Parquet's `DECIMAL` logical
type in Spark's layout: `INT32` for `p <= 9`, `INT64` for `p <= 18`, and a
`FIXED_LEN_BYTE_ARRAY` of the fewest bytes that hold `p` digits above
that. The Delta source reads `decimal(p,s)` into `KindDecimal` from any of
those, and from `BYTE_ARRAY`.

## 5. DECIMAL: the type rules

They follow Spark, so a ported pipeline gets the same types. `p1, s1` and
`p2, s2` are the operands' types. A result whose precision would pass 38
is cut to 38 and its scale reduced, but never below `min(s, 6)` (Spark's
`allowPrecisionLoss`).

| Expression | Result type |
| --- | --- |
| literal `1.50` | `DECIMAL(3, 2)`: the digits as written. `1.5e0` is DOUBLE. |
| BIGINT in decimal arithmetic | `DECIMAL(19, 0)` |
| `a + b`, `a - b` | `s = max(s1, s2)`, `p = s + max(p1 - s1, p2 - s2) + 1` |
| `a * b` | `s = s1 + s2`, `p = p1 + p2 + 1` |
| `a / b` | `s = max(6, s1 + p2 + 1)`, `p = p1 - s1 + s2 + s` |
| `a % b` | `s = max(s1, s2)`, `p = min(p1 - s1, p2 - s2) + s` |
| decimal with DOUBLE | DOUBLE |
| `-a`, `abs(a)` | the type of `a` |
| `round(a, d)` | `DECIMAL(p1 - s1 + d' + 1, d')` with `d' = min(max(d, 0), s1)` |
| `SUM(a)` | `DECIMAL(min(38, p1 + 10), s1)` |
| `AVG(a)` | `DECIMAL(min(38, p1 + 4), min(38, s1 + 4))` |
| `MIN`, `MAX` | the type of `a` |
| `CASE`, `COALESCE`, `IF`, `GREATEST`, `LEAST`, `UNION` | the smallest decimal that holds both: `s = max(s1, s2)`, `p = s + max(p1 - s1, p2 - s2)`; BIGINT counts as `DECIMAL(19, 0)`; with a DOUBLE, DOUBLE |
| comparison | exact, across scales and with BIGINT; with a DOUBLE, exact against the double's binary value |

Every result is checked against its type. A value that does not fit its
precision is an overflow, an error like the BIGINT one: never a wrap and
never NULL. Division by zero gives NULL, as for the other numbers.

## 6. Bare FLOAT is refused

Spark's FLOAT is 4 bytes, and stream reads it as an 8-byte DOUBLE, so a
ported pipeline would silently compute with more precision than the
original. `FLOAT` and `REAL` in SQL are refused with a hint to write
`DOUBLE`. The kind name `float` in a schema or an error message is not
affected.

## 7. Data stored before this change

- **Tables** whose column was declared DECIMAL hold DOUBLE values and a
  `float` column. The new plan makes the column `decimal(p,s)`, which is a
  change of type. A materialized view is recomputed, as for any changed
  definition. A streaming table refuses the change with the existing
  schema-change error, which asks for a full refresh. Nothing is misread.
- **State** of an operator whose input type changed is refused by the
  existing plan fingerprint check, and the table is recomputed.
- **Checkpoints and rows without decimals** are unchanged: their bytes are
  the same as before.

## 8. Steps

Each is a commit that builds and passes.

1. Integer overflow is an error. **Done.**
2. `internal/decimal`: 128-bit arithmetic, with property tests against
   `math/big`. **Done.**
3. `row`: `KindDecimal`, the Value form, the row encoding, text and JSON,
   Compare, `Column.Precision` and `Scale`, schema changes. **Done.**
4. Table files: the rowblock decimal payload. Readers of JSON and CSV
   leave numbers as they are. **Done.**
5. `plan` and the SQL binder: types, CAST, arithmetic, comparison,
   functions, SUM, AVG, MIN, MAX, literals. **Done**, with
   `Expr.CastDecimal` in the Go API.
6. Refuse bare FLOAT. **Done.**
7. README and the docs that list types. **Done.**

## 9. Follow-on work (done)

This was the list of what remained after PR #14. All of it is done on
`feat/decimal-followups` (PR #22).

- **Delta.** **Done.** `source/delta` reads `decimal(p,s)` columns into
  `KindDecimal`, from `INT32`, `INT64`, `FIXED_LEN_BYTE_ARRAY` and
  `BYTE_ARRAY`, and from partition values. A file written before Delta's
  type widening made the column wider is rescaled exactly; a file whose
  type has a larger scale or more whole digits than the column is refused.
  The Delta copy prototype writes decimals in Spark's layout (§4). Tests:
  golden files written by pyarrow in both layouts, a round trip through
  the Delta copy, and one test per stored type.
- **Exact reading of JSON and CSV.** **Done.** A file source takes schema
  hints, as Spark's `schemaHints` option does:
  `read_files(..., schemaHints => 'amount DECIMAL(38, 10)')`, or
  `stream.SchemaHints` in Go. A hinted DECIMAL column is read from the
  text as written: a JSON number, a JSON string (which is how stream's own
  JSON writes a decimal) or a CSV cell, rounded half away from zero to the
  scale. A value with more digits than the precision allows is a bad
  record, as other type conflicts are. A table that declares a DECIMAL
  column and selects it unchanged from `read_files` (`SELECT *` or
  `SELECT amount`, with no grouping) gets the hint without asking; a column
  the query computes or renames does not, because its input may be of
  another type. Tests: 38-digit values and values past 15 significant
  digits, through JSON and CSV, end to end with `stream run`.
- **VAR and STDDEV.** **Done.** `var_pop`, `var_samp` (`variance`),
  `stddev_pop` and `stddev_samp` (`stddev`, `std`). The result is a DOUBLE
  for every argument type, as in Spark. A group keeps its count, the exact
  sum of its values and the exact sum of their squares: of integers and
  decimals in a `dataflow.SquareSum` (eight 32-bit parts, each an
  `IntegerSum`), of floats in a `FloatSum` that adds squares exactly. The
  result is the exact fraction `(n Σx² − (Σx)²) / (n²)` or
  `/ (n (n − 1))`, rounded once; the standard deviation is its square root
  to 256 bits, then rounded. A sample of fewer than two values is NULL, a
  NaN or an infinity among the values gives NaN. Tests: the reference
  property test with retractions over many epochs, and an AUTO CDC update
  end to end against a full refresh.
- **Replay oracle.** **Done**, without touching the existing golden
  files. A new size, `small-money`, gives each view an exact price, read
  as `DECIMAL(10, 2)` through a schema hint, and adds the gold view
  `revenue_per_page` (count, sum and mean of the prices). It has its own
  small golden file, `bench/replay/testdata/small-money.golden.json`. The
  other sizes write and check the same bytes as before.

What is still open: the Delta copy is a prototype and not yet wired into
the engine (G2), so the decimal mapping is ready for it but not yet used
by a running pipeline.
