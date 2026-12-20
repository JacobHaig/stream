# Nested JSON: from_json, field access, explode and to_json

- **Status:** Built on branch `feat/nested-json` (draft PR #44). It waits
  for the owner to accept ADR-0044.
- **Written:** 2026-12-20.
- **Why:** row E3 of the [MVP milestone](2026-12-20-mvp-milestone.md).
  Nested values were JSON text, and `from_json` and `explode` were
  refused. The [direction review](2026-12-17-direction-review.md) asks for
  the same exactness decision as DECIMAL.
- **Decision record:** [ADR-0044](../architecture/2026/2026-12.md#adr-0044--give-arrays-structs-and-maps-value-kinds-of-their-own-with-the-full-type-on-the-column),
  Proposed. It adds value kinds to the stored formats, so the owner must
  accept it.

## Done when

`from_json` with arrays and structs, field access, and `explode` over an
array, with an ADR for the value types (the MVP row). Each form binds, runs
incrementally, and equals a full recompute in a brute-force test.

## 1. What the user writes

```sql
CREATE OR REFRESH STREAMING TABLE orders AS
SELECT id, from_json(raw, 'customer STRUCT<name: STRING, tier: INT>,
                          items ARRAY<STRUCT<sku: STRING, qty: INT, price: DECIMAL(10,2)>>,
                          tags MAP<STRING, STRING>') AS body
FROM STREAM raw_orders;

CREATE OR REFRESH MATERIALIZED VIEW order_lines AS
SELECT id, body.customer.name AS customer, explode(body.items) AS item
FROM orders;

CREATE OR REFRESH MATERIALIZED VIEW sku_totals AS
SELECT item.sku, sum(item.qty * item.price) AS total
FROM order_lines GROUP BY item.sku;
```

| Form | Result |
| --- | --- |
| `from_json(text, 'a INT, b ARRAY<STRING>')` | a STRUCT; NULL for text that is not JSON or is not an object |
| `from_json(text, 'ARRAY<INT>')`, `'MAP<STRING, INT>'`, `'STRUCT<...>'` | that type |
| `x.field`, `t.x.field`, `x.a.b` | the field; NULL when `x` is NULL |
| `x[0]` | the element, counted from 0; NULL out of range |
| `m['key']` | the value of the key; NULL when it is missing |
| `to_json(x)` | JSON text |
| `explode(xs) [AS name]` | one row per element, column `col` by default |
| `explode(m)` | one row per entry, columns `key` and `value` |
| `posexplode(xs)` | columns `pos` (from 0) and `col` |
| `explode_outer`, `posexplode_outer` | as above, and one row of NULLs for a NULL or empty input |

Rules: one generator in each `SELECT`, at the top of a select item, and not
with `GROUP BY` or an aggregate in the same `SELECT` (put it in a subquery
or a table before).

## 2. The value kinds

See ADR-0044 for the encoding, equality, ordering and keys. In short:
`row.KindArray`, `row.KindStruct` and `row.KindMap`, whose payload is a
count and an encoded row, canonical so that `==` is value equality. A struct
value carries its field names, so it can be shown and written as JSON
without its schema. A nested column has its full type as text in
`row.Column.Nested`.

## 3. Reading JSON into a type

`from_json` reads the text with `encoding/json/jsontext`, token by token,
straight into the declared type. Each field is read by its type:

| Type | JSON it reads | Otherwise |
| --- | --- | --- |
| BIGINT | an integer number that fits | NULL |
| DOUBLE | any number | NULL |
| DECIMAL(p, s) | a number or a string of digits, rounded half away from zero to `s` | NULL when it does not fit `p` |
| STRING | a string; any other JSON value as its text | |
| BOOLEAN | `true` or `false` | NULL |
| DATE, TIMESTAMP | a string the matching CAST reads | NULL |
| BINARY | a base64 string | NULL |
| STRUCT | an object; missing fields are NULL, extra fields are dropped | NULL |
| ARRAY | an array | NULL |
| MAP<STRING, T> | an object; for a repeated key the last value wins | NULL |

Field names match exactly (case-sensitive). Text that is not valid JSON
gives NULL for the whole value.

## 4. Incremental behaviour

Field access, subscripts, `from_json` and `to_json` are scalar functions
of one row. `explode` is a flat map: each output row has the weight of its
input row, so an update of the input row (a retraction and an insertion)
retracts all of its old output rows and inserts the new ones. It keeps no
state. Equal output rows add their weights, as in any Z-set.

## 5. What does not change

- Sources read nested JSON as text, as before. Schema inference does not
  make nested columns.
- The state version stays 3 and no file format version changes: no older
  state or file can hold the new kinds, and an older binary refuses them
  with a format error (the ADR-0026 rule).

## 6. Tests

- `plan/nested_test.go`: random JSON documents, with inserts, updates
  and deletes over 15 seeds of 10 steps. After each step every view
  (`from_json`, `explode`, `posexplode_outer`, `explode` of a map, an
  aggregate, a group by a struct, `DISTINCT`) equals a full recompute.
- `internal/sql/bind/nested_test.go`: the schemas of the new forms, and
  errors that name the file, the line and the column.
- `row/nested_test.go`: the encoding, the order, the accessors and the
  type parser. The `FromEncoding` fuzz seeds include nested values.
- `internal/cli/nested_test.go`: `stream run`, `stream show` and
  `stream validate` end to end, with an update, a delete and a full
  refresh.
- `examples/sql-nested-json`: a runnable example with its test.

## 7. Left for later

- The Delta copy maps the nested kinds (ADR-0044 says how). Until then it
  must refuse a nested column.
- Nested types in a `CREATE TABLE` column list, in contracts and in `CAST`.
- `array`, `struct`, `named_struct`, `map`, `size`, `element_at`,
  `array_contains`, `LATERAL VIEW`, `inline`, `schema_of_json`.
- Map keys of kinds other than STRING.
