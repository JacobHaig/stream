# Nested SQL after E3

Written 2026-12-21. This extends [nested JSON](2026-12-20-nested-json.md)
under [ADR-0044](../architecture/2026/2026-12.md#adr-0044--give-arrays-structs-and-maps-value-kinds-of-their-own-with-the-full-type-on-the-column).
The stored types and formats stay the same.

```sql
CREATE OR REFRESH STREAMING TABLE orders (
  body STRUCT<items: ARRAY<STRUCT<sku: STRING, qty: INT>>>,
  CONSTRAINT has_items EXPECT (size(body.items) > 0)
) CONTRACT (body STRUCT<items: ARRAY<STRUCT<sku: STRING, qty: INT>>>)
AS SELECT raw AS body FROM STREAM raw_orders;

CREATE OR REFRESH MATERIALIZED VIEW lines AS
SELECT item.sku AS sku, item.qty AS qty
FROM orders LATERAL VIEW OUTER explode(body.items) lines AS item;
```

## Choices and limits

- [Spark collection functions](https://spark.apache.org/docs/latest/sql-ref-functions-builtin.html)
  count NULL elements in `size`. NULL input gives NULL, with no legacy
  size-of-NULL setting. `element_at(xs, 1)` is the first element and
  `element_at(xs, -1)` the last. Zero raises an error. We choose Spark's
  ANSI-off result of NULL out of range. Brackets still start at zero.
  A missing map key gives NULL.
- `array(...)` and the values in `map(key, value, ...)` use the planner's
  common type and widening rules. Nested arguments must have identical
  types apart from NULL. Empty collections and untyped NULL-only parts
  use STRING because the stored types have no VOID. Map keys are distinct
  non-NULL strings. We raise an error for a duplicate key and keep the
  existing sorted key order. `named_struct(name, value, ...)` takes unique
  nonempty constant string names and keeps their order.
- A declared column casts its input. Contracts and REQUIRES compare the
  full nested type. Expectations can read fields and collection elements.
  Casts between like shapes convert elements and map values, and match
  equal-length struct fields by position. Leaf conversions follow the
  existing scalar CAST rules. For interoperability here we use JSON in
  both directions, an extension to Spark CAST. STRING to a nested type
  follows `from_json` (invalid text gives NULL), and a nested value to
  STRING follows `to_json` (including quoted decimals), unlike Spark's
  display text. No implicit conversion between different collection kinds.
- [LATERAL VIEW](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-lateral-view.html)
  adds one existing generator stage per clause before WHERE and grouping.
  OUTER preserves a NULL or empty input with NULL generated columns.
  The table alias qualifies only those columns. A single bare alias names
  the generated column. Chained views can use earlier outputs. Supported
  generators are explode, posexplode and their outer forms.

## Evidence

- `plan/nested_functions_test.go` checks lookups, size, widening, errors,
  constructor composition and recursive casts.
- `internal/sql/bind/nested_test.go` checks schemas, field expectations,
  contract mismatches and lateral aliases. `TestLateralMatchesRecompute`
  integrates 60 steps of random inserts, updates and deletes and compares
  direct explode, lateral array and map expansion and OUTER with an
  independent whole-input expansion after every step. The parser tests
  round-trip the clauses.
- `engine.TestACIDCrashMatrix/nested` stores a struct with an array and
  map, checks a field expectation and groups by the struct. It compares
  recovery and the next epoch with a clean run after crashes at each write.
