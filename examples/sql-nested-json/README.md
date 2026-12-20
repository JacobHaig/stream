# sql-nested-json

Nested JSON in SQL (ADR-0044): read JSON text into nested values with
`from_json`, read their fields, and turn a list into rows with `explode`.
The program runs two batches, the second with a changed order, then a
full refresh, and prints the views after each.

```sh
go run ./examples/sql-nested-json              # from the repo root
go run .                                       # from this folder
go run ./examples/sql-nested-json -keep        # keep that folder and say where it is
go run ./examples/sql-nested-json -dir ./demo  # choose the folder (new or empty)
```

## What it shows

```sql
SELECT id,
       from_json(body, 'customer STRING, items ARRAY<STRUCT<sku: STRING, qty: INT>>') AS doc
FROM orders;

SELECT id, doc.customer AS customer, explode(doc.items) AS item FROM parsed;

SELECT item.sku AS sku, sum(item.qty) AS qty, count(*) AS lines
FROM items GROUP BY item.sku;
```

- **from_json.** The schema is a SQL type list. The result is a struct
  value with a field for each name. Text that is not JSON (order 3 in the
  first batch) gives NULL, so that order has no item rows.
- **Field access.** `doc.customer` and `item.sku` read one field of a
  struct. `doc.items[0]` reads the first item of a list, and
  `m['key']` reads one entry of a map.
- **explode.** One row for each item of the list. `posexplode` also gives
  the position, and `explode_outer` keeps a row with NULL for an empty or
  NULL list.
- **An update.** Ada's second order takes the place of the first. Her two
  old item rows go and one new row comes. Only the changed orders are
  computed again.
- **Output.** A nested value prints as JSON. `to_json` makes JSON text
  from a nested value in SQL.
- **Full refresh.** Reading both batches again in one update gives the
  same tables.
