-- Orders arrive as JSON events. The body of each order is JSON text with
-- a customer and a list of items. The views read that text into nested
-- values, and turn each item into a row.
--
-- orders keeps the latest version of each order (AUTO CDC, SCD type 1).
CREATE OR REFRESH STREAMING TABLE orders;

CREATE FLOW orders_cdc AS AUTO CDC INTO orders
FROM STREAM read_files('landing/', format => 'json')
KEYS (id)
SEQUENCE BY seq
COLUMNS * EXCEPT (seq);

-- from_json reads the text with a schema. Text that is not JSON gives
-- NULL. A field that is missing gives NULL.
CREATE MATERIALIZED VIEW parsed AS
SELECT id,
       from_json(body, 'customer STRING, items ARRAY<STRUCT<sku: STRING, qty: INT>>') AS doc
FROM orders;

-- explode makes one row for each item of the list. doc.customer reads a
-- field of the struct.
CREATE MATERIALIZED VIEW items AS
SELECT id, doc.customer AS customer, explode(doc.items) AS item
FROM parsed;

-- item.sku and item.qty read the fields of each item.
CREATE MATERIALIZED VIEW sku_totals AS
SELECT item.sku AS sku, sum(item.qty) AS qty, count(*) AS lines
FROM items
GROUP BY item.sku;
