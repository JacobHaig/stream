# contracts

A data contract is a table's stated promise: the columns it has, their
types, which of them are never NULL, and the keys its rows are unique by.
A table may also declare what it needs from each of its inputs. The engine
checks both when it plans the pipeline and again before every epoch
commits, so a change that breaks a promise fails at the node that caused
it instead of turning up as wrong numbers downstream.

```sh
go run ./examples/contracts              # a new temporary folder, removed at the end
go run ./examples/contracts -keep        # keep that folder and say where it is
go run ./examples/contracts -dir ./demo  # uses ./demo (must be new or empty)
```

## What it shows

The example runs five pipelines over the same orders.

**1. A contract the data meets.** `orders` promises `order_id`, `customer`
and `amount`, with `order_id` never NULL and unique. `per_customer`
declares that it needs `order_id` and a numeric `amount` from `orders`.
Everything holds, so both tables commit.

**2. A producer change that breaks a consumer.** `orders` is changed to
promise `amount` as text. `per_customer` still needs a number, so the
pipeline is refused when it is planned. Nothing is written, and the error
names both ends of the edge, the column, the expected and actual type and
the producer's contract version.

**3. A row that breaks the promise at run time.** A second file has an
order with no `order_id`. The check runs after the epoch is computed and
before any table commits, so the epoch is refused whole: the tables hold
exactly what step 1 left in them, and the offsets, checkpoints and table
versions are untouched.

**4. The same row under `ON VIOLATION DROP`.** The failure mode is part of
the contract. `DROP` leaves the violating rows out and commits the rest,
the way `ON VIOLATION DROP ROW` works for an expectation. The default is
`FAIL`, which is what step 3 does.

**5. The same row under `ON VIOLATION QUARANTINE`.** The good rows commit
and the bad one goes to `orders_quarantine` in the same epoch, with a
`_rules` column saying which part of the promise it broke
(`contract.order_id`), and the source, the file and the byte the row was
read from. The two tables commit together, so a reader never
sees the rows that were let through without the rows that were kept out.

## The same thing in SQL

```sql
CREATE OR REFRESH STREAMING TABLE orders
CONTRACT (
  order_id BIGINT NOT NULL,
  customer STRING,
  amount   BIGINT,
  VERSION '1.0',
  KEYS (order_id),
  ON VIOLATION FAIL
)
AS SELECT * FROM STREAM read_files('landing', format => 'json');

CREATE OR REFRESH MATERIALIZED VIEW per_customer
CONTRACT (
  customer STRING,
  spent    BIGINT,
  REQUIRES orders (order_id BIGINT NOT NULL, amount BIGINT)
)
AS SELECT customer, sum(amount) AS spent FROM orders GROUP BY customer;
```

`stream validate` prints every contract, what it needs from its inputs,
and how it compares with the version recorded in the catalog: unchanged,
compatible, or breaking and in need of a full refresh.

## What a contract does not do

- It does not replace `EXPECT`. Expectations are row predicates and run on
  the rows entering a table; a contract checks the structure of what comes
  out. They compose: a row an expectation drops never reaches the
  contract.
- A table that declares no contract behaves exactly as it did before
  contracts existed. Nothing extra is checked and nothing extra is
  written.
