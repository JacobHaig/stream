# run-incremental

Incremental updates: each run reads only the new input, and writes only the
rows that change.

```sh
go run ./examples/run-incremental              # from the repo root
go run .                                       # from this folder
go run ./examples/run-incremental -keep        # keep that folder and say where it is
go run ./examples/run-incremental -dir ./demo  # choose the folder (new or empty)
```

## What it does

The pipeline has a streaming table `orders` and a materialized view
`spend_per_customer` (the sum of the orders of each customer). The program
runs it three times, each time with a new engine, as a daily job would:

1. **The first file.** Every row is new.
2. **One new file.** The checkpoints say the first file was read, so only
   the new one is read. `orders` gains two rows. In `spend_per_customer`,
   customer 1 is updated (one row removed, one added), customer 3 is added,
   and customer 2 is not touched:

   ```
   spend_per_customer:
     - customer_id=1 spent=150
     + customer_id=1 spent=160
     + customer_id=3 spent=50
   ```

3. **No new file.** There is nothing to read: no epoch runs and nothing is
   written.

## What it shows

- The checkpoints (`lake/_checkpoints/`) remember what each source has
  read. A new engine with the same checkpoints continues where the last one
  stopped.
- A materialized view is kept up to date by applying the change, not by
  computing it again.
- `Snapshot.Changes` prints the difference between two moments.
