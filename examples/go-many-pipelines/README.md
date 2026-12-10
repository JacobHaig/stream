# go-many-pipelines

Three pipelines in one engine. One depends on another, and one is
independent and runs at the same time. The program writes the input, runs
the engine once, and prints what it did with each pipeline and every
table.

```sh
go run ./examples/go-many-pipelines              # from the repo root
go run .                                         # from this folder
go run ./examples/go-many-pipelines -keep        # keep that folder and say where it is
go run ./examples/go-many-pipelines -dir ./demo  # choose the folder (new or empty)
```

## The pipelines

| Pipeline | Reads | Tables |
|---|---|---|
| `ingest` | the order files (JSON) and customer files (CSV) | `orders` (a rule drops bad amounts), `customers` (AUTO CDC) |
| `analytics` | the tables of `ingest` | `spend_per_customer`, `revenue_per_region` (a join) |
| `audit` | the order files, on its own | `large_orders` |

## What it shows

- **Dependencies are found, not declared.** `analytics` reads the tables of
  `ingest` with `ReadTable(ingest.TableLocation("orders"))`. The engine sees
  that the location is a table of `ingest`, and runs `analytics` after it:

  ```
  pipeline   state      waited for
  ingest     completed  -
  analytics  completed  ingest
  audit      completed  -
  ```

  (To add a dependency the engine cannot see, use `engine.DependsOn`.)
- **Independent pipelines run at the same time.** `audit` reads the same
  files as `ingest`, with its own source and its own progress, so it does
  not wait.
- **Reading another pipeline's table** reads its changes: each run reads
  only what is new.
- Each pipeline stores its tables in its own folder:
  `lake/<pipeline>/<table>`. The engine keeps the checkpoints of all three
  in `lake/_checkpoints/`.
