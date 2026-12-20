# cdc-merge-rules

AUTO CDC with a merge rule per column (`ON UPDATE SET`, ADR-0037): keep
one row per player from a feed of game events, where some columns do not
simply take the event's value. The program runs two batches, the second
with a late event, then a full refresh, and prints the table after each.

```sh
go run ./examples/cdc-merge-rules              # from the repo root
go run .                                       # from this folder
go run ./examples/cdc-merge-rules -keep        # keep that folder and say where it is
go run ./examples/cdc-merge-rules -dir ./demo  # choose the folder (new or empty)
```

## What it shows

```sql
ON UPDATE SET
  joined = target.joined,                      -- keep the first value
  best = GREATEST(target.best, source.best),   -- the highest so far
  games = target.games + source.games,         -- count the events
  email = COALESCE(source.email, target.email) -- ignore a NULL
```

`target.c` is the row before the event and `source.c` is the event. A
column with no rule (`name`) takes the event's value.

- **First event.** A player's first event is stored as it is; no rule
  runs on it.
- **Ignore NULL.** Ada's seq 3 event has no email, so she keeps the one
  she has.
- **Delete.** Cy is deleted. Cy's next event starts a new row, again with
  no rule.
- **Late event.** Ada's seq 2 event arrives in the second batch, after
  seq 3. The rules run in the order of `SEQUENCE BY`, so it goes between
  seq 1 and seq 3 and her row is computed again from there: best 40,
  games 3, and the email of seq 2.
- **Full refresh.** Reading both batches again in one update gives the
  same table.

The cost of a late event that counts: the table keeps the events of each
player since the last delete, not only the row. `stream validate` shows
this state as growing with the input.
