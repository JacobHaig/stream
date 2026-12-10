# cdc-scd1

AUTO CDC, SCD type 1: keep the latest version of each customer from a
stream of change events (create, update, delete). The program reads two
batches of CSV change files, prints the table after the first, and prints
what the second changed.

```sh
go run ./examples/cdc-scd1              # from the repo root
go run .                                # from this folder
go run ./examples/cdc-scd1 -keep        # keep that folder and say where it is
go run ./examples/cdc-scd1 -dir ./demo  # choose the folder (new or empty)
```

## What it shows

```go
p.AutoCDC("customers", changes,
	stream.Keys("id"),                  // which changes are about the same customer
	stream.SequenceBy("seq"),           // which change is newer
	stream.DeleteWhen("op = 'delete'"), // which changes delete the customer
	stream.Except("op", "seq"))         // columns not stored
```

- **Out of order.** Bo's changes arrive as seq 1, 3, 2. The seq 2 change is
  older than the stored seq 3, so it is ignored: Bo stays in `us`.
- **Delete.** Di is created and then deleted, so Di is not in the table.
- **Late change.** In the second batch, a change for Ada with seq 1 arrives
  after seq 2 was stored. It is ignored, and the table does not change.
- **Update.** Cy moves to `us`: the old row is removed and the new row is
  added.

For every version of each customer, see [`cdc-scd2`](../cdc-scd2/).
