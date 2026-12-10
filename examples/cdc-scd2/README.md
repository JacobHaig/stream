# cdc-scd2

AUTO CDC, SCD type 2: keep every version of each customer from a stream of
change events. The program reads two batches of CSV change files and
prints the history after each one.

```sh
go run ./examples/cdc-scd2              # from the repo root
go run .                                # from this folder
go run ./examples/cdc-scd2 -keep        # keep that folder and say where it is
go run ./examples/cdc-scd2 -dir ./demo  # choose the folder (new or empty)
```

## What it shows

```go
p.AutoCDC("customer_history", changes,
	stream.Keys("id"), stream.SequenceBy("seq"),
	stream.DeleteWhen("op = 'delete'"), stream.Except("op", "seq"),
	stream.SCD2()) // keep every version
```

Each version has two more columns: `__START_AT`, the `seq` where it starts,
and `__END_AT`, the `seq` where the next version starts. The current version
has `__END_AT=NULL`.

```
id=2 name=Bo region=us   __START_AT=1 __END_AT=2
id=2 name=Bo region=apac __START_AT=2 __END_AT=3
id=2 name=Bo region=us   __START_AT=3 __END_AT=NULL
```

- **Out of order.** Bo's seq 2 change comes last in the file, but the
  history puts it between seq 1 and seq 3.
- **Delete.** Cy is deleted at seq 2: Cy's version ends there, and Cy has no
  current version.
- **Late change.** In the second batch, a change for Ada with seq 1 arrives
  after her seq 2 version was stored. It becomes her first version, from
  seq 1 to 2.

For only the latest version of each customer, see
[`cdc-scd1`](../cdc-scd1/).
