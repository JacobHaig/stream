# run-continuous

A pipeline that keeps running while new files arrive. The program writes
three files, a little apart, while the engine runs. Each file is processed
in its own epoch, as it arrives. The run stops by itself once every file
is in; `-for` is the longest it waits.

```sh
go run ./examples/run-continuous              # from the repo root; stops when every file is in
go run .                                      # from this folder
go run ./examples/run-continuous -for 10s     # wait at most 10s
go run ./examples/run-continuous -keep        # keep the temporary folder and say where it is
go run ./examples/run-continuous -dir ./demo  # choose the folder (new or empty)
```

## What it shows

- `engine.Continuous(200*time.Millisecond)` processes what is there, waits
  200ms, and checks the sources again, until the context passed to `Run`
  ends. Canceling the context is the normal way to stop it; it is not an
  error.
- `engine.OnEvent` sees every event as it happens. The example prints each
  `epoch_committed` event: which tables changed, and by how many rows.
  `+1 -1` on `spend_per_customer` is an update: the old sum is removed and
  the new one added.
- New files are written under a name that starts with `_`, then renamed.
  The file source skips names that start with `_` or `.`, so it never
  reads half a file.

A real service would run until it is stopped (Ctrl-C). The `stream run`
command does that with `--continuous`, and `stream serve` adds a dashboard
(see [run-serve](../run-serve)).
