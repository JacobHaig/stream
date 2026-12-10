# run-on-arrival

A pipeline that runs an epoch soon after a file lands in its folder,
instead of waiting for the next poll. The program writes four files while
the service runs and prints each update as it finishes, so you can read the
delay between a file landing and its epoch.

```sh
go run ./examples/run-on-arrival              # from the repo root; stops when every file is in
go run .                                      # from this folder
go run ./examples/run-on-arrival -for 10s     # wait at most 10s
go run ./examples/run-on-arrival -settle 2s   # a longer settle window
go run ./examples/run-on-arrival -keep        # keep the temporary folder and say where it is
go run ./examples/run-on-arrival -dir ./demo  # choose the folder (new or empty)
```

Output:

```
Trigger: on_arrival 250ms settle 500ms. Files are processed as they land:
  t+1000ms  wrote batch-1.jsonl (renamed into place)
  t+1566ms  update 2 (new_data): 4 rows
  t+2001ms  wrote batch-2.jsonl (renamed into place)
  t+2849ms  update 3 (new_data): 3 rows
  t+3005ms  wrote batch-3.jsonl (renamed into place)
  t+3906ms  update 4 (new_data): 2 rows
  t+4005ms  wrote line 1 of batch-slow.jsonl (still open)
  t+4256ms  wrote line 2 of batch-slow.jsonl (still open)
  t+4506ms  closed batch-slow.jsonl
  t+4944ms  update 5 (new_data): 6 rows
```

## What it shows

- `schedule.OnArrival(check, settle)` looks at the sources every `check`
  (250ms by default) and starts an epoch once the new input has stopped
  changing for `settle` (1s by default). `schedule.OnArrival(0, 0)` takes
  both defaults. In `stream.yaml` the same trigger is
  `trigger: on_arrival` or `trigger: { on_arrival: 250ms, settle: 1s }`.
- Looking four times a second is cheap. A file source asks its folder for a
  change token rather than listing it, so a check of an unchanged folder
  costs about one stat whatever the number of files in it.
- The first three files are written under a name that starts with `_` and
  renamed into place. The file source skips names that start with `_` or
  `.`, so a renamed file appears complete or not at all. **This is how a
  writer should signal that a file is done.**
- The fourth file is written line by line under its final name, by a writer
  that cannot rename. A file's size is part of the offset that names it, so
  a file that is still growing keeps the sources' offsets moving and the
  settle window holds the epoch back. Both of its orders are read, in one
  epoch, once it is closed. Without the window the epoch would read the
  first line, record the file as done, and the rest would never be read.
- The settle window must be longer than the gaps such a writer leaves. This
  program leaves gaps of half the window on purpose.

With `every 10s`, the default trigger of `stream.yaml`, the same files
would wait up to ten seconds each. See [run-continuous](../run-continuous)
for the engine's own loop and [run-serve](../run-serve) for the service
with its dashboard.
