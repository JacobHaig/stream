# run-freshness

A table that declares how far behind its source it may fall, lets itself
fall behind, and recovers. The bound is short (warn after a second, breach
after two) so the example finishes while you watch it; a real bound is
minutes.

```sh
go run ./examples/run-freshness              # from the repo root
go run .                                     # from this folder
go run ./examples/run-freshness -keep        # keep the temporary folder and say where it is
go run ./examples/run-freshness -dir ./demo  # choose the folder (new or empty)
```

Output:

```
Table orders declares: warn after 1s, breach after 2s, measured as backlog_age.
  t+0s     a file landed; nothing reads it yet
  t+2s     the service says: breach (2s behind, caused by orders <- source:order_files (waiting since ...))
  t+2s     asked for an update
  t+2.2s   the service says: fresh again, nothing is waiting

Events the service recorded:
  freshness_warn: table orders is behind its freshness warning: backlog_age is 1s, warn_after is 1s; cause: ...
  freshness_breach: table orders is in breach of its freshness bound: backlog_age is 2s, error_after is 2s; cause: ...
  freshness_recovered: table orders is fresh again: backlog_age is 0s
```

## What it shows

The pipeline's trigger is `manual`, so nothing reads the file that lands.
The backlog ages, and the service says so on its own wall-clock timer: the
check does not depend on an update running, so a stalled, paused or
failing pipeline is checked too.

The measure is the default, **backlog age**: now minus the landing time of
the oldest input that is available and not yet committed, and 0 when
nothing waits. A quiet source therefore never looks stale, however long
ago the table last committed. The other measure, `processing`, is now
minus the time of the table's last commit, which is a liveness signal
rather than a backlog one.

Each level change is reported **exactly once**. A breach that lasts says
it once; the recovery says it once. The breach names the cause chain, from
the declared table down to the source whose input is late.

The same bound can be written in `stream.yaml` under a pipeline's
`freshness:` key, in SQL as `TBLPROPERTIES ('freshness.error_after' =
'5m')`, or in Go with `stream.Freshness`, as here. A table that declares
nothing is never checked and costs nothing.
