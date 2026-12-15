# run-budgets

A cost budget stopping a pipeline that costs more than it was allowed, and
what happens on either side of that line. The program runs the same input
through two pipelines: one with no budget, one that may read two rows an
epoch before it pauses.

```sh
go run ./examples/run-budgets              # from the repo root
go run .                                   # from this folder
go run ./examples/run-budgets -keep        # keep the temporary folder and say where it is
go run ./examples/run-budgets -dir ./demo  # choose the folder (new or empty)
```

Output:

```
Budget on 'budgeted': rows_per_epoch 2 per epoch, pause when passed, warn at 80%
'plain' declares none, so nothing about it is measured.

First run
  plain     idle     no budget
  budgeted  paused   rows_per_epoch 6/2 paused (held by rows_per_epoch)

  The limit is 2 rows an epoch and the epoch that passed it read 6
  (each order once, though it reached a table and a materialized view).
  It committed whole, which is the one-epoch overshoot a budget allows:
  a pipeline is never stopped part way through an epoch.

Restart
  The service stopped. Starting a new one over the same checkpoints.
  budgeted  paused   rows_per_epoch 6/2 paused (held by rows_per_epoch)
  Asked it to run anyway: nothing ran, and it still holds the 6 orders
  the epoch before the pause committed.

Resume
  budgeted  idle     rows_per_epoch 6/2 warned

Result
  plain spend_per_customer:
    customer_id=1 spent=150
    ...
  The budgeted pipeline committed exactly what the plain one did.
```

What the run shows:

- **The epoch that passes the limit commits whole.** A budget is checked
  between epochs, never inside one, because an epoch is the unit that
  makes the output exactly-once. A limit is therefore passed by at most
  one epoch's usage; `epoch_duration` and `rows_per_epoch` are how you
  make that epoch smaller.
- **The pause survives a restart.** The breach and the window totals go
  into the pipeline's event log, so the second service in this program — a
  new one, with no memory of the first — finds the pipeline paused for the
  same reason and with the same figures. Asking it to run changes nothing.
- **A resume finishes the work, unchanged.** Both pipelines end with the
  same rows. A budget decides when work runs, never what it produces.

Raising the limit in `stream.yaml` would lift the pause just as a resume
does: the hold is measured against the current declaration, not stored as
a verdict.

The dimensions a budget can limit are `cpu`, `memory`, `storage`,
`epoch_duration`, `rows_per_epoch`, `s3_requests` and `egress_bytes`, over
an `epoch`, `hour`, `day` or `month` window, with the action `warn`,
`throttle`, `pause` or `fail`. `cpu` and `memory` are read from the whole
process and shared out, so they are labelled estimates everywhere they
appear; the rest are measured exactly. See the README's
[Cost budgets](../../README.md#cost-budgets).
