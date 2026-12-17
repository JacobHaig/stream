# Evidence for the declared guarantees

Measured against `2d443ea`. This file supports the owner's decision on
ADRs 0017 to 0021 and 0025. It accepts none of them, and all six remain
Proposed.

The tests in `e2e/guarantees_test.go` run the real `stream` binary on a
copy of [examples/guarantees](../../examples/guarantees/README.md). Each one
breaks a guarantee, checks what a reader can see, then recovers.

```sh
GOMAXPROCS=2 GOMEMLIMIT=768MiB go test -race -p 1 ./e2e -run 'TestGuarantees|TestServeGuarantees'
```

## What happens when each guarantee breaks

| Guarantee | Broken by | Seen at run time | Recovery that works |
|---|---|---|---|
| Contract | A NULL `order_id` | The update fails. No new version, held row or committed epoch, and later files wait | Correct the file and refresh in full, or change the mode to `QUARANTINE` |
| Gate | A second order 101 | The same | Correct the file and refresh in full |
| Budget | Three rows against a limit of two | The epoch commits whole, then the pipeline pauses. The pause outlasts a restart | Resume. The waiting file is read once |
| Freshness | A file that waits two seconds | A breach in the API and the log. No update fails. The breach outlasts a restart | The level returns to `ok` when the file is read |
| File lineage | Capture off, or a record that cannot be written | The data commits. The version says `no recorded reads` | Later versions are recorded. The gap is permanent |

`stream validate` rejects a bad declaration of each of the five, and stores
no table data.

## Evidence for each ADR

**ADR-0017, lineage.**
- A version lists the files of the whole table version. The test includes a
  file whose only record was quarantined: the version lists it, although no
  row of the table came from it. Only a quarantined row names its own file.
- A column trace follows today's SQL for every version. After an edit, a
  report on version 1 shows the new columns beside the old fingerprint.
- The old column definition can be read from the snapshot under that
  fingerprint. `stream serve` and `stream lineage --write` write snapshots.
  `stream run` does not, so a project that only uses `run` loses them.
- A replacement clears reads of refused epochs unless the individual
  table committed them. See [replacement checks](#replacement-checks).
- **Wording.** The ADR says a version always implies its record. That holds
  for a crash, but an ordinary write error is logged and the epoch commits
  without one.

**ADR-0018, gates and quarantine.**
- The bytes at `_source_offset` in `_source_file` decode to the held row in
  every test. This includes a record far into a file that is read in pieces.
- **Wording.** "A refusal writes nothing at all" is true of tables, held
  rows and the commit record. The refused epoch does leave its planned
  offsets and, with capture on, its lineage record.
- **Cost to weigh.** Correcting the file in place does not recover. The
  planned epoch keeps the old size and tag, so the run retries three times
  and fails with `changed after it was planned`. Deleting the file fails
  too. Both messages now explain how to retry with the original file or
  rebuild using corrected input. Preserve input history first. A full
  refresh rebuilds from the remaining files only.
- Not covered: admission history after log cleanup, which is still the open
  decision in the [provenance plan](2026-12-16-quarantine-provenance.md).

**ADR-0019, contracts.**
- `FAIL` refuses the whole epoch. Changing it to `QUARANTINE` afterwards
  commits the same input, keeps the version history and holds the bad row.
- The later `TestGuaranteesContractHoldsDownstream` checks DROP and
  QUARANTINE both from the first epoch and after storing rows. All
  four cases require three accepted orders in the table and its view.
- `engine/gatekept_test.go` covers changing a gate while keeping stored
  rows, rebuilding a different table and restarting after partial commits.
  The recalculated totals survive an epoch with no new rows for the table.
- `engine/gatecount_test.go` covers adding and removing gates without
  losing AUTO CDC state. A simultaneous query and gate-count edit is
  refused. `plan/kept_test.go` checks that quoted lines in a query are
  never counted as gates. `engine/misfit_test.go` covers replay from
  history when the saved state cannot be reused.
- `engine/contract_keys_test.go` covers adding keys with no fresh input,
  partial commits and resolving duplicates. With `new_data_only`,
  existing duplicates may remain but their multiplicity cannot increase.
  The first check loads the table into memory.

**ADR-0020, budgets.**
- The overshoot is one epoch, as the ADR says: three rows used against two.
- Covers `rows_per_epoch` with `pause` only. The engine and scheduler tests
  cover the other actions.

**ADR-0021, freshness.**
- A paused pipeline alerts, and the alert fails nothing.
- On `2d443ea`, only validation refused a two-second bound with an
  hourly trigger. The startup regression in `internal/cli/freshness_test.go`
  now requires refusal before data or checkpoint writes and a successful
  commit with `unachievable: warn`. `server.FromConfig` also checks
  upstream declarations and effective triggers. One-shot `stream run`
  has no schedule. Configured deployments also check unchanged downstream
  consumers. A refusal restores SQL and layout, queues no update and
  leaves the running definition in place. Explicit warning mode permits
  deployment and restart.

**ADR-0025, one file is one epoch.**
- A 600-row file is read in 4 KiB pieces, and its last record breaks the
  gate. No version of either table appears. The corrected file commits as
  one version made of several data files.
- This fixture is small. It says nothing about peak memory.

## Replacement checks

`TestGuaranteesLineageLeavesOutARefusedEpoch` adds a duplicate order
in `second.jsonl`. A gate refuses it. After the file is removed and
another table changes, the next version of orders lists only
`third.jsonl`. Engine tests cover chained refusals, capture switched
off, retries, partial commits and crashes during the replacement.

The replacement writes an empty read list in its sync group. The table
folder then loses the refused file list. An unreadable table history
prevents cleanup so committed reads survive. A cleanup error logs a
warning and the data can still commit. That can leave extra files in
a report, as can stale records from older builds. A full refresh
rebuilds from the inputs that remain. It cannot recover missing files.
