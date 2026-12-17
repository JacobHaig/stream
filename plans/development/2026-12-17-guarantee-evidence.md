# Evidence for the declared guarantees

Measured against `ab6579a`. This file supports the owner's decision on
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
- **Defect.** A version can list a file that was never committed. See below.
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
  too. That message does not mention a full refresh, which is what works.
- Not covered: admission history after log cleanup, which is still the open
  decision in the [provenance plan](2026-12-16-quarantine-provenance.md).

**ADR-0019, contracts.**
- `FAIL` refuses the whole epoch. Changing it to `QUARANTINE` afterwards
  commits the same input, keeps the version history and holds the bad row.
- **Defects.** `DROP` and `QUARANTINE` do not yet hold for tables
  downstream, and `DROP` does not hold for rows already stored. See below.

**ADR-0020, budgets.**
- The overshoot is one epoch, as the ADR says: three rows used against two.
- Covers `rows_per_epoch` with `pause` only. The engine and scheduler tests
  cover the other actions.

**ADR-0021, freshness.**
- A paused pipeline alerts, and the alert fails nothing.
- **Wording.** "Refused before a single row is written" is true only when
  someone runs `stream validate`. With a two-second bound and an hourly
  trigger, `stream serve` starts, commits rows and gives no warning.
  `stream run` has no schedule and does not check the bound.

**ADR-0025, one file is one epoch.**
- A 600-row file is read in 4 KiB pieces, and its last record breaks the
  gate. No version of either table appears. The corrected file commits as
  one version made of several data files.
- This fixture is small. It says nothing about peak memory.

## Open defects, with tests that fail today

The tests are on the branch `JacobHaig/stream-guarantees-pending`, one
commit for each owner, so that `main` stays green until the fixes land.

1. **`TestGuaranteesLineageLeavesOutARefusedEpoch`.** A gate refuses epoch 2,
   which read `second.jsonl`. The file is deleted, and an edit of another
   table lets epoch 3 replace epoch 2. Version 2 of `orders` then lists
   `second.jsonl`. The refused epoch's record stays beside the table, and the
   reader counts every record since the previous version. Issue #4 asks for
   the files that produced a version "and no others".
2. **`TestGuaranteesContractHoldsDownstream`.** Four cases: `DROP` and
   `QUARANTINE`, each declared from the start or added over stored rows. In
   all four a view over `orders` counts the rejected row: 4 orders where the
   table has 3. With `DROP` added later, `orders` keeps the row as well.
   These are the two contract problems that the roadmap lists.
