# Direction review, 2026-12-17

An independent review of the [roadmap](2026-12-14-roadmap.md) against the
code at `1f0b23d`, the evidence behind its "done" claims, and Databricks
Spark Declarative Pipelines (SDP). It advises only. It changes no roadmap
item, ADR or policy. I repeated blocker 1 at `f85f3f5`, after ADLS and manual
CSV input landed. Notes on unmerged connectors name the branch I read. The
[SDP comparison](2026-12-17-sdp-comparison.md) landed during this review. It
covers the authoring workflow, and this file covers what to do first.

## Recommendation

**Stop widening for a while. Make the numbers right, let other tools read
the tables, and prove it on a machine that is not the owner's Mac.**

The epoch protocol, recompute by difference and the refusal messages are
strong. Incremental views that follow updates and deletes are the best idea
here. But the review found wrong totals in those same views, and the roadmap
has no item for it. Fourteen of sixteen milestones are unfinished, and the
module cannot be installed from its own path. More breadth fixes none of that.

Do these in order:

1. **Fix the numbers** (blockers 1 and 2). Nothing else matters if a sum is wrong.
2. **Run the full suite on Linux and Windows automatically** (K1).
3. **Ship the Delta copy** (G1, G2). Today only stream can read a stream table.
4. **Bound state for SQL users**: disk-backed joins from `stream.yaml`, then watermarks (S1).
5. **Cover the SQL people port first**: temporary views, `row_number`
   deduplication, `from_json` with nested types and `explode`, intervals.
6. **Finish one connector end to end** before starting another. Kafka is the one to pick.

**Pause** distributed execution (M7 to M9), the write-ahead commit (D4),
columnar snapshots (D5), more recompute tuning, database change feeds (N2),
Avro and XML (N4), and new editor features. The measurements already say D4
and D5 do not pay for themselves.

The partition work (M7) and the cluster simulation (M8) started today, and I
would stop both at a safe point. Their test is output identical to one worker,
and float totals already depend on the order of updates on one worker. The
comparison cannot be trusted until blocker 1 is closed. I also found no
recorded workload that one machine cannot hold. Clusters are a stated owner
goal, so this is a question of order (decision 2), not of whether.

## Release blockers, ranked

"Blocker" means I would not tag 1.0 with it open. Until items 1 and
2 are fixed, nobody should run money totals through stream.

| # | Blocker | Why it ranks here | On the roadmap? |
| --- | --- | --- | --- |
| 1 | Sums and averages go wrong after an update or delete | Silent wrong answers in the core feature | No |
| 2 | `DECIMAL` is silently a float, and `BIGINT` sums wrap | Silent wrong answers. The fix changes stored formats, so it must come before a freeze | No |
| 3 | No automated test run on Linux or Windows | 1.0 cannot name a supported platform | K1, M1 |
| 4 | It cannot be installed or legally reused | The module path points at a repository that does not exist, and the public repo has no licence | K2 and K4 in part. The licence is missing |
| 5 | No test against a real S3, ADLS or Kafka service | Exactly-once there rests on fakes we wrote | No |
| 6 | No written 1.0 scope or compatibility promise | Owner decision. Types, checkpoints and formats freeze with it | P8, M15 |
| 7 | State has no bound and no setting in SQL or YAML | A long-running join or CDC table ends in an out-of-memory kill | S1, M4 in part |
| 8 | Seven ADRs still Proposed while their code ships | The promise in item 6 rests on them | Yes |

Not blockers: the remaining speed targets, short names (M13), workspace
separation (M6), clusters (M7 to M9), and time travel (I9).

### 1. Float totals drift, and can be plainly wrong

`plan/agg.go:118` keeps a running `float64` and subtracts on retraction.
Subtraction does not undo a rounded addition. I loaded four accounts through
`AUTO CDC`, updated two, and summed them in a materialized view:

| Group | Incremental total | Full refresh, same input |
| --- | ---: | ---: |
| `big`, 1e16 corrected to 0.5, beside 1.25 | **2.5** | 1.75 |
| `small`, 0.1 corrected to 0, beside 0.2 | 0.20000000000000004 | 0.2 |

`avg` fails the same way. One overflow is permanent: after two values of
1e308 the total stays `Infinity` when one is corrected to 5, while a full
refresh gives 1e308.

**The property test cannot see it.** `plan/ref_test.go:435` draws floats in
steps of one half, which binary floats add exactly. I changed the step to one
tenth in an overlay and `TestOperatorsMatchReference` failed, including all
eight cases I read. Many of those are last-digit differences. The `big` row
above is not. A comment on `SumFloatAgg` in `internal/dataflow/aggregate.go` admits rounding
for the typed API. No user document does.

This breaks rule 5 (incremental equals from scratch), objective 1, and the
README's promise of byte-identical output from a rewrite.

**Suggested fix:** keep an exact accumulator per group (an expansion or a wide
fixed-point sum), so the result depends on neither order nor retraction. Then
draw tenths, large and tiny values in the property test. It changes the saved
aggregate state, so it needs a new state version and a recompute.

### 2. `DECIMAL(10, 2)` means float

`internal/sql/bind/expr.go:218` maps `DECIMAL` to a float.
`CAST(amount AS DECIMAL(10,2))` compiles to `CAST(amount AS DOUBLE)`: no
rounding, no range check, no warning. A declared column
`v (a DECIMAL(10,2))` is accepted and stored as `float`, so a contract
promises a type the engine does not have. Summing two `BIGINT` values of
9e18 returned **-446744073709551616** with no error.

**First, now:** refuse `DECIMAL` with a hint, and fail on integer overflow.
A clear refusal beats a wrong total. **Then** add a real decimal kind before
the Delta copy, so the copy does not publish money as doubles.
Nested values need the same decision. They are JSON text today.

`PARTITIONED BY (nosuch)` and `CLUSTER BY (alsonot)` also validate and do
nothing, even for columns that do not exist. Refuse or warn.

### 3 to 5. Evidence from outside one Mac

- **Platforms.** GitHub Actions stopped running the tests on 2026-12-13, and
  more than half of all commits came after that. I found no Linux run recorded since.
  Earlier work ran on Windows by hand, but the December 17 reports are
  macOS only, and over 200 commits landed that day. A spare Linux machine on
  a timer satisfies K1 without reversing the owner's CI decision.
- **Real services.** `docs/KICKSTART.md` says S3 integration tests run when
  `STREAM_S3_TEST_ENDPOINT` is set. No Go file reads that variable. The S3
  client has only met its own fake server, and a single object is limited to
  5 GiB. ADLS is tested on a simulated account, and the Kafka branch on
  an in-memory broker. Conditional writes are what exactly-once relies on,
  so test those first against each real service.
- **Status, 2026-12-19** (`feat/platform-tests`, PR #29). Platforms:
  `scripts/test-linux.sh` runs the static checks and `go test -race ./...`
  in a golang Linux container (podman or docker). It passed on Linux
  arm64, with no Linux-only failure (one flaky server test under load). `check.sh` now builds
  and vets the code, tests included, for Windows and Linux. No Windows run
  yet; README.md lists what one needs. Nothing runs these on a timer.
  Real services: `scripts/test-services.sh` runs the `TestService*` tests
  (build tag `integration`) against MinIO, Azurite and Redpanda in
  containers, including the engine's crash and restart cases with S3
  tables and Kafka input. MinIO refused a listing prefix with a `..`
  segment, which the S3 client turned into an error instead of an empty
  listing; fixed. Azurite has no DFS endpoint, so the ADLS listing (List
  Paths) still needs a real account. Large objects and real AWS and Azure
  are not tested. See the
  [follow-up](2026-12-19-platform-tests.md).
- **Install.** `github.com/uhstray-io/stream` does not resolve, so
  `go install` from the module path cannot work. Moving the repo needs Joe
  (#2). Choosing a licence does not, and neither does deciding whether the
  repo should be public. AGENTS.md still calls it private.

## What the completion claims rest on

| Claim | What I found | Verdict |
| --- | --- | --- |
| M0, foundation done | Crash matrices and the replay oracle are real. The oracle's measures are integers, so it could not catch blocker 1 | Holds, except float views |
| M5, edit to deploy done | The walkthrough builds, wires and deploys a source, a filter and a view. It skips unless `STREAM_CHROMIUM` is set, and no script sets it, so `check.sh` passes without it | Holds for that scope, but nothing guards it |
| M3, targets met on the Mac | Honest and well measured. The isolated +10k update is 25.1 ms against 25, so it is on the line | In progress is right |
| M4, bounded memory | File ingestion is bounded. Join state on disk is a Go option only (`engine/memory.go:93`). Aggregates, distinct and CDC state stay in maps | In progress is right. Say "ingestion" |
| C3, event log bounded | 10,000 epochs tested on a synthetic in-memory log. One long update can still grow | Partial, as the release review says |
| Crash safety | Strong. Simulated process death and power loss at each write, and real kills of the disk-state store. No real power cut | Holds for local disk |
| A missing source file is never lost data | I deleted a landed file and edited the query. The run refused, kept the rows and named the way out. Editing only the view worked from the stored table | Holds. Better than most tools |
| Checks pass on `main` | `scripts/land.sh` retries a failed check once, so a flaky failure can land | Log each retry as a defect |

Documents that mislead a new user or agent:

- README says `stream run DIR` processes what is there, then stops. It runs
  until stopped, and `--once` is needed. A cron job copied from the README
  never exits.
- README says there are no third-party modules. `go.mod` requires two, and
  nothing on `main` imports them yet.
- README says you can answer what a table held on an earlier date without
  time travel. Vacuum keeps 7 days by default, and I9 is queued.
- AGENTS.md sends every agent to the 12-15 handoff first. It still lists
  ingestion settings (#8) as not started, while the roadmap says done.
- Issues #3, #4, #6, #7 and #8 are open on GitHub and done in the roadmap.

## Gaps against Databricks SDP

Checked on 2026-12-17 against the public [pipeline docs](https://docs.databricks.com/aws/en/ldp/)
and the [Apache Spark guide](https://spark.apache.org/docs/latest/declarative-pipelines-programming-guide.html),
and against this build with `stream validate`.

| Area | SDP | stream today | Priority |
| --- | --- | --- | --- |
| Reading results elsewhere | Delta tables, sinks to Kafka, Delta and custom code (Python) | No outside reader. No sink in SQL or the dynamic API | **High** |
| Exact numbers, nested data | `DECIMAL`, arrays, maps, structs | Float, JSON text | **High** |
| Bounded state | Watermarks on aggregates, joins and deduplication | None | **High** |
| Everyday SQL | Temporary views, window functions, `explode`, `from_json`, subqueries, intervals | All refused, with clear errors. About 40 built-in functions | **High** |
| Sources | Kafka, cloud files, many formats | JSON and CSV on disk, S3 and ADLS. Kafka and Delta are on branches | Medium |
| CDC from snapshots | `AUTO CDC FROM SNAPSHOT`, in SQL too | Missing. It suits the file sources we already have | Medium |
| Access control | Catalog permissions, run-as identity | One bearer token for everything | Medium, before any shared use |
| Scale out | Clusters | One process | Low for now |

**Where stream is ahead.** Materialized views stay incremental under updates
and deletes without a watermark. Databricks' stateful guide asks for
watermarks to keep aggregations incremental. Quality gates on a whole result,
budgets, freshness bounds and per-version lineage are declared with the
pipeline. It is one binary. This is the pitch: **Lakeflow semantics on one machine, with answers
you can check.** It only works once blocker 1 is closed.

Objective 5 asks that a Lakeflow pipeline port "with only naming changes".
I expect many real ones to stop at a temporary view, a window function or a
nested field. Measure this: collect ten public SDP projects, count the statements
that bind, and let that count order the SQL work.

## Notes for the connector work in progress

Read at `stream-kafka-feed` `b7446f6`. None of these should hold the merge if
the limits stay documented.

- **No record timestamp.** Rows carry topic, partition, offset, key and value.
  Add the broker timestamp before anyone stores the table. Watermarks and
  freshness both need it.
- **At most 1,024 records per epoch,** and each check and read opens a new
  client. A million records means about a thousand epochs, each with its own
  commit and flush. Measure throughput before
  calling it usable.
- **A recompute reads the whole range in one batch,** which works against M4.
- **Compacted and transactional topics are refused.** Database change feeds
  often arrive on such topics, so this does not stand in for N2.
- **Values are text.** Without `from_json`, each field needs its own
  `get_json_object` call.
- **Kafka forgets.** Editing a table that reads a topic directly fails once
  retention passes. Recommend a raw table first, and show that in the example.

## Decisions for the owner

1. Accept blockers 1 and 2 as the next work, ahead of every queued milestone?
2. Is 1.0 a single-machine product? I recommend yes: M1 to M4, the Delta copy,
   watermarks and one proven connector. Clusters come after.
3. Which platforms does 1.0 support, and which machine runs their tests?
4. Which licence, and should the repo be public before it has one?
5. `parquet-go` is approved for reading only. May the Delta copy write with it,
   or should it use our prototype writer?

## Suggested first tasks

Each is one small branch. The first two touch the same files, so run them in
that order.

| Task | Done when |
| --- | --- |
| Exact float `sum` and `avg` | The property test draws tenths and extreme values, and passes. The case above gives 1.75 both ways |
| Refuse `DECIMAL`, unknown partition columns and integer overflow | Each gives an error that names the line or the group |
| Correct the README, KICKSTART and AGENTS.md lines listed above | `stream run` text matches `--help` |
| S3 tests against a real endpoint | Conditional writes, listing and a crash case pass on MinIO |
| Browser walkthrough in the local checks | It runs when a browser is present, and prints that it was skipped when not |
| Linux suite on a timer | A dated log for each run, with failures kept |

## How this was checked

Go 1.27.4, darwin/arm64, `GOMAXPROCS=2 GOMEMLIMIT=768MiB`, `-p 1`. I read the
plans and code, built the binary, and ran small SQL projects of up to 200 rows
in a scratch folder. No benchmark, full suite, browser or memory run was made,
and no performance or memory claim here is new.

To repeat blocker 1, put this in `proj/shop/shop.sql`, with an absolute `IN`:

```sql
CREATE STREAMING TABLE accounts;
CREATE FLOW changes AS AUTO CDC INTO accounts
  FROM STREAM read_files('IN', format => 'json')
  KEYS (id) SEQUENCE BY seq STORED AS SCD TYPE 1;
CREATE MATERIALIZED VIEW totals AS SELECT sum(amt) AS total FROM accounts;
```

```sh
printf '%s\n' '{"id":3,"seq":1,"amt":10000000000000000}' '{"id":4,"seq":1,"amt":1.25}' > IN/a.jsonl
stream run proj --once
printf '%s\n' '{"id":3,"seq":2,"amt":0.5}' > IN/b.jsonl
stream run proj --once && stream show totals --dir proj                      # 2.5
stream run proj --once --full-refresh all && stream show totals --dir proj   # 1.75
```

For the property test, change `/ 2` to `/ 10` in the float case of `randValue`:

```sh
go test -race -p 1 -count=1 ./plan -run '^TestOperatorsMatchReference$'
```
