# Table storage format

**Status: proposed. The owner ratifies.** Nothing here is built into the engine.

The goal is to settle what a table is stored as, so the rest of the lake work
has a fixed target. The user's framing was "mimic a lot of the Databricks
structure, read from a source, write to a Delta-table-type format", with the
target format open: Delta, Parquet, or one we own.

Four options are compared: keep our own format, adopt the Delta Lake protocol,
adopt Apache Iceberg, or keep our log and add Parquet data files and an
optional Delta or Iceberg mirror for outside engines.

A prototype was built to settle the one question the documents cannot answer:
whether our tables can be made readable by Spark, Databricks, DuckDB, Polars
and Trino without giving up the Z-set log. It can. Four independent readers
read the prototype's output. The evidence is in section 7.

---

## 1. This is not an open four-way choice

ADR-0004 already decided this, and its decision is still in force. It weighed
the same four options in December 2026 and chose our own format, with this
follow-on work recorded in the record itself:

> **Follow-on work:** Parquet data files (phase 2); Iceberg/Delta export
> (phase 6).
>
> — `plans/architecture/2026/2026-12.md`, ADR-0004, lines 240-241

The same sequence is repeated in `docs/ARCHITECTURE.md:356-361`, in
`plans/development/2026-12-07-stream-engine-foundation.md:431`, and in
`plans/development/2026-12-08-project-state-and-handoff.md:214-219`. Option 4
below is therefore the plan of record, not a new proposal.

So the real question for the owner is narrower, and it is a question about
sequence and cost, not about direction:

1. Does ADR-0004's choice still hold now that the engine exists? (Section 8
   says yes, and gives the reason ADR-0004 could not have known.)
2. Export was scheduled for phase 6, behind windows, connectors and
   distributed execution. The prototype says it costs about 400 lines and no
   dependencies. Should it move earlier?
3. Phase 2 bundles "Parquet data files" with "schema evolution". Schema
   evolution already shipped for dynamic tables. Is Parquet for our own data
   files still worth doing, and if so with whose code?

Framing this as "ratify, re-sequence, or supersede ADR-0004" is more honest
than framing it as a fresh choice, and it is what Appendix A drafts.

---

## 2. What we have today

Measured by reading the code on this branch, not from the documents.

A table is a log of commits over Z-set delta files. Rows carry integer
weights and readers sum them. Layout, from `table/doc.go:15-18`:

```
<table>/_log/00000000000000000001.json   commit of version 1
<table>/_log/_last                       hint: the latest version
<table>/data/<version>-<random>.jsonl    a delta file
```

A dynamic table, which is the model the SQL front end and the server use,
stores each change as one line of JSON:

```
{"w": <weight>, "r": [<value>, <value>, ...]}
```

Values are positional, up to the row's last non-NULL value, with a
kind-preserving encoding so a value reads back as the kind it was written as
(`table/rowcodec.go:15-30`). NaN is `{"f":"NaN"}`, bytes are `{"b":"<base64>"}`,
a timestamp is `{"t":<micros>}`, a date is `{"d":<days>}`.

That last detail decides more than it looks. **The file is JSON, but no
outside engine can read it**, because the columns are a positional array and
the schema lives in the commit log, not in the file. ADR-0004 recorded the
cost as "not readable by other engines; JSON Lines is large and slow". The
first half of that is stronger than it sounds, and staying on JSON Lines
cannot improve it.

What the format gives today, all confirmed in the code:

| Property | Where | How |
|---|---|---|
| Atomic commits | `table/log.go:267` `claim` | `PutIfAbsent` on `_log/<version>.json`. Optimistic: the loser reads forward and retries the next version. |
| Exactly-once | `table/log.go:29`, `table/writer.go` | Commits are idempotent per `WriterID{Pipeline, Table}` and epoch. A writer does nothing for an epoch not later than its last. |
| Orphan safety | `table/doc.go:32-35` | The data file is written first, then the version is claimed. A crash in between leaves a file no commit names, invisible to readers. |
| Time travel | `table/log.go:303` `stateAt` | Rebuilds the live file set at any version by reading the log backwards to the latest checkpoint, then forwards. |
| History | `table/log.go:396` `Log` | Every commit, with row counts, writer, epoch and timestamp. |
| Change feed | `table/read.go:75` `Changes` | The delta of every commit after a version, skipping `dataChange: false`. **This is the product.** |
| Schema evolution | `table/log.go:98-102`, `row/schema.go` | Appended columns and widened kinds. Each commit records its schema version; a change records the schema. Columns have stable IDs and never move. |
| Compaction | `table/compact.go:31` | Writes one consolidated file and a `dataChange: false` checkpoint commit. Readers stop scanning backwards at a checkpoint. |
| Determinism | `table/rowsfile.go:19` | Parts of 4096 changes, so the bytes are the same at any `GOMAXPROCS` (AGENTS.md rule 10). |

What it lacks:

- No outside engine can read it. Not Spark, not Databricks, not DuckDB, not
  Polars, not Trino, not pandas.
- No vacuum. Files are never deleted except by `Drop` (`table/doc.go:80`).
- No column pruning or predicate pushdown. Every read parses every column of
  every live file.
- No statistics, so no file skipping.
- JSON Lines costs about twice what uncompressed Parquet costs for the same
  rows, and about ten times what gzip Parquet costs (section 7.4).
- No catalog. A table is a URL. There is no `catalog.schema.table` namespace
  for an outside tool to discover.

---

## 3. The crux: Z-set weights in a row-level format

This is the one thing that decides between the options, so it goes before
them.

A table here is a **Z-set**: a map from a row to an integer weight. The
contents are the sum of the weights of every live file. Weights are the
reason incremental computation works. An update is one retraction and one
addition. An aggregate is maintained by adding the delta's contribution.
`zset.Consolidate` sums weights and drops zeros.

Three facts about weights that a format has to carry:

1. **A weight can exceed one.** A bag, not a set. Three identical rows are one
   entry of weight 3. `SELECT city FROM users` produces exactly this.
2. **A weight can be negative.** That is a retraction, and it is how deletes
   and the before-image of an update travel.
3. **The delta itself is the product**, not just the state. `table.Changes`
   and `table.Source` hand downstream pipelines the per-commit delta. A
   pipeline chains to another pipeline only through a table read as a change
   feed (`docs/ARCHITECTURE.md:207-209`).

Delta Lake and Iceberg are **row-level state** formats. A row is present or
absent. Neither has a multiplicity. What they have instead:

| Mechanism | What it expresses | What it cannot express |
|---|---|---|
| Delta deletion vectors | "row N of file F is gone" | A weight of 2. A weight of -1 standing alone. |
| Delta change data feed | `_change_type` of insert, update_preimage, update_postimage, delete | Multiplicity. The CDF says a row changed, not that it now counts twice. |
| Iceberg v2 position deletes | "row N of file F is gone" | Same. |
| Iceberg v2 equality deletes | "every row where k = v is gone" | Same, and it cannot delete one of two identical rows. |
| Iceberg v3 row lineage | A stable id per row across rewrites | Multiplicity. |

Delta's change data feed is the closest of the five, and it is worth being
precise about why it still does not fit. The CDF is a log of row-level
transitions with a type tag. Our log is a log of weighted deltas that form an
abelian group. You can encode a CDF entry as a pair of our changes, but you
cannot encode a weight of 3 as any number of CDF entries, because the CDF has
no way to say that a row is present three times.

**So there are exactly three honest ways to put a Z-set into a row-level
format**, and the prototype built the first two:

- **A weight column.** One row per distinct row, with an integer `_weight`
  alongside. Exact, including weights above one and, if you keep retractions,
  below zero. The cost is that an outside reader has to know to write
  `SUM(_weight)` where it would write `COUNT(*)`, and `SUM(x * _weight)` where
  it would write `SUM(x)`. A reader that does not know this gets wrong
  answers quietly, which is the worst failure mode there is.
- **Explode.** A row of weight w becomes w identical rows. The mirror then
  looks like an ordinary table and every engine is right by default. The cost
  is that you pay in rows for whatever the weights were compressing, and you
  cannot represent a negative weight at all, so this only works for a mirror
  of the consolidated contents where every weight is positive.
- **Give up the Z-set.** Store row-level state as the source of truth and
  rebuild deltas by diffing snapshots. This is what adopting Delta or Iceberg
  as the primary format actually means, and it is why options 2 and 3 are not
  close calls.

The prototype measured the first two. Explode was the smaller file in our test
data, because the extra `_weight` column costs more than the handful of
duplicated rows did (section 7.4). That ordering flips as soon as weights get
large, and real aggregate output has large weights.

---

## 4. The four options

### Option 1: keep our own format, unchanged

Keep the JSON Lines delta files and the JSON commit log exactly as they are.

**Outside engines that can read it:** none. Not even with effort, without
writing a reader for our positional encoding in each engine's extension
language.

**Z-set weights and retractions:** native. The format was designed for them.
This is the only option where nothing is lost.

**Exactly-once and atomic commits on object storage:** already working.
`PutIfAbsent` is the arbiter, commits are idempotent per writer and epoch, and
the data file is written before the version is claimed so a crash leaves an
invisible orphan rather than a torn commit. No compare-and-swap is needed.

**Time travel and history:** `stateAt` rebuilds any version. `Log` lists every
commit. Both work today. There is no vacuum, so nothing has expired yet, which
means time travel currently goes back to version 1 for every table.

**Schema evolution:** appended columns and widened kinds, with stable column
IDs. Each commit records its schema version; a change and every checkpoint
record the schema. Anything else needs a full refresh.

**Dependencies under ADR-0015:** zero. `go.mod` has no `require` block
**[measured: `go.mod` is three lines]**.

**Read and write speed:** the baseline everything else is measured against.
At 100,007 rows of the prototype's synthetic data the delta files are
9,365,208 bytes, about 93.6 bytes per row **[measured, single run]**.

**Migration:** none needed.

**Effect on the distributed plan:** none. The plan assumes this format and
says so: "`table` gains a multi-file commit path and no format change"
(`plans/development/2026-12-09-distributed-compute-plan.md:1022`).

**Verdict:** this is the right core and the wrong endpoint. Every property
that matters is already here, and the one thing missing is the one thing the
user asked for.

### Option 2: adopt the Delta Lake protocol as the primary format

Replace `_log/` with `_delta_log/` and the JSON Lines files with Parquet.
Express retractions with deletion vectors or the change data feed.

**Outside engines:** everything. This is Delta's whole point. Spark,
Databricks, DuckDB, Polars, Trino, Fabric, Athena, and delta-rs from Python
and Rust.

**Z-set weights and retractions:** this is where it fails. Section 3 covers
why. Three specific breakages:

- A weight above one has no representation. Our aggregates produce them
  constantly.
- A retraction becomes a deletion vector entry, which means the writer must
  know which file and which row ordinal holds the row being retracted. Today a
  retraction is a line with a negative weight and the writer needs to know
  nothing. Finding the row means an index or a read of the live files on every
  commit. That is a different and far more expensive write path.
- The change feed, which is the product, becomes a derived thing we would have
  to reconstruct from `_change_data/` files, and it would be weaker than what
  we hand downstream today.

**Exactly-once and atomic commits:** Delta's model is the same shape as ours
and works on object storage. It claims `_delta_log/<version>.json` with a
put-if-absent. Its `txn` action gives per-application idempotence that maps
one-to-one onto our `WriterID` and epoch. On S3 without a lock, multi-writer
Delta has historically needed an external coordinator, while our `storage/s3`
already provides real `PutIfAbsent`. We would be adopting a protocol whose
concurrency story is no better than the one we have.

**Time travel and history:** excellent, and better tooled than ours.
`DESCRIBE HISTORY`, `VERSION AS OF`, `TIMESTAMP AS OF`.

**Schema evolution:** good. Column mapping, type widening, and `metaData`
actions. Comparable to ours, with more tooling.

**Dependencies under ADR-0015:** worse than expected, and measured for this
document because nobody had measured it before. The short version: **there is
no credible pure-Go Delta library.**

- `github.com/delta-io/delta-go`, the name everyone assumes exists, **does not
  exist**. proxy.golang.org returns 404 and the GitHub repository is not there
  **[measured, verified twice]**.
- `github.com/delta-incubator/delta-go` exists, is the most recently committed,
  and is the trap. It is cgo bindings to delta-kernel-rs: 8 of its own files
  contain `import "C"`, it ships 10 C sources, it needs a Rust toolchain, and
  `CGO_ENABLED=0 go build` fails on all three targets. It also cannot write.
  ADR-0015 rules it out twice over.
- `github.com/rivian/delta-go` is the only pure-Go Delta writer that exists.
  **31 modules in `go.mod`, 106 in `go list -m all`, 26 linked** for the root
  package, rising to **51 / 108 / 46** in the S3 configuration, because its
  concurrency story needs an external lock and log store, which on S3 means
  the AWS SDK v2 and DynamoDB. It has **never cut a tagged release**, its last
  commit is from May 2025, its README calls it alpha, and **it cannot read
  what it writes**. It also pins Arrow v14, two majors behind iceberg-go's
  v18 **[all measured]**.

So the realistic path is to implement the protocol ourselves on top of a
Parquet writer, which means owning deletion vectors, column mapping and
checkpoints. That is a much larger project than it appears, and we would be
reimplementing a protocol whose semantics do not fit ours.

**Writing Parquet ourselves:** required either way. Section 6.

**Read and write speed:** Parquet data files would be about half the size of
our JSON Lines uncompressed and about a tenth with gzip (section 7.4). But the
deletion-vector write path would add a read of the live files to every commit
that retracts anything, which is most commits. Net effect on our write path is
very likely negative.

**Migration:** a full rewrite of every table. Old tables could not be read by
the new code without keeping the old reader, which AGENTS.md rule 11 requires
anyway. So we would carry both formats forever.

**Effect on the distributed plan:** large and bad. The plan's exactly-once
argument rests on our log semantics
(`plans/development/2026-12-09-distributed-compute-plan.md:59-66`). Phase 2's
design of one orchestrator writing one log entry naming many workers' files
would have to be redone against Delta's action model and deletion vectors.

**Verdict:** reject as the primary format. We would trade the thing that makes
the engine work for interoperability we can get another way for about 400
lines.

### Option 3: adopt Apache Iceberg as the primary format

**Outside engines:** everything, slightly different everything. Spark, Trino,
Snowflake, BigQuery, Athena, Flink, DuckDB, and Databricks via UniForm.

**Z-set weights and retractions:** fails for the same reason as Delta, and a
little worse. Iceberg's position deletes and equality deletes are both
row-level. Equality deletes cannot remove one of two identical rows, which is
exactly the operation a retraction of a weight-2 row needs. ADR-0004 already
recorded this: Iceberg's "row-level delete model does not map directly to
weighted deltas".

**Exactly-once and atomic commits:** Iceberg commits through a catalog, not
through the object store alone. That is a structural addition: a REST catalog,
or Glue, or Nessie, or Hive Metastore. Our current design needs nothing but a
bucket. Adding a catalog adds a service to run, a failure mode, and a
deployment story we do not have.

**Time travel and history:** excellent. Snapshots, branches and tags, and
richer than Delta's.

**Schema evolution:** the best of the three. Full rename, reorder, drop, and
promote, on stable field IDs. Honestly better than ours.

**Dependencies under ADR-0015:** the worst number in this document.
`github.com/apache/iceberg-go/table` is **46 modules in `go.mod`, 200 in
`go list -m all`, 44 linked into the binary**. Measured again for this
document, and it reproduced the survey's figures exactly
**[measured; `plans/development/2026-12-09-distributed-dependency-survey.md:75`
agrees]**. The survey's one-word verdict was "A framework." It brings Arrow,
substrait, antlr, OpenTelemetry and gRPC.

One new finding the survey did not have: **`github.com/mattn/go-sqlite3` is in
iceberg-go's module graph**, a genuine cgo module with 35 files containing
`import "C"`. It does not link when only `table` is imported, but one import
of `iceberg-go/catalog/sql` puts cgo in the build and breaks
`CGO_ENABLED=0 go build ./...` **[measured]**. For a repo whose rule is "no C,
ever", that is a landmine one import away.

Writing Iceberg ourselves means Avro manifests on top of Parquet on top of a
catalog client.

**Writing Parquet ourselves:** required, plus Avro, plus a catalog client.

**Read and write speed:** similar to Delta. Same deletion cost problem.

**Migration:** a full rewrite, plus standing up a catalog.

**Effect on the distributed plan:** worse than Delta's. The plan is explicitly
built on "object storage is already the arbiter". A catalog moves the arbiter.

**Verdict:** reject. Best schema evolution of the four, and the only one that
needs a new piece of infrastructure to run at all.

### Option 4: our log, plus Parquet data files and an optional Delta or Iceberg mirror

Keep the commit log and the Z-set semantics exactly as they are. Change what a
data file is made of, and derive an outside-readable view.

This is two separable decisions that have been bundled together since
ADR-0004, and the prototype shows they have very different costs. Pulling them
apart is the main contribution of this document.

**4a. A mirror for outside engines.** Write a Delta table beside our log
holding the consolidated contents, weight above zero. Our log stays the source
of truth. The mirror is derived and can be deleted and rebuilt at any time.

**4b. Parquet as our own data file format.** Replace the `.jsonl` delta files
with `.parquet` delta files carrying a weight column. Internal only. Nobody
else has to read them, and we would only ever read files our own writer wrote.

Taking the axes for the combination:

**Outside engines:** for 4a, everything, measured. pyarrow 26.0.1, DuckDB
2.0.1 reading the Parquet directly, delta-rs 1.7.0 reading the `_delta_log`,
and DuckDB's `delta_scan` extension all read the prototype's output. Section 7.
For 4b, nothing, and nothing needs to.

**Z-set weights and retractions:** fully kept in the log, which is the point.
In the mirror they are handled as section 3 describes, with the mode chosen
per table. For 4b the weight is just another column of the delta file, exactly
as it is a field of the JSON line today.

**Exactly-once and atomic commits:** unchanged for our log. The prototype's
mirror claims its own `_delta_log` entry with the same `PutIfAbsent`, and
carries a Delta `txn` action naming the table version it mirrors. Rerunning a
mirror of a version already there does nothing, verified in the prototype and
in `TestMirroringTheSameVersionTwiceDoesNothing`. That is the protocol's own
exactly-once mechanism, and it is the same idea as `table.WriterEpoch`.

The one thing to be careful about: a mirror sink writes inside the epoch's sync
group and must pick ordered or deferred correctly, per AGENTS.md rule 9. The
safe default is for the mirror to run outside the epoch entirely, as a
follower that reads committed versions. The prototype does exactly that, which
is why it needs no engine changes.

**Time travel and history:** unchanged for our log. The mirror gets Delta's own
time travel for free, which was verified: reading the mirror at version 0 after
a second mirror run returns the older contents and the older schema. The
mirror's history records which of our table versions each Delta version came
from, so the two timelines are joinable.

**Schema evolution:** unchanged for our log. The mirror writes a fresh
`metaData` action on every commit, so a column appended to our schema appears
in the mirror at the next run. Verified: a column added after the first mirror
run is present at Delta version 1 and absent at version 0.

**Dependencies under ADR-0015:** zero, measured. The prototype adds no module.
`go.mod` is unchanged and `CGO_ENABLED=0 go build ./...` passes. This is the
finding that changes the shape of the decision, because the dependency survey
assumed Parquet meant parquet-go's ten modules.

**Writing Parquet ourselves:** section 6. It is about 400 lines for the writer
we need, not the 6-10k the survey estimated for a general reader and writer.

**Read and write speed:** section 7.4 and 7.5.

**Migration:** for 4a, none. The mirror is additive and derived. For 4b, the
data file path is already opaque: `AddFile.Path` is an opaque key
(`table/log.go:39`), so old commits name `.jsonl` files and new commits name
`.parquet` files, and a reader opens whatever the log says. Old tables keep
loading with no compatibility shim, which is exactly what AGENTS.md rule 11
requires. The distributed plan already relies on this same opacity to rename
data files in phase 2.

**Effect on the distributed plan:** 4a is purely additive. A mirror is a new
sink, and the sink hook exists (`plan/node.go:299` `Sinks []Sink`,
`table/sink.go:12`). The plan touches none of it. 4b is contained to the
`table` package, which the plan lists among the packages it does not touch.
Better than neutral, in fact: phase 1 gives every committed delta a canonical
`(keyGroup, rowEncoding)` order
(`plans/development/2026-12-09-distributed-compute-plan.md:420`), and sorted
input is exactly what a columnar writer wants for run-length encoding,
dictionary encoding and min/max statistics. The two decisions help each other.

**Verdict:** recommended. Section 9.

---

## 5. Side by side

| | 1. Our own, unchanged | 2. Delta primary | 3. Iceberg primary | 4. Our log + Parquet + mirror |
|---|---|---|---|---|
| Outside engines | none | all | all | all, through the mirror **[measured]** |
| Weights above one | native | **lost** | **lost** | native in the log; a column or explode in the mirror |
| Retractions | a negative weight, no lookup | deletion vector, needs a row lookup | position or equality delete, needs a lookup | unchanged |
| Change feed | the product | reconstructed, weaker | reconstructed, weaker | unchanged |
| Atomic commit | `PutIfAbsent` | `PutIfAbsent` | catalog | `PutIfAbsent`, both logs |
| Needs new infrastructure | no | no | **yes, a catalog** | no |
| Time travel | yes | yes, better tooled | yes, best | yes, plus the mirror's own |
| Schema evolution | append and widen | good | **best** | append and widen, carried to the mirror |
| Modules under ADR-0015 | **0** | **31 / 106 / 26**, rising to 51 / 108 / 46 on S3, from an untagged alpha that cannot read; or build it | **46 / 200 / 44** | **0** **[measured]** |
| Migration | none | full rewrite | full rewrite plus a catalog | none for the mirror; opaque path swap for data files |
| Distributed plan | no effect | large rework | larger rework | additive; helped by phase 1 ordering |
| New code | none | very large | very large | ~400 lines writer, ~290 lines mirror **[measured]** |

---

## 6. Writing Parquet ourselves, measured rather than estimated

The dependency survey estimated a hand-written Parquet implementation at
"6-10k lines with high risk"
(`plans/development/2026-12-09-distributed-dependency-survey.md:76`), labelled
`[guess]`, and concluded parquet-go's ten modules were worth it.

That estimate is right for what it describes and wrong for what we need,
because it prices a **reader and writer for arbitrary Parquet**. Those are two
very different jobs:

| | Writing Parquet | Reading arbitrary Parquet |
|---|---|---|
| Encodings | one you choose | PLAIN, RLE, dictionary, DELTA_BINARY_PACKED, DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT |
| Page versions | one you choose | v1 and v2 |
| Codecs | ones you choose | snappy, zstd, gzip, lz4, brotli, lzo |
| Writer quirks | yours only | Spark, Trino, DuckDB, Impala, and historical versions of each |
| Nested types | avoid them | full definition and repetition levels |
| Size | **383 lines, measured** | thousands, and the survey's figure is credible |

The prototype wrote the left-hand column. Measured, counting code lines and
excluding comments and blanks:

- `internal/proto/parquet/thrift.go`: **72 lines**. A Thrift compact-protocol
  encoder, which is the part everyone assumes requires a library. It is
  varints, zigzag, a field-id delta rule and a zero byte to close a struct.
- `internal/proto/parquet/parquet.go`: **311 lines**. One row group, one data
  page per column, PLAIN values, RLE definition levels, all eight row kinds
  with the right logical types, and the FileMetaData footer.
- Total **383 lines of code**, 495 with the comments.

Compression is the one real gap, and it is smaller than it looks. Parquet
usually uses snappy or zstd, neither of which is in the standard library.
`compress/gzip` is, it is a codec every Parquet reader supports, and it was
verified end to end at 100,007 rows. It is slower than snappy and compresses
better. For a mirror, which is written once per version and read by outside
tools, gzip is a reasonable default. If snappy or zstd is wanted later,
`github.com/klauspost/compress` is **1 module with zero dependencies**
**[measured: dependency survey, lines 25 and 85]**, which is the cheapest
module this repo could ever add.

The honest caveats on the 383 lines:

- It is write-only. If we move our own data files to Parquet (option 4b) we
  need a reader too. But that reader only ever reads files our own writer
  wrote, so it is the same narrow subset, not the general problem. Call it
  another 400 to 600 lines **[guess]**.
- It builds one row group in memory. Streaming row groups, which production
  needs, is more code.
- No dictionary encoding and no statistics, so no file skipping and larger
  files than a tuned writer.
- If we ever want to **ingest** Parquet written by Spark, that is the
  right-hand column and the survey's estimate applies. Then parquet-go earns
  its ten modules. That is a separate decision for a separate ADR.

### The dependency lists, for the record

Under ADR-0015 the owner signs off on the full `go mod graph` list. The lists
below are what each option would put in front of them.

**Option 1 and option 4:** no modules. `go.mod` keeps no `require` block.

**parquet-go, if option 4b takes it instead of writing a reader** (10 modules
in `go.mod`, 19 in `go list -m all`, 10 linked)
**[measured: dependency survey, lines 24, 73, 205, 268]**:

```
github.com/parquet-go/parquet-go   v0.33.1
github.com/parquet-go/bitpack      v1.1.1
github.com/parquet-go/jsonlite     v1.5.7
github.com/andybalholm/brotli      v1.3.0
github.com/google/uuid             v1.6.0
github.com/klauspost/compress      v1.20.5
github.com/pierrec/lz4/v4          v4.1.35
github.com/twpayne/go-geom         v1.6.1
golang.org/x/sys                   v0.48.0
google.golang.org/protobuf         v1.36.12
```

Apache-2.0, cgo-free on all four targets, pre-1.0 at v0.33.1. The go-geom and
brotli entries are the price of its root package and buy us nothing.

**rivian/delta-go, the only pure-Go Delta writer that exists, for option 2**
(31 modules in `go.mod` for the root package, 106 in `go list -m all`, 26
linked) **[measured]**:

```
github.com/rivian/delta-go  v0.0.0-20250505155909-2bc9f0a2fdda
github.com/JohnCGriffin/overflow     github.com/klauspost/compress
github.com/andybalholm/brotli        github.com/klauspost/cpuid/v2
github.com/apache/arrow/go/v14       github.com/minio/asm2plan9s
github.com/apache/thrift             github.com/minio/c2goasm
github.com/chelseajonesr/rfarrow     github.com/pierrec/lz4/v4
github.com/goccy/go-json             github.com/sirupsen/logrus
github.com/golang/protobuf           github.com/zeebo/xxh3
github.com/golang/snappy             golang.org/x/exp
github.com/google/flatbuffers        golang.org/x/mod
github.com/google/uuid               golang.org/x/net
github.com/iancoleman/strcase        golang.org/x/sync
github.com/klauspost/asmfmt          golang.org/x/sys
golang.org/x/text                    golang.org/x/tools
golang.org/x/xerrors                 google.golang.org/grpc
google.golang.org/genproto/googleapis/rpc
google.golang.org/protobuf
```

Apache-2.0, cgo-free, cross-builds pass. Writing to S3 adds 20 more modules,
the whole AWS SDK v2 plus DynamoDB, for a total of 51, because its concurrency
depends on an external lock and log store. **Signing off on 31 means signing
off on 51 the first time anyone writes to S3.** It has never cut a tagged
release, so this would be pinning a pseudo-version from an untagged alpha
whose last commit is from May 2025 and which cannot read back what it writes.

**iceberg-go, for option 3:** 46 in `go.mod`, 200 in `go list -m all`, 44
linked **[measured; the dependency survey at line 75 agrees exactly]**. Brings
Arrow, substrait, antlr, OpenTelemetry and gRPC, and has `mattn/go-sqlite3` in
its graph one import away from the linked set.

**klauspost/compress, if snappy or zstd is wanted:** 1 module, zero
dependencies, cgo-free, **BSD-3-Clause** **[measured]**. The dependency survey
at line 85 records the licence as "BSD-3 with Apache-2.0 and MIT sections",
which is right: the parts we would link (`zstd`, `snappy`, `s2`, `huff0`,
`fse`) are BSD-3, and the Apache-2.0 section covers `gzhttp`, which we would
not link.

### An ADR-0015 question the measuring raised

ADR-0015 bans a module that "needs cgo or a C compiler, **anywhere in its
tree**". Taken literally that bans everything, because `golang.org/x/sys` has
14 files containing `import "C"` and is in the tree of essentially every Go
module. Even parquet-go fails the literal reading on that ground alone. (It
also has one `.h` file, in `parquet-go/bitpack`, which a reviewer grepping for
C will trip over. It is a Go assembler macro header included by `*_arm64.s`,
not C **[measured]**.)

The reading that matches what CI can actually test, and what the ADR's own
consequence section asks for, is the operational one: **no package that links
into our binary has cgo files, and `CGO_ENABLED=0 go build ./...` passes for
every target we ship.** Under that reading parquet-go, iceberg-go,
rivian/delta-go and klauspost/compress all pass, and
`delta-incubator/delta-go` fails hard, which is the discrimination the rule
exists to make.

This needs the owner to say which reading is normative, because under the
literal one the comparison table above has no admissible options at all. It is
a question about ADR-0015 rather than about the table format, so it is listed
as follow-on work in Appendix A rather than being decided here.

**One thing to fix before any module is added.** `.github/workflows/ci.yml`
has a hard gate that fails the build if `go.mod` contains a `require` line, and
it cites ADR-0002, which ADR-0014 and then ADR-0015 superseded. Whatever is
decided, that job is now wrong and should be replaced with the
`CGO_ENABLED=0 go build ./...` check ADR-0015 actually asks for.

---

## 7. The prototype

Throwaway code, kept under `internal/proto/`, not wired into the engine.

```
internal/proto/parquet/      a Parquet writer, standard library only
internal/proto/deltamirror/  a Delta table beside ours, holding its contents
internal/proto/cmd/mirrordemo/  builds a table and mirrors it, for a demo
```

### 7.1 What it does

`mirrordemo` builds a dynamic table with all eight row kinds and the awkward
cases on purpose:

- a row with weight 2, which a row-level format cannot say;
- a row retracted in a later epoch, so the mirror must not show it;
- an update as a retraction plus an addition;
- a row shorter than the schema, which is how a row written under an older
  schema is stored;
- `NaN`, `+Infinity`, invalid UTF-8 bytes, a snowman, an embedded quote and a
  backslash;
- a column added in a later epoch, to exercise schema evolution.

Then it mirrors the table in both weight modes, reruns each mirror to check it
does nothing, commits the wider schema, and mirrors again.

### 7.2 What actually read it

**This is the evidence level: four independent readers, none of them ours.**
No specification-only argument was needed.

| Reader | Version | Read what | Result |
|---|---|---|---|
| PyArrow | 26.0.1 | the Parquet file | read it; schema came back as `int64, string, double, bool, timestamp[us, tz=UTC], date32[day], binary, int64` |
| DuckDB | 2.0.1 | the Parquet file via `read_parquet` | read it; ran `SUM(amount * _weight)` |
| delta-rs (`deltalake`) | 1.7.0 | the `_delta_log` | read it; time travel and history worked |
| DuckDB `delta` extension | bundled with 2.0.1 | the mirror via `delta_scan` | read it; row count matched delta-rs |

delta-rs is the Rust Delta implementation that Polars uses and that Databricks
contributes to, so "delta-rs read it" is a stronger signal than any single
engine.

The engines were installed into an ephemeral `uv` environment, not
system-wide. Nothing was installed on this machine permanently.

### 7.3 Every check that passed

Z-set semantics through the mirror:

- `SUM(_weight)` in weights mode equals `COUNT(*)` in explode mode: 7 and 7.
- The retracted row is absent from both mirrors.
- The weight-2 row appears once in weights mode and twice in explode mode.
- A weighted aggregate runs in SQL: `SUM(amount * _weight)` = 27.24.

Value round trip, read back by PyArrow and DuckDB:

- Unicode and escapes survived, including `unicode ☃ " \`.
- `+Infinity` survived.
- `NaN` survived.
- A row shorter than the schema reads back as NULL from there on.
- Non-UTF-8 bytes survived as `binary`, including `\xff\xfe`.
- The timestamp is microseconds with `isAdjustedToUTC`, and DuckDB rendered it
  in the session time zone, which is correct.
- The date is a real `date32[day]`.

Mirror mechanics:

- Rerunning a mirror at the same table version writes nothing. The Delta `txn`
  action stops it.
- A later table version produces Delta version 1, which removes the file
  version 0 added, so a reader replaying the log never double counts.
- Time travel to Delta version 0 returns the older contents.
- A column appended to our schema appears in the mirror at version 1 and is
  absent at version 0.
- The mirror's history names the table version each Delta version came from:
  `v1 STREAM MIRROR sourceVersion=3`, `v0 STREAM MIRROR sourceVersion=2`.

All of this also runs as Go tests, so it keeps working without Python:
`internal/proto/parquet/parquet_test.go` and
`internal/proto/deltamirror/mirror_test.go`, including a test that the bytes
are identical at `GOMAXPROCS` 1 and 4 (AGENTS.md rule 10). `go test -race`
passes, `go vet` is clean, `gofmt` is clean, and `CGO_ENABLED=0 go build ./...`
succeeds with `go.mod` still holding no `require` block.

### 7.4 Size

100,007 rows of the prototype's synthetic data, one consolidated snapshot
against the equivalent delta files **[measured, single run, indicative]**:

| Stored as | Bytes | Bytes per row | Against JSON Lines |
|---|---|---|---|
| Our JSON Lines delta files | 9,365,208 | 93.6 | 1.0x |
| Parquet, no compression, explode | 4,602,395 | 46.0 | **2.0x smaller** |
| Parquet, no compression, weight column | 5,402,489 | 54.0 | 1.7x smaller |
| Parquet, gzip, explode | 960,822 | 9.6 | **9.7x smaller** |
| Parquet, gzip, weight column | 962,552 | 9.6 | 9.7x smaller |

**What limits these numbers, and what they are not.** The rows are synthetic:
sequential integers, `name-<i>` strings, and a float that is `i/8`. That data
compresses far better than real data will, so **9.7x is an upper bound on
gzip's benefit, not an expectation**. The uncompressed 2.0x is the more
transferable number, because it comes from the encoding itself: an int64 is 8
bytes in Parquet and 1 to 6 characters plus a comma in JSON, and the column
names are written once in the footer instead of never (our format already
omits them) while the JSON braces and quotes are written per row.

The weight column costing more than exploding is an artifact of this data,
where almost every weight is 1, so the column is 100,007 mostly-identical
int64s against one duplicated row. With real aggregate output, where weights
are large, the ordering reverses and the weight column wins by a lot. Do not
read the table as saying explode is generally smaller.

### 7.5 Speed

Encoding only, from `BenchmarkWrite`, three runs each, on a machine that was
running other benchmarks at the same time **[measured, indicative]**:

| Rows | Codec | Time | Bytes per row |
|---|---|---|---|
| 10,000 | none | 1.59 ms | 47.1 |
| 10,000 | gzip | 3.83 ms | 8.9 |
| 100,000 | none | 24.7 ms | 48.0 |
| 100,000 | gzip | 43.0 ms | 8.4 |

End to end, including reading the table back through `RowSnapshot`
**[measured, single run]**: 100,007 rows mirrored in 33.7 ms uncompressed and
54.9 ms with gzip, in explode mode.

**What limits it.** Uncompressed, 24.7 ms for 100,000 rows across 8 columns is
about 31 ns per value, and the profile is dominated by the per-value append
into a growing byte slice plus the `row.Row.Get` decode. Allocation is 103
allocations and 57 MB for the 100,000-row case, which is the whole file held
in memory: a streaming writer would cut the memory and leave the time roughly
where it is. gzip adds 18 ms, which is one pass of `compress/gzip` over about
4.6 MB, or roughly 260 MB/s, which is the expected rate for `flate` at the
default level. Nothing here is near a limit that would change the decision.

**These are not performance claims.** AGENTS.md rule 12 asks for five or more
alternating runs, medians with ranges, and the limiting cost named, and these
are single runs on a loaded machine. They are sized to answer "is this
anywhere near fast enough", and the answer is yes by a wide margin. Anything
that goes in a release note needs `bench/ab.py` first.

### 7.6 What the prototype does not answer

- No Iceberg mirror was built. The Delta mirror is the harder half of the
  argument because Delta is the one the user named; Iceberg would need Avro
  manifests and a catalog on top of the same Parquet writer, and section 4
  argues the catalog is the real cost.
- No Parquet reader was written, so option 4b's read side is unmeasured.
- The mirror writes one file per version with no checkpoints, so a long-lived
  mirror grows a long log. Delta checkpoints are a known, bounded piece of
  work.
- No Spark or Databricks was run. delta-rs and DuckDB reading it is strong
  evidence, not proof, that Spark will.
- Nothing was measured on S3. The mirror uses the same `storage.Bucket`
  interface our log does, so it should behave the same, but that is inference.

---

## 8. What ADR-0004 could not have known

ADR-0004 rejected options B and C partly on a cost that has since changed:

> Needs third-party libraries or a much larger first milestone (Avro
> manifests, Parquet, catalogs)

Two of its three premises still hold. Avro manifests and catalogs are still
real costs, and they are why Iceberg stays rejected. The third does not:
Parquet, for the writing we actually need, is about 400 lines and no
libraries. ADR-0004 bundled Parquet with Avro and catalogs as one undivided
cost, and the prototype separates them.

That is why the recommendation re-sequences rather than reverses ADR-0004. The
direction was right. The schedule put export at phase 6 because it was priced
as a large project, and it is not.

---

## 9. Recommendation

**Keep our own format as the source of truth, and add a Delta mirror now
rather than at phase 6. Decide Parquet data files separately and later.
Reject Delta and Iceberg as the primary format.**

In order:

1. **Ratify option 4a now, and move it ahead of phases 3 to 5.** A Delta
   mirror is about 290 lines plus the 383-line Parquet writer, adds no
   dependency, requires no engine change, and delivers the interoperability
   the user asked for. It is derived, so it is reversible: delete the
   directory and the engine does not notice. There is no cheaper way to buy
   "readable by Databricks".

2. **Default the mirror to the weight column, and offer explode per table.**
   The weight column is exact. Explode is right when a table is consumed by
   people writing ordinary SQL who will not know about `_weight`, and it is
   only safe for consolidated contents where every weight is positive. The
   quiet-wrong-answer risk of `_weight` is real, so whichever default is
   chosen, the mirror should write the convention into the Delta `metaData`
   description where a user will see it.

3. **Do not adopt Delta or Iceberg as the primary format.** Weights above one
   have no representation in either, retractions would need a row lookup on
   every commit, and the change feed, which is the product, would become a
   weaker derived thing. That is the reason, and it would stand even if the
   libraries were free. The dependency numbers only confirm it: Iceberg needs
   a catalog service and costs 46 modules, and Delta has no usable Go library
   at all, only an untagged write-only alpha costing 31 to 51.

4. **Split phase 2's "Parquet data files" into its own decision.** It is a
   genuine win on size, about 2x uncompressed on our own test data, and it
   would enable column pruning and statistics later. But it needs a reader as
   well as a writer, and it is invisible to users, so it competes against
   windows and connectors on merit rather than riding along. The data file
   path is already opaque, so it stays cheap to do whenever it is chosen.

5. **Fix the CI gate regardless.** `.github/workflows/ci.yml` fails on any
   `require` line and cites a twice-superseded ADR. Replace it with the
   `CGO_ENABLED=0 go build ./...` check ADR-0015 asks for.

6. **Settle what ADR-0015's cgo clause means**, in its own short amendment.
   "Anywhere in its tree" bans every Go module ever written. The operational
   reading is the testable one and is what CI would check.

What would change this recommendation: if the engine needs to **read** tables
written by Spark or Databricks, rather than only be read by them, then the
full Parquet reader problem arrives, parquet-go's ten modules start to look
cheap, and adopting Delta as the primary format becomes worth re-examining.
That is an ingestion question, and nothing in the current plans asks for it.

---

## Appendix A: draft ADR-0016

**Unratified. The owner ratifies.** Written to the shape in
`plans/architecture/TEMPLATE.md`. If accepted it goes in
`plans/architecture/2026/2026-12.md`, with rows added to
`plans/architecture/2026/INDEX.md` and to the "Storage and table format"
table in `plans/architecture/DECISIONS.md`.

It does not supersede ADR-0004. ADR-0004's decision stands; this record
settles the follow-on work ADR-0004 left open and re-sequences it. If the
owner would rather it superseded ADR-0004, the two edits TEMPLATE.md requires
are listed at the end.

```markdown
## ADR-0016 — Keep our own table format, and make tables readable by outside engines with a derived Delta mirror

- **Status:** Proposed
- **Date:** 2026-12-10
- **Domain:** Storage and table format
- **Confidence:** High
- **Supersedes:** None
- **Superseded by:** None

### Context

ADR-0004 chose our own format and recorded "Iceberg/Delta export" as phase 6
follow-on work, priced as a large project because it bundled Parquet with Avro
manifests and catalogs. Tables are still unreadable by every outside engine,
and more so than ADR-0004's wording suggests: dynamic tables store columns as
positional JSON arrays with the schema in the commit log, so no tool can read
them even though the bytes are JSON.

A table is a Z-set delta log. Rows carry integer weights and readers sum them.
Delta Lake and Iceberg hold row-level state: a row is present or absent.
Neither can express a weight above one, and neither can retract one of two
identical rows. The change feed built on those weights is what the engine
sells.

A prototype measured the piece that was mispriced. A Parquet writer covering
our eight row kinds is 383 lines of code with no third-party module, because
writing one Parquet dialect is a far smaller job than reading every dialect.
PyArrow 26.0.1, DuckDB 2.0.1, delta-rs 1.7.0 and DuckDB's delta extension all
read its output, including time travel and a column added after the first run.

The libraries were measured too. `github.com/apache/iceberg-go/table` costs 46
modules in `go.mod`, 200 in `go list -m all` and 44 linked, and has a cgo
SQLite driver one import from the linked set. There is no usable Go Delta
library at all: `delta-io/delta-go` does not exist,
`delta-incubator/delta-go` is cgo bindings to a Rust kernel and fails
`CGO_ENABLED=0`, and `rivian/delta-go` is an untagged write-only alpha costing
31 modules, or 51 once it writes to S3.

### Options considered

| Option | For | Against |
|--------|-----|---------|
| A. Keep our own format as the source of truth; add a derived Delta mirror of each table's consolidated contents, written with our own Parquet writer | Every outside engine reads it; zero modules; the log, the weights and the change feed are untouched; the mirror is derived, so it is reversible and needs no migration | A second thing to keep in step with the table; a weight has to become a `_weight` column or repeated rows, and a reader that does not know about `_weight` gets wrong answers quietly |
| B. Adopt the Delta Lake protocol as the primary format | Read by everything with no mirror to maintain; strong time travel; its `txn` action matches our writer-and-epoch idempotence | Weights above one cannot be expressed; a retraction needs a deletion vector, so every retracting commit must first find the row's file and ordinal; the change feed becomes a weaker derived thing; a full rewrite of every table; no usable Go library exists, only `rivian/delta-go`, an untagged write-only alpha costing 31 modules and 51 on S3, while `delta-incubator/delta-go` is cgo bindings to Rust and fails `CGO_ENABLED=0` |
| C. Adopt Apache Iceberg as the primary format | The best schema evolution of the options; read by everything; snapshots, branches and tags | The same weight and retraction failures as B; equality deletes cannot remove one of two identical rows; commits go through a catalog, so it needs a service we do not run; `iceberg-go` is 46 modules in `go.mod`, 200 in `go list -m all`, 44 linked |
| D. Keep our own format unchanged and do nothing | No work; nothing to break | Tables stay unreadable by every outside tool, which is the capability that was asked for |

### Decision

Option A. Our own log stays the source of truth and its semantics do not
change. A table may be mirrored to a Delta table beside it, holding the
consolidated contents with weight above zero, written with a Parquet writer we
own and no third-party module. The mirror is derived: it can be deleted and
rebuilt from the log at any time, and the engine does not read it. Each mirror
commit carries a Delta `txn` action naming the table version it mirrors, which
makes mirroring idempotent, and claims its log entry with `PutIfAbsent`, as our
own commits do.

A weight reaches the mirror either as a `_weight` column, which is exact, or by
repeating a row of weight w as w rows, which makes the mirror look ordinary to
any engine. The mode is chosen per table.

Delta and Iceberg are rejected as the primary format, on the Z-set mismatch
rather than on their dependency cost. Iceberg's catalog requirement and its 46
modules are additional reasons, not the reason.

Whether our own data files become Parquet is left open and belongs in its own
record. `AddFile.Path` is already an opaque key, so that change stays cheap
whenever it is made.

**Tradeoff accepted:** two representations of a table's contents, which can
fall behind each other, in exchange for every outside engine being able to read
a table at a cost of about 400 lines and no dependency. The mirror being
derived is what makes this safe: it is never the source of truth, and a stale
mirror is a stale copy, never a lost write. We also accept that a `_weight`
column can be ignored by a reader who does not know about it, producing a wrong
answer with no error, and mitigate it by naming the convention in the mirror's
Delta `metaData` description.

### Consequences

- **Positive:** tables become readable by Spark, Databricks, DuckDB, Polars and
  Trino without a third-party module and without touching the log, the
  exactly-once protocol or the change feed. Verified against four independent
  readers.
- **Positive:** the Parquet writer this needs is the same writer our own data
  files would need later, so the work is not thrown away if Parquet data files
  are adopted.
- **Negative:** we own a Parquet writer, including the Thrift compact encoding
  of its metadata, and every Parquet reader's quirks become our problem when
  one refuses a file. The prototype's writer has no dictionary encoding and no
  statistics, so mirrors are larger than a tuned writer's and give readers
  nothing to skip on.
- **Negative:** a mirror must be kept in step. A mirror that stops running goes
  stale with no error anywhere, so it needs to be visible on the dashboard.
- **Negative:** snappy and zstd are not in the standard library, so mirrors use
  gzip or no compression. gzip is slower than what other writers use.
- **Follow-on work:** a mirror sink and its dashboard state; Delta checkpoints,
  so a long-lived mirror's log stays short; a decision record for Parquet data
  files; replace the `.github/workflows/ci.yml` job that fails on any `require`
  line, which cites the superseded ADR-0002, with the `CGO_ENABLED=0 go build
  ./...` check ADR-0015 asks for; an amendment to ADR-0015 saying which reading
  of "needs cgo or a C compiler anywhere in its tree" is normative, because the
  literal reading bans `golang.org/x/sys` and so every Go module there is.

### Related

- [ADR-0004](2026-12.md#adr-0004--store-tables-in-our-own-format-a-commit-log-of-z-set-delta-files), whose phase 6 follow-on work this settles and re-sequences
- [ADR-0015](2026-12.md#adr-0015--approve-each-third-party-module-with-its-full-dependency-list-never-allow-c-code), which this record satisfies by adding no module
- [Table format comparison](../../development/2026-12-10-table-format.md)
- [Distributed compute plan](../../development/2026-12-09-distributed-compute-plan.md)
- [Dependency survey](../../development/2026-12-09-distributed-dependency-survey.md)
```

**If the owner prefers this to supersede ADR-0004**, TEMPLATE.md requires two
edits and only two: set `Supersedes: ADR-0004` in the record above, and in
ADR-0004 set `Status: Superseded by ADR-0016` and fill its `Superseded by`
field. Nothing else in ADR-0004 changes. The status would also be updated in
`plans/architecture/2026/INDEX.md` and `plans/architecture/DECISIONS.md`.

---

## Appendix B: reproducing the evidence

The prototype is throwaway and lives under `internal/proto/`. Nothing in the
engine imports it.

Build a table and mirror it:

```
go run ./internal/proto/cmd/mirrordemo -dir <path>
go run ./internal/proto/cmd/mirrordemo -dir <path> -rows 100000 -gzip
```

Run the tests, which hold the same behaviour without Python:

```
go test -race ./internal/proto/...
go test -run xxx -bench BenchmarkWrite ./internal/proto/parquet/
```

Check with outside engines. These install into an ephemeral `uv` environment,
not system-wide:

```
uv run --python 3.13 --with duckdb --with pyarrow --with deltalake --no-project \
  python -I read_external.py <dir>/mirror-weights <dir>/mirror-explode
uv run --python 3.13 --with duckdb --with pyarrow --with deltalake --no-project \
  python -I read_history.py <dir>/mirror-weights
```

The two scripts are in the branch's scratch area rather than the repo, because
they are prototype evidence and not something CI should depend on. The Go tests
are the version that stays.
