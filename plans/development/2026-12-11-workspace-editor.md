# The workspace editor: design and feasibility

Date: 2026-12-11. This is roadmap unit **H1**
([the roadmap](2026-12-11-roadmap.md), track H). It answers the owner's
question — *"Are we sure this is going to be capable in a real-time front end
with full error handling and the full feature experience?"* — with a design
and with numbers measured against the real binder and in a real browser.

Reads first: [AGENTS.md](../../AGENTS.md),
[plans/architecture/DECISIONS.md](../architecture/DECISIONS.md),
[the handoff](2026-12-08-project-state-and-handoff.md),
[the control plane plan](2026-12-10-control-plane-separation.md),
[the catalog plan](2026-12-10-catalog.md) (branch `feat/catalog`, `28089f3`),
[server/API.md](../../server/API.md).

## 0. The answer

**Yes, with one real gap and three small additions to packages we own.**

The three things that usually kill a browser pipeline editor are validation
latency, canvas performance and deploy safety. Measured, none of them is a
problem here:

| Worry | Measured | Budget | Verdict |
| --- | --- | --- | --- |
| Re-check a 50-node graph after an edit | **0.75 ms** median, full re-bind of the whole pipeline | 100 ms | 130x of headroom |
| Re-check a 300-node graph | **26.7 ms** median | — | still interactive |
| Canvas: drag one node in a 300-node graph | **0.2 ms** of work per frame, 0 % of frames late at 164 Hz | 6.1 ms (this display) | comfortable |
| Canvas: build and paint 300 nodes | **9.7 ms** of work, **56 ms** to the first painted frame | — | fine, and it is one-off |
| Deploy safety | the engine already decides per table and recomputes by difference | — | exists, needs exporting |

The gap is the **live swap**. The engine fixes its set of pipeline
definitions when `Run` starts; there is no way to hand it a new definition
while it serves. The fix is small and is described in §9: the engine already
recompiles the definition at the top of *every* update
(`engine/runner.go:443`) and already decides, per table, whether the change
is free, needs a recompute by difference, or is breaking. What is missing is
one exported method that swaps the definition between updates while holding
that pipeline's turn.

The one thing that cannot be made fully lossless is **comments inside a
statement the user edits**. The SQL lexer throws comments away
(`internal/sql/lexer/lexer.go`, `skipSpace`), so a statement that is
reprinted from the tree loses the comments written inside it. §2 keeps every
comment in every statement the user does not touch, and keeps the comment
block above an edited statement, which covers the real cases. Making the
inside of an edited statement lossless means attaching trivia to the token
stream; it is scoped as an optional unit, not a blocker.

What the rest of this file is: §1 is what already exists, §2–§12 are the
design, §13 is the prototype bakeoff with its numbers, §14 is the unit
sequence, §15 is the risks.

---

## 1. What exists, and what it means for the editor

The editor does not need a new pipeline model. It needs a document that
*edits* the model we already have.

**The logical plan (`plan/`) is already the right shape.** A `plan.Pipeline`
is a name, a storage URL and a list of `*plan.Table`. A table is a name, a
kind (streaming table, materialized view, AUTO CDC type 1 or 2), a query
tree, expectations, an optional CDC block, a location, extra sinks, a
comment and properties. The query tree is `Scan`, `Filter`, `Project`,
`Aggregate`, `Join`, `Union`, `Distinct`. That is the node palette, already
typed and already the thing the engine runs.

**`plan.Compile` is the validator.** It orders the tables, binds each one
against its inputs, and returns a `*plan.Program` whose `TableInfo` per table
carries the output `Schema`, a `Fingerprint`, the normalized `Definition`
text, the `Inputs` it reads and an `Explain` tree of the compiled operators.
Every problem comes back together (`errors.Join`), and a binding problem is a
`*plan.BindError`, which already names the table, the unresolved column, the
input it was looked for in, the closest existing name and, when a front end
recorded one, the position in the file. That is most of an error model,
already written.

**`plan.Compile` can be told not to touch the disk.** The `SourceSchema`
option replaces `Source.Schema` with a function. An editor that caches source
schemas never reads a byte of the lake while the user types. This is what
makes the latency in §4 possible.

**The SQL front end keeps positions and normalizes.** `internal/sql/ast` has
a position on every node and a printer that gives the same text for
equivalent spellings, which is what keeps fingerprints stable when only
formatting changes. `internal/sql/token.Error` already prints
`file:line:col: message`, the source line, a caret and a hint.

**The engine already handles an edited definition.** `engine/evolve.go`
`decide` compares each compiled table with what the checkpoints remember
(fingerprint, definition, schema) and returns one of `new`, `unchanged`,
`schema_grew`, `recompute`, `new_data_only`, `breaking`, `full_refresh`. A
recompute runs the affected tables from the start of their sources up to the
epoch's end offsets and commits **only the difference** with what is stored,
inside a normal idempotent epoch. A breaking change (a column dropped,
renamed or narrowed) refuses with a reason and writes nothing. This is
exactly the deploy check the editor needs, and it is already crash-tested.

**The server already has the transport.** `GET /api/events` is Server-Sent
Events with `retry:`, keepalive comments, message ids of
`<instance>-<seq>`, replay from `Last-Event-ID` over at least the last 5000
messages, and an `event: reset` when the client has fallen too far behind or
the process restarted. Standard library only.

**The dashboard already draws graphs.** `server/ui/js/dag.js` is a Sugiyama
layered layout with an SVG renderer, pan and zoom, in plain modules with no
build step. The editor's canvas is the same technology (§13).

**The catalog gives the editor its name space.** The catalog change
(`feat/catalog`, design in [2026-12-10-catalog.md](2026-12-10-catalog.md))
adds `catalog.schema.table`, one JSON descriptor per table under
`<storage>/_catalog/`, and derived columns, schema history and version
history read through the `table` package. The editor's table pickers and its
"columns in" lists come from there. **H1 assumes that work lands first**; it
is not on `main` today.

Four things are missing, and each is small:

1. `plan.Explain.Schema` is a *formatted string* (`"a int, b string"`), not a
   schema. The forms need typed columns per node (§5).
2. There is no exported way to ask "what would this change do to the stored
   tables?" without running the pipeline (§9).
3. There is no way to give a running engine a new definition (§9).
4. Nothing writes the text files back from a model (§2).

---

## 2. The pipeline document

### 2.1 What it is

One JSON document per pipeline, typed and versioned, stored in the workspace
asset folder beside the lake:

```
<workspace>/_editor/<pipeline>/document.json      the current document
<workspace>/_editor/<pipeline>/revisions/<n>.json every saved revision
```

It sits under the workspace, not the lake's `_catalog/`, because the catalog
describes data that exists and this describes an intention that may not
compile yet.

```jsonc
{
  "schema_version": 1,          // the document format; bumped only on a change we cannot read
  "pipeline": "shop",
  "revision": 174,              // increases by one per saved revision, never reused
  "base_revision": 173,         // what this revision was edited from
  "saved_at": "2026-12-11T10:04:11Z",
  "saved_by": "jacob",
  "settings": { "storage": "", "parallelism": 0, "trigger": {"kind":"every","every":"30s"} },
  "nodes": [
    {
      "id": "n_7fb21c",         // stable for the life of the node
      "kind": "filter",         // a key of the node registry (§7)
      "position": {"x": 640, "y": 180},
      "fields": {"condition": "amount > 0"},
      "comment": "drop refunds", // the user's own note, round-tripped
      "source": {                // where this node came from in the text, when it did
        "file": "pipelines/shop/silver.sql",
        "statement": 2
      }
    }
  ],
  "edges": [
    {"from": "n_7fb21c", "from_port": "rows", "to": "n_90ab44", "to_port": "rows"}
  ],
  "text": [                     // the files this document round-trips with
    {
      "file": "pipelines/shop/silver.sql",
      "hash": "sha256:…",       // the bytes we last read
      "statements": [
        {"node": "n_90ab44", "span": [0, 412], "header": [0, 96]}
      ],
      "trailer": [412, 460]     // bytes after the last statement
    }
  ]
}
```

### 2.2 Stable node ids

An id is `n_` and six hex characters from a random source, assigned once when
the node first appears, and never changed by anything: not by a rename, not
by a move, not by a reprint of the file, not by a reorder. Ids are what the
edit protocol (§3), the validation results (§4), the errors (§6), the undo
stack (§11) and the conflict display (§10) all key on.

Three rules keep them stable:

- **A node created in the editor** gets its id at creation and keeps it.
- **A node discovered by reading a text file** gets its id from a content
  address the first time: the pipeline name, the file path, and the index of
  the statement or the path of the operator inside it. Reading the same file
  twice gives the same ids, so a document that was deleted and rebuilt from
  the files does not shuffle every id.
- **A node matched to a text file that moved** keeps the id from the
  document, which is matched to the statement by `source` first, then by the
  table name, then by position in the file. A node we cannot match is a new
  node and an old node with nothing to match is deleted; both show in the
  diff (§9) so the user sees it.

### 2.3 The round trip with the text files

There are two directions and they are not symmetric. Being honest about that
is what makes the round trip lossless where it can be.

**Text to document.** Parse each `.sql` file with the existing parser into
`ast.File`, and `stream.yaml` with the existing `config` parser. Record, for
each statement, its byte span in the original file, and the span of the
*header*: everything between the end of the previous statement and the start
of this one, which is where a comment block above a `CREATE` lives. Build
nodes from the AST. The original bytes stay in the document (`text[]`).

**Document to text.** Rewrite a file by walking its recorded spans:

- a statement whose node did not change is written back **byte for byte**
  from the original file, including every comment inside it, its exact
  casing, its own line breaks;
- a statement whose node changed is written as its header bytes (so the
  comment block above it survives) followed by the AST printer's output;
- a new node is appended with the printer, separated by a blank line;
- a deleted node takes its header and its span with it;
- the trailer is written back unchanged.

So: **everything the user did not edit is byte-identical, always.** A
statement the user edited keeps the comment block above it and loses comments
written inside it. The editor says so, once, in the deploy diff: *"3 comments
inside `silver.sql` statement 2 will not be kept."* It can say that because
re-lexing the old span tells it exactly how many comments were in there.

`stream.yaml` is handled the same way, on the same rule, with one extra
caution: `config.Config.YAML()` is a *display* encoder — it fills in every
default and redacts secrets as `<redacted>`, which `Parse` then refuses. It
must never be used to write a user's file back. The editor edits the YAML
text through recorded spans, key by key, exactly as it does SQL statements.

A test proves the rule rather than asserting it: for every project in
`testdata/` and `examples/`, read it, make no edit, write it, and require the
bytes to be identical; then edit one field of one node and require that every
*other* byte is identical.

### 2.4 Why a document and not "just the files"

Because a graph has state the text does not: where a node sits on the canvas,
which nodes are grouped, and the id that lets two people talk about the same
node while both are editing. Keeping that in the text as comments would be
fragile and ugly. Keeping it in a separate document that *references* the
text by span is the smaller change, and it degrades well: delete the document
and the editor rebuilds it from the files, losing only the layout.

---

## 3. The edit protocol

### 3.1 Shape

An editing session is a sequence of **operations** against a **revision**.
The browser applies an operation locally at once, sends it, and the server
confirms it or rejects it. There is no operational transform and no CRDT: the
document is small, the operations are coarse, and last-writer-wins at node
granularity with a visible conflict (§10) is what a pipeline editor needs.

```jsonc
// POST /api/editor/{pipeline}/edit
{
  "session": "s_3f19",
  "base_revision": 174,
  "client_seq": 88,              // the client's own counter, for its optimistic queue
  "ops": [
    {"op": "move",    "node": "n_7fb21c", "position": {"x": 660, "y": 180}},
    {"op": "set",     "node": "n_7fb21c", "field": "condition", "value": "amount > 10"},
    {"op": "add",     "node": {"id": "n_11c0de", "kind": "join", "...": "..."}},
    {"op": "delete",  "node": "n_11c0de"},
    {"op": "connect", "from": "n_a", "from_port": "rows", "to": "n_b", "to_port": "left"},
    {"op": "disconnect", "edge": "n_a:rows->n_b:left"},
    {"op": "settings", "key": "parallelism", "value": 4}
  ]
}
```

The reply is the new revision and the validation result for exactly the nodes
that changed meaning:

```jsonc
{
  "revision": 175,
  "client_seq": 88,
  "validation": { "generation": 912, "nodes": { "n_7fb21c": {"...": "..."} }, "...": "..." }
}
```

Six operations cover every edit the canvas can make. Copy and paste is a
batch of `add` and `connect`. A keyboard rename is a `set`. Nothing in the
protocol knows what a filter is; §7's registry does.

### 3.2 Why this and not a document-wide save

A full document save on every keystroke would work at this size — the
document for a 300-node pipeline is about 120 KB — but it makes conflicts
whole-document, which is the thing §10 must avoid, and it makes the
server unable to tell which nodes need re-checking. Operations are not for
bandwidth; they are so that both the validator and the conflict display can
work at node granularity.

### 3.3 Ordering and loss

- The server holds one revision counter per pipeline. An `edit` whose
  `base_revision` is behind is not rejected outright: operations that touch
  nodes nobody else touched are applied and the reply carries the new
  revision; operations that touch a node changed since `base_revision` come
  back as conflicts (§10).
- Every applied operation is also broadcast on the event stream (§12), so a
  second editor sees it without polling.
- The client keeps its unconfirmed operations in order and replays them after
  a reconnect that reports a revision it has not seen.

---

## 4. The incremental bind and validation service

### 4.1 The measurement, first

The editor's validation is `plan.Compile` over the document's pipeline, with
`plan.SourceSchema` serving cached schemas so nothing touches storage. How
long that takes decides whether "incremental" is a design problem or a word.

Measured with `internal/proto/editor/cmd/bindbench` on generated pipelines,
Go 1.27.5, windows/amd64, 24 cores, 15 repetitions after 3 discarded, each
repetition a calibrated batch so the measurement is not the Windows clock:

| Graph | Tables | Full `Compile` | Subset re-bind | `NewGraph` |
| --- | ---: | ---: | ---: | ---: |
| 10 editor nodes | 5 | **0.089 ms** | 0.048 ms | 0.004 ms |
| **50 editor nodes** (10 tables x 4 ops) | 10 | **0.750 ms** | 0.362 ms | 0.014 ms |
| 50 editor nodes (25 tables x 1 op) | 25 | 1.013 ms | 0.454 ms | 0.022 ms |
| 50 editor nodes, 60-column source | 10 | 1.783 ms | 0.736 ms | 0.016 ms |
| 150 editor nodes | 50 | 5.972 ms | 2.491 ms | 0.064 ms |
| 300 editor nodes | 100 | 26.702 ms | 9.851 ms | 0.101 ms |
| 600 editor nodes | 200 | 141.678 ms | 42.745 ms | 0.180 ms |
| 300 editor nodes, fixed width | 100 | 4.013 ms | 1.777 ms | 0.126 ms |
| 600 editor nodes, fixed width | 200 | 15.690 ms | 5.186 ms | 0.231 ms |
| 1500 editor nodes, fixed width | 500 | 138.430 ms | 36.446 ms | 0.499 ms |

The machine was shared with other work while this ran. An earlier pass of
the same 15 repetitions on a quieter machine gave 0.708 ms for the 50-node
shape and 22.5 ms for the 300-node one — 6 % and 16 % lower. The spread does
not touch the conclusion, and the table above is the slower of the two.

**The target is met with over 100x of headroom by doing the simplest possible
thing: recompile the whole pipeline on every edit.** No incremental binder,
no dependency tracking, no cache invalidation, no new code in `plan/`.

Two checks on those numbers, because a number that is not explained is a
guess:

- *Is it measuring graph construction instead of binding?* No.
  `prog.NewGraph()` is in the table and is 1–2 % of the total at every size.
  The cost is binding.
- *Why does it grow faster than the node count?* Because in the first set of
  shapes every table adds a column, so a 200-table chain ends about 415
  columns wide and the cost is tables x width, not tables. The "fixed width"
  rows hold the schema still and the same 600 nodes cost 15.7 ms instead of
  142 ms. Binding is dominated by **per-column** work, not per-node work,
  which also explains why the 60-column source costs 2.4x the 12-column one
  at the same node count. Real pipelines do not grow two columns per table
  for two hundred tables; the fixed-width row is the honest one for size, and
  the growing one is the honest one for a wide table.

So the rule the service follows is **width, not node count, is the budget**.
A 300-node pipeline over 200-column tables would be the first thing to push
past 100 ms, and §4.3 is what happens then.

### 4.2 What the service actually does

```
POST /api/editor/{pipeline}/edit      an edit; the reply carries validation
GET  /api/editor/{pipeline}/document  the document and its revision
GET  /api/editor/events?pipeline=…    SSE: edits, validation, run state
```

On each edit:

1. Apply the operations to the in-memory document (cheap, no I/O).
2. Build a `*plan.Pipeline` from the document through the registry (§7).
   Nodes that cannot form a legal plan (a filter with no input, a cycle) are
   *dropped from the plan and reported as node errors*, so one broken node
   never hides every other node's schema.
3. `plan.Compile` with `SourceSchema` and `TableSchema` served from the
   cache.
4. Turn the result into a per-node record and send it.

```jsonc
{
  "generation": 912,              // monotonic; a client ignores an older one
  "revision": 175,
  "took_ms": 0.9,
  "nodes": {
    "n_7fb21c": {
      "state": "ok",
      "schema": [ {"name": "id", "type": "int", "nullable": true}, {"...": "..."} ],
      "rows_hint": null,
      "errors": []
    },
    "n_90ab44": {
      "state": "error",
      "schema": null,
      "errors": [
        {
          "severity": "error", "phase": "bind", "field": "condition",
          "message": "column user_id does not exist in silver",
          "suggestion": "user_key", "span": [8, 15]
        }
      ]
    },
    "n_c31f02": { "state": "waiting", "errors": [ {"severity":"info","phase":"bind",
      "message":"waiting for data: source raw has no columns yet"} ] }
  }
}
```

`state` is one of `ok`, `error`, `waiting` (an input has no columns yet —
`plan.ErrNoColumnsYet`, which is not a failure), `blocked` (an upstream node
has an error, so this one could not be checked) and `stale` (a newer
generation is on its way).

**Debounce and coalesce.** The browser sends an edit at once for structure
(add, delete, connect, move) and after 120 ms of quiet for a field a user is
typing into. The server coalesces: if an edit arrives while a validation is
running, the running one is abandoned and the new one starts. Only the newest
generation is ever sent. At under a millisecond per bind this is about politeness, not
necessity, and it means a slow pipeline (a very wide one) never queues work
behind the user's fingers.

**The schema cache.** Source schemas and the stored table schemas of other
pipelines are read once when a session opens, then refreshed on a 30-second
timer and whenever the engine reports a `schema_changed` event on the
existing stream. A refresh that changes a schema runs one validation and
pushes it. The user never waits for storage.

### 4.3 The escape hatch, and what it would cost

If a project does appear with graphs wide enough to push a full bind past
100 ms, the measured subset path is 2.1x to 3.3x faster: compile only the
edited table and everything downstream of it, with each upstream table
replaced by its already-known output. The prototype does this today with
nothing but the public API (`plan.Scan{Source: …}` over a stub source).

It is not quite faithful, and the doc should say exactly why: a scan of a
*table* inherits that table's `live` flag (whether a star picks up new
columns at run time) and its `retracts` note (whether the input can contain
retractions), and a scan of a *source* sets its own. Substituting a stub
source can therefore change an error message, and in a corner can change
whether a star is live. Making the subset path exact needs one additive
option in `plan`:

```go
// CompiledInput tells Compile that a table is already compiled and gives
// its bound output, so a pipeline that reads it need not contain it.
func CompiledInput(f func(table string) *Compiled) CompileOption
```

That is perhaps 60 lines in `plan/compile.go` plus a `Compiled` value that
carries the schema, the column qualifiers, the live flag and the retraction
note. **It is not needed for H3 and should not be built until a measurement
asks for it.**

---

## 5. Schema flowing along the edges

A configuration form that offers the columns that actually reach the node is
how most errors stop being possible. The data already exists; one small
change makes it usable.

`plan.Compile` gives a typed `*row.Schema` per **table** (`TableInfo.Schema`)
and an `Explain` tree per **operator** — but `Explain.Schema` is a formatted
string (`plan/ops.go`, `newExplain` calls `schemaText`). Parsing that string
back in JavaScript would be absurd.

**The change:** give `Explain` the schema it was built from.

```go
type Explain struct {
    Op       string
    Detail   string
    Schema   string      // kept: the dashboard prints it
    Columns  *row.Schema // added: the typed columns, for the editor
    NodeID   int
    Children []*Explain
}
```

One field, filled at the one place `Explain` values are made, no behaviour
change, nothing to migrate. The validation service then walks the `Explain`
tree alongside the document's node tree — they have the same shape, because
the plan was built from the document — and attaches the columns to each node
id.

What the forms then do:

- A column picker lists the input columns with their types, and marks a
  column the node's own expression already uses.
- An expression field autocompletes column names and the scalar functions in
  `plan/funcs_registry.go`, and shows the result type as the user types,
  because the next validation round trip is under a millisecond.
- A join's **On** field offers only pairs where one side is a left column and
  the other a right one, which is what `plan.Join` requires at least one of.
- An AUTO CDC node's **Sequence by** offers only int, timestamp and date
  columns, which is what `plan.CDC` requires.
- A node whose input has no columns yet shows "waiting for data" instead of
  an empty picker, because `BindError.InputEmpty` says exactly that.

---

## 6. The error model

One shape for every error, whatever produced it, located at a node and, where
it can be, at a field and a span inside that field.

```jsonc
{
  "severity": "error",   // error | warning | info
  "phase":    "bind",    // document | parse | bind | deploy | runtime
  "node":     "n_90ab44",
  "field":    "condition",
  "span":     [8, 15],   // byte range inside the field's text, when known
  "message":  "column user_id does not exist in silver",
  "suggestion": "user_key",
  "detail_url": "/api/pipelines/shop/updates/18"
}
```

Where each phase comes from, and how it gets a node and a field:

| Phase | Source | How it is located |
| --- | --- | --- |
| `document` | the editor's own rules: a required field left empty, a cycle, a node with nothing connected, two tables with one name | the operation already names the node and the field |
| `parse` | `internal/sql/token.Error` from the parser, when the user edits raw SQL in a node or the file changed under us | `Error.Pos` is a file position; the document's recorded spans map it to a node, and the node's field offsets map it to a field and a span |
| `bind` | `*plan.BindError` from `plan.Compile` | `BindError.Table` gives the table; `Pos` gives the statement position when the node came from text; for a node built in the canvas the service sets `Pos` from the node's own field, because it is the one who wrote the expression there. `Column`, `Input` and `Suggestion` are carried through as they are |
| `deploy` | `engine` decisions: `breaking`, and the reasons on `recompute` and `new_data_only` | the decision names a table, which is a node |
| `runtime` | the event log and expectations, already on the SSE stream | the event names a pipeline and a table; expectation failures name the expectation, which is a node |

Three rules make the display honest:

1. **One root cause, not a cascade.** A table that reads a table with errors
   is marked `blocked`, not `error`, and says which node it is waiting for.
   `plan.Compile` already does this with `errUpstream` and adds no error of
   its own; the service only has to preserve it.
2. **Waiting is not failing.** `plan.ErrNoColumnsYet` means an empty landing
   folder, not a mistake. It is `info`, with its own colour, and deploy is
   still allowed.
3. **Every error keeps its original text.** The engine's and the binder's
   messages are good and are tested; the editor adds the location, never a
   rewording.

---

## 7. The node catalog: one registry

Every node kind is one entry in one Go registry. That entry is the only
place a kind is described, and four things are generated from it:

1. the **form** the browser draws (field names, labels, types, whether
   required, which choices, which help text);
2. the **plan builder** that turns the node's fields into `plan` values;
3. the **printer** that writes the node back as SQL (reusing `ast` and its
   printer, so normalization is the same one the fingerprints use);
4. the **documentation** page, so the registry cannot drift from the docs.

```go
// internal/editor/catalog
type Kind struct {
    Name     string            // "filter"
    Label    string            // "Filter"
    Group    Group             // Source, Transform, Sink
    Inputs   []Port
    Outputs  []Port
    Fields   []Field
    Build    func(node *Node, inputs []plan.Node) (plan.Node, error)
    Print    func(node *Node) (ast.Statement, error)
    Help     string
}

type Field struct {
    Name     string
    Label    string
    Type     FieldType // Text, Number, Boolean, Choice, Expression, Columns,
                       // Aggregates, Table, Duration, Storage
    Required bool
    Choices  []string
    Help     string
}
```

The kinds, taken from what the API and the SQL already support — no new
engine capability is invented here:

| Group | Kind | Builds |
| --- | --- | --- |
| Source | `read_files` | `plan.Scan{Source}` over a file source; fields: folder, format, evolve, glob, max files, max bytes, settle for, plus the `read_files` option bag |
| Source | `read_table` | `plan.Scan{Table}` or a catalog name |
| Source | `read_table_feed` | the change feed of another pipeline's table |
| Transform | `filter` | `plan.Filter` |
| Transform | `select` | `plan.Project` (columns, star with except, replace, rename) |
| Transform | `with_column` | `plan.Project` with a star plus one replace item |
| Transform | `join` | `plan.Join` (kind, on, lookup) |
| Transform | `union` | `plan.Union` (by name or by position, column list) |
| Transform | `distinct` | `plan.Distinct` |
| Transform | `aggregate` | `plan.Aggregate` (keys, aggregates, distinct) |
| Transform | `expectation` | a `plan.Expectation` on the table it feeds |
| Sink | `streaming_table` | `plan.Table{Kind: StreamingTable}` |
| Sink | `materialized_view` | `plan.Table{Kind: MaterializedView}` |
| Sink | `auto_cdc` | `plan.Table{Kind: AutoCDC}` plus `plan.CDC` |
| Sink | `auto_cdc_history` | `plan.Table{Kind: AutoCDCHistory}` (SCD type 2) |
| Sink | `export_to` | an extra `plan.Sink` on a table |

The registry is served to the browser once per session as JSON at
`GET /api/editor/catalog`, and the browser builds every form from it. There
is no per-kind JavaScript: adding a node kind is a Go change and a reload.
A test walks the registry, builds one node of each kind with its default
fields, compiles the pipeline, prints it to SQL, parses it back and compares
the plans — so the four generated things cannot drift from each other.

---

## 8. Preview on a sample

**What it is.** Pick any node, see rows. Bounded, never touching production
tables, never writing anything.

**How.** The pieces exist:

1. Build a `*plan.Pipeline` with one table, named `__preview`, whose query is
   the node's sub-tree.
2. Replace each file source with the same source carrying
   `MaxFilesPerEpoch` and `MaxBytesPerEpoch` set to the preview budget (these
   are already read options; the pipeline is a copy, so production is
   untouched).
3. Replace each table scan with a bounded read of that table's current
   contents, through the `table` package's existing preview read.
4. `plan.Compile`, `prog.NewGraph()`, and run **one** epoch with a sink that
   collects into memory and stops at the row limit.

Properties this gives for free, because it is the real engine:

- the preview is computed by the same operators that will run in production,
  so what it shows is what the pipeline does;
- nothing is written, because the only sink is in memory and no checkpoint
  location is set;
- nothing of production is read beyond the budget, because the budget is on
  the source;
- an aggregate over a sample is a *sample* aggregate, and the UI must say so.
  Previewing a `count(*)` on a 1 % sample and showing the number without a
  label would be a lie; the panel is headed "over a sample of N rows from M
  files".

**Cost.** The bind is already measured (§4). The run is one epoch over a
bounded input; the budget is a configuration value, defaulting to 2000 rows
and 8 MiB. A preview is explicit — a button, not something that runs on every
keystroke — so it never competes with validation.

---

## 9. Deploy: the diff, the compatibility check, the live swap

### 9.1 The diff

Two documents, compared by node id: nodes added, removed and changed (with
the fields that changed), edges added and removed, settings changed, and the
text files that will be rewritten with how many bytes change in each. Plus
the comment warning from §2.3. Nothing clever is needed; stable ids make the
diff trivial, which is one of the reasons they are a requirement.

### 9.2 The compatibility check

This is a **dry run of what the engine already decides**. The document
compiles to a `*plan.Program`; the checkpoints remember, per table, the
fingerprint, the normalized definition and the schema it was last committed
with (`engine.tableMeta`, written into every commit record so it survives
checkpoint retention). `engine.decide` compares them and returns one of
`new`, `unchanged`, `schema_grew`, `recompute`, `new_data_only`, `breaking`
or `full_refresh` per table, each with a reason.

The editor shows that verbatim, per node:

| Decision | What the editor says |
| --- | --- |
| `unchanged` | nothing |
| `schema_grew` | "columns added; stored rows stay valid, nothing is rewritten" |
| `recompute` | "recomputed from the history of its inputs; only the difference is written" + the reason, including the lookup-join note the engine already attaches |
| `new_data_only` | "the new definition applies to data from now on" |
| `breaking` | "**needs a full refresh**: " + which column was dropped, renamed or narrowed. The deploy button becomes "Deploy with a full refresh", and the tables that will be rebuilt are listed |
| `full_refresh` | "rebuilt from the beginning of its sources" |

**What must change:** `decide` and `tableMeta` are unexported. The additive
change is one exported entry point in `engine`:

```go
// TableChange is what a deploy would do to one table.
type TableChange struct {
    Table    string
    Decision Decision
    Reason   string
}

// PlanChange compares a compiled pipeline with what the checkpoints under
// url remember, without running anything, and returns one change per table.
func PlanChange(ctx context.Context, url, pipeline string, prog *plan.Program) ([]TableChange, error)
```

It reads the latest commit record (the same read `ReadCheckpoint` already
does) and calls the existing `decide`. No new logic, no new format.

### 9.3 The live swap

**This is the one real gap.** `Engine.Add` refuses once the engine is
running, and `prepareLive` copies `e.defs` when `Run` starts. There is no way
in to a running service; the fixtures in `server/API.md` show the current
answer, which is to restart the service.

But almost all of the machinery is already there, and in the right place:

- the runner **recompiles the definition at the top of every update**
  (`engine/runner.go:443`, `compile(ctx, r.def.p, …)`), so a definition that
  changed between updates is already picked up by the next one;
- `r.def.p` is read only inside an update, in two places
  (`engine/runner.go:426` and `:443`, and `engine/evolve.go:382`, `:451`);
- updates of one pipeline are serialized by `liveRunner.turn`, and
  `planLiveRefresh` already shows how to take the turns of a pipeline and
  everything downstream of it in dependency order.

So the change is:

```go
// Replace gives a running engine a new definition for a pipeline. It takes
// the pipeline's turn and the turns of the pipelines downstream of it, so
// no update is running against the old definition, swaps the definition,
// and returns. The next update compiles the new definition and decides per
// table what it means for the stored data, exactly as a restart would.
func (e *Engine) Replace(ctx context.Context, name string, p Pipeline) error
```

**Exactly-once is kept, and not by adding anything.** A swapped definition
changes nothing about how an epoch commits. The next update is a normal
epoch: the recompute runs in a fresh graph from the start of the recomputed
tables' sources up to the epoch's end offsets, and commits only the
difference with the stored contents, in the epoch's one sync group
(ADR-0011). The offset log marks the epoch as a recompute, so a crash during
it replays the same recompute. A table the change did not touch keeps its
state and its position; its downstream tables change only where recomputed
rows differ. None of that is new code — it is the path `engine/doc.go`
already documents and `engine/acid_test.go` already crash-tests.

What the deploy therefore is, end to end:

1. save the document as a new revision (§10);
2. write the text files (§2.3);
3. `PlanChange`: if anything is `breaking` and the user did not ask for a
   full refresh, stop and show why;
4. `Engine.Replace`;
5. watch the next update on the existing event stream, and show its
   `table_decision` events against the nodes they belong to.

Steps 3 to 5 are also exactly what `stream serve` would do if it watched the
files, so the same code serves a file-first workflow.

---

## 10. Several editors: versioned saves and conflicts

**Revisions.** Every save writes `revisions/<n>.json` and advances the
pipeline's revision counter. Revisions are never rewritten and never reused.
The list of revisions, with who saved each and when, is the editor's history
panel, and any revision can be opened read-only or restored as a new
revision. This is a small number of small files; a retention rule (keep every
revision for 30 days, then one per day) can come later and is not in H8.

**Sessions.** A session is one browser tab. The server knows which sessions
are open on a pipeline and broadcasts, on the event stream, who is editing
and which node each session has selected. That is the whole presence feature:
a coloured outline and a name on a node someone else has open. It costs
nothing and it prevents most conflicts before they happen.

**Conflicts.** An edit carries `base_revision`. For each operation:

- the node it touches has not changed since `base_revision` → applied;
- the node has changed, and the two changes are the same → applied, no
  conflict (idempotent, so a replayed operation after a reconnect is free);
- the node has changed differently → **not applied**, returned as a conflict
  with the node id, the field, what the other editor set and who they are.

The browser shows the conflicting nodes in a strip at the top: *"3 nodes
changed by rina while you were editing"*, with **Take theirs** / **Keep
mine** per node and for all. Taking theirs applies their value; keeping mine
re-sends the operation with the new `base_revision`. Nothing is ever
overwritten silently, which is the requirement.

**Deploy is serialized.** A deploy carries the revision it deploys. If the
pipeline's revision moved since, the deploy is refused with "the document
changed; review the diff again". Two people cannot deploy different documents
at the same moment.

---

## 11. Undo and redo, the keyboard, and big graphs

**Undo.** The edit protocol already gives the unit: an undo entry is the
inverse of a batch of operations. The stack is per session and local, and
each undone batch is sent as an ordinary edit, so another editor sees an undo
as what it is — a change. Undo past a conflict that was resolved against you
stops with a message rather than silently resurrecting your value. A move is
coalesced into one entry per drag; typing in a field is coalesced per 400 ms
of quiet, the same rule as a text editor.

**The keyboard.** Everything the pointer can do, and the list is fixed early
because retrofitting it is how editors end up with a mouse-only core:

| Key | Does |
| --- | --- |
| Tab / Shift+Tab | next / previous node in topological order |
| Arrows | move the selection along the edges (left and right follow the graph; up and down move within a layer) |
| Enter | open the configuration panel, focus its first field |
| Escape | leave the panel, back to the canvas |
| Ctrl+Z / Ctrl+Shift+Z | undo / redo |
| Ctrl+C / Ctrl+V | copy and paste the selection, with the edges between copied nodes |
| Delete | delete the selection |
| Ctrl+K | the command palette: add any node kind, jump to any node, run any action |
| Ctrl+F | search nodes by name, kind, column or error text |
| Ctrl+Enter | validate and show the deploy diff |
| Space + drag, or middle drag | pan |

Every node is a focusable element with a label that reads as
"Filter, amount > 0, 1 error: condition is required", which is the reason §13
does not pick the canvas prototype.

**Big graphs.** The measurements in §13 say a 300-node graph is comfortable
and a 3000-node graph is not, in any of the three technologies. The design
rule that follows: **the renderer materializes only what is in view, plus one
screen of margin.** At 300 nodes that changes nothing (everything is in
view); at 3000 it keeps the cost at the 300-node number, because the viewport
does not grow. Layout runs off the main thread is *not* needed —
`server/ui/js/dag.js`'s layered layout over 300 nodes is already well inside
a frame — but the virtualization is, and it is cheap to write once the
renderer is a pure function of (document, viewport).

**Autosave.** Every edit is already on the server; autosave is a revision
written after 5 seconds of quiet, or on an explicit save, or before a deploy.
A crashed browser loses nothing but its undo stack.

---

## 12. The real-time transport

**Server-Sent Events plus POST, not WebSocket.** Reasons, in order:

1. The standard library has no WebSocket. Writing RFC 6455 by hand (hijack
   the connection, mask, frame, ping, close) is a few hundred lines of
   protocol code in the one place where a protocol bug is a security bug, and
   ADR-0015 rules out taking a module for it without the owner's sign-off.
2. **SSE with replay already exists and is already tested**
   (`server/api.go`, `server/regress_sse_test.go`): ids of
   `<instance>-<seq>`, replay from `Last-Event-ID` over at least the last
   5000 messages, `event: reset` when the client is too far behind or the
   process restarted, `: keepalive` every 15 s, `retry: 3000`. Reconnect
   after a laptop sleeps is the hard part of a live editor, and it is done.
3. The editor's upstream traffic is small and request-shaped: an edit wants a
   reply (the new revision and the validation). A POST gives that with no
   correlation ids and no bespoke request framing over a socket.
4. One editor is one connection, and `EventSource` shares nothing with the
   dashboard's stream only because they are different paths; if connection
   count ever matters, the two streams merge into one with a filter.

The editor adds one endpoint of the existing kind:

```
GET /api/editor/events?pipeline=shop&session=s_3f19[&token=…]
```

with event names `edit` (an operation applied by anyone, with its revision),
`validation` (a generation, for the nodes that changed), `presence` (who is
here and what they have selected), `deploy` (diff accepted, update started,
decisions, finished) and `reset`. `data` is one line of JSON, the same
convention the rest of the API uses.

The one thing SSE cannot do is carry a reply on the same connection, and the
one thing that would want it is a cursor position at pointer rate. The editor
does not send those: presence is per selected node, which changes a few times
a minute.

---

## 13. The canvas: three prototypes, measured

Three throwaway prototypes under `internal/proto/editor/`, served by
`go run ./internal/proto/editor/cmd/canvas` on **127.0.0.1:8093** (8080 is
the owner's, 8081 is the dashboard's). All three share the document model,
the pointer and keyboard handling, the configuration panel, the per-node
error display and the hit test; **only the drawing differs**.

| | A. SVG | B. DOM + CSS transforms | C. Canvas2D |
| --- | --- | --- | --- |
| Node | one `<g>` with rect, text, ports | one `<div>`, moved with `translate3d` | drawn per frame, culled to the view |
| Edge | one `<path>` | one SVG layer below the nodes | an offscreen canvas, rebuilt when the shape or the viewport changes |
| Pan and zoom | one transform on the world group | one transform on the world div | redraw |

Each places, drags, connects and configures nodes, and shows an error on the
node itself (`▲ Keep rows where is required`) as well as on the field.
That is not an assertion: `web/selftest.js` drives real pointer and input
events through the page and checks the result, and all three pass all nine
checks in Edge:

```
place a node from the palette | 25 nodes, last is filter
drag the node                 | moved to 626,508 from 426,388
connect a port to a port      | 31 edges, new edge n1:rows->n25:rows
configure a field from the panel          | condition is "amount > 500"
a connected, configured node has no errors
clearing a required field makes an error  | Keep rows where is required
the error shows on the field              | Keep rows where is required
the error shows on the node               | ▲ Keep rows where is required
ctrl+z undoes the connection              | 31 edges before, 30 after
```

Writing it found a real bug in the shared shell on its first run: the
pending connection stored the node under one key and the code that made the
edge read another, so dragging between two ports made no edge in any of the
three prototypes. A benchmark that only calls the renderer would never have
caught it, which is the argument for the self-test and, later, for H5's
keyboard-only walkthrough.

### 13.1 The numbers

Measured in Edge 158 (Chromium) on Windows 11, 24 cores, device pixel ratio
1, a 164 Hz display (the frame floor is 6.1 ms, not 16.7 ms, and the
measurement uses the floor it observes rather than assuming 60 Hz). Five runs
per scenario, medians of the per-run medians, each prototype in its own
browser process. `performance.now()` is clamped to 100 µs in a page that is
not cross-origin isolated, so every scenario times a batch and divides.

`update` is the work this prototype does to turn a model change into
something paintable, with a forced style-and-layout read inside the
measurement so the browser's own work is counted, not deferred. `frame` is
the gap between animation frames; `late` is the share of frames longer than
1.6 frame floors.

**300 nodes, 406 edges** (what the brief asks for):

| Scenario | SVG | DOM | Canvas2D |
| --- | ---: | ---: | ---: |
| build and render, update | 9.7 ms | 8.0 ms | **1.5 ms** |
| build and render, to first paint | 56.4 ms | 162.2 ms | **5.6 ms** |
| drag one node | 0.2 ms, frame 6.1, late 0 % | 0.2 ms, frame 6.1, late 0 % | 0.4 ms, frame 6.1, late 0 % |
| drag 25 nodes | 0.8 ms, late 0 % | 0.8 ms, late 0 % | **0.4 ms**, late 0 % |
| pan | **0.1 ms**, late 0 % | 0.1 ms, late 1 % | 0.3 ms, late 0 % |
| one node revalidated and redrawn | 0.020 ms | **0.015 ms** | 0.110 ms |
| hit test, per probe | 0.008 ms | 0.008 ms | 0.008 ms |

**1000 nodes, 1360 edges** (where they part):

| Scenario | SVG | DOM | Canvas2D |
| --- | ---: | ---: | ---: |
| build, update / first paint | 45.0 / 71.0 ms | 28.8 / 60.1 ms | **4.4 / 11.2 ms** |
| drag one node | 0.4 ms, late 2 % | 0.5 ms, **late 17 %** | 2.6 ms, late 0 % |
| drag 25 nodes | 1.0 ms, late 2 % | 1.1 ms, **late 36 %** | 2.5 ms, late 0 % |
| pan | **0.1 ms, late 0 %** | 0.1 ms, frame 12.0, **late 51 %** | 2.5 ms, late 0 % |
| one node revalidated | 0.017 ms | 0.020 ms | 0.205 ms |

**3000 nodes, 4143 edges** (where all three stop being pleasant):

| Scenario | SVG | DOM | Canvas2D |
| --- | ---: | ---: | ---: |
| build, update / first paint | 142.0 / 217.4 ms | 107.2 / 156.3 ms | **39.9 / 21.3 ms** |
| drag one node | 1.2 ms, frame 18.2 (55 fps), late 11 % | 1.0 ms, frame 18.2, late 5 % | 33.2 ms, frame 30.4 (33 fps) |
| pan | 0.1 ms, frame 6.1, late 34 % | 0.1 ms, frame 18.2, late 19 % | 32.8 ms, frame 30.4 |
| one node revalidated | 0.040 ms | 0.035 ms | 0.263 ms |

### 13.1.1 What reproduced, and what did not

The suite was run twice, hours apart, on the same machine. Two things to say
before anyone leans on a number above.

**What reproduced, in both passes:**

- At 300 nodes none of the three is under stress: all hold the display's
  refresh rate with no late frames. **The brief's load test does not separate
  them on speed.**
- Canvas2D builds and paints far fastest at every size (6x to 9x on update,
  4x to 10x to first paint).
- Canvas2D is slowest at changing one node, by 5x to 7x, at every size.
- At 1000 nodes DOM drops frames and the others do not: 17–51 % of frames
  late in this pass, 20–44 % in the first, against 0–5 % for SVG and 0 % for
  Canvas2D.
- Canvas2D's per-frame cost grows with the graph: 0.4 ms at 300 nodes,
  2.5 ms at 1000, 33 ms at 3000, because a change redraws everything.
- Hit testing is identical everywhere, because it is shared code, and it is
  0.008 ms per probe at 300 nodes — a linear scan over the nodes is not worth
  indexing until the graph is much larger.

**What did not reproduce:** the *script* time of a DOM pan. It was 2.4 /
7.3 / 21.4 ms in the first pass and 0.1 / 0.1 / 0.1 ms in this one, at the
three sizes. The work did not go away — it moved out of the script and into
the compositor, which is where the late-frame share picks it up (51 % at
1000 nodes in this pass). The lesson is in the design: **for a retained
renderer, the script time is not the cost; the frame interval is.** Where
the two disagree in this file, trust the frame interval.

The first pass is kept at
`internal/proto/editor/results/canvas-prototypes.json`; this pass is
`canvas-prototypes-second.json`.

### 13.2 The choice: SVG

**Pick SVG.** Not because it is fastest — it is not, at build time — but
because it wins where the editor actually spends its time and loses where the
loss is cheap to fix:

1. **The two most frequent interactions are pan/zoom and one-node updates,
   and SVG is best at both where it counts.** A one-node update is 0.020 ms
   at 300 nodes and 0.040 ms at 3000, against Canvas2D's 0.110 and 0.263.
   A pan keeps every frame at 1000 nodes, where DOM drops half of them and
   Canvas2D spends 2.5 ms a frame redrawing.
2. **A node has to be a real element.** Keyboard focus, focus rings, screen
   readers, text selection, and the "every node is focusable and announces
   its errors" requirement of §11 are free in SVG and DOM, and are a
   from-scratch rebuild in Canvas2D — a parallel invisible DOM tree that
   would give back most of Canvas2D's build-time advantage.
3. **Its one weakness has a known fix.** SVG's cost is build time at large
   sizes (142 ms at 3000 nodes). Viewport virtualization (§11) materializes
   only what is on screen, which holds the cost at the 300-node figure
   whatever the graph size. Canvas2D's weakness — a full redraw per change —
   needs dirty rectangles and a cached node layer, which is more code in the
   place where correctness bugs are invisible.
4. **It is the smallest change.** `server/ui/js/dag.js` is already an SVG
   renderer with pan, zoom and a layered layout, in the same plain-module
   style with no build step. ADR-0015 means every line we do not write is a
   line we do not own.

DOM + CSS transforms is rejected. It is never clearly the best at anything
here, and it is the only one that drops frames at 1000 nodes — in both
passes, 17–51 % of them, while its own script time looks small. A thousand
composited `<div>`s cost the browser more than a thousand SVG groups, and
that cost lands after the script has yielded, where it is hardest to see and
impossible to optimize from our side.

Canvas2D is kept in the file as the documented fallback with its measured
numbers, for the day a project turns up with a graph big enough that
virtualized SVG is not enough.

The prototypes are throwaway. They are committed so the numbers can be
re-run, and `internal/proto/editor/` is deleted when H5 lands.

---

## 14. The units

Sizes follow the roadmap: **S** under a day of agent time, **M** one to two
days, **L** more. Each ends in a check that someone else can re-run. The
order is the roadmap's H2–H8, with the small enabling changes pulled to the
front so nothing later is blocked on them.

| # | Unit | Size | Ends in |
| --- | --- | --- | --- |
| **H1** | **This design, and the prototypes** | **M** | **done: `internal/proto/editor/cmd/bindbench` prints the bind table; `cmd/canvas` serves the three prototypes on 8093 and posts their numbers** |
| H2a | `plan.Explain.Columns`: the typed schema per operator (§5) | S | a test that every operator of a compiled medallion pipeline has columns matching its `Schema` string |
| H2b | `engine.PlanChange` and `engine.TableChange`: the compatibility check without running (§9.2) | S | a test that edits a demo pipeline four ways (add a column, widen one, drop one, change a filter) and gets `schema_grew`, `recompute`, `breaking`, `recompute` |
| H2c | `Engine.Replace`: a new definition for a running pipeline (§9.3) | M | a test that swaps a definition between updates under load and checks the next update's decisions, plus a crash test through `internal/crashfs` that a crash during the swap's recompute replays the same recompute |
| H2 | **The pipeline document** (§2): the type, read from text, write to text, stable ids, revisions on disk | L | the byte-identity test over every project in `testdata/` and `examples/`: no edit means no byte changes; one edited field means no *other* byte changes |
| H3 | **The validation service** (§4): the edit protocol, the schema cache, per-node schemas and errors | L | `bindbench` re-run against documents, not generated plans, holding under 100 ms for a 50-node graph; a table test mapping every `BindError` field to a node, field and span |
| H4 | **The node registry** (§7): one entry per kind, forms generated from it | L | the round-trip test: build one node of each kind, compile, print to SQL, parse back, compare the plans |
| H5 | **The canvas** (§11, §13): place, connect, configure, undo, keyboard, virtualization | L | the prototype benchmark re-run against the real canvas at 300 and 3000 nodes, with the 300-node figures no worse than §13's; a keyboard-only walkthrough that creates, connects, configures and deletes a node |
| H6 | **Preview on a sample** (§8) | M | a test that previews each node of the medallion demo, checks the rows against a direct query, and checks that nothing was written and that the source read stayed inside the budget |
| H7 | **Deploy** (§9): diff, check, swap, watch | L | an end-to-end test over the demo: edit, deploy, and assert the next update's decisions, that no row was lost or duplicated across the swap, and that a breaking edit is refused with its reason |
| H8 | **Several editors** (§10): revisions, presence, conflicts | M | a two-session test: concurrent edits to different nodes both land; concurrent edits to one node produce a conflict and nothing is overwritten |
| H9 | *Optional:* comments inside an edited statement (§2.3) | M | the byte-identity test extended to an edited statement that contains comments |
| H10 | *Optional:* `plan.CompiledInput` for exact subset binding (§4.3) | S | the subset path's errors byte-identical to the full path's, on a corpus of broken pipelines |

H2a, H2b and H2c are independent of each other and of H2, and can run in
parallel with it. H9 and H10 are built only if something measured asks for
them.

---

## 15. Risks

1. **The catalog is not on `main`.** H1 assumes `feat/catalog` (`28089f3`)
   lands, because the editor's table pickers, three-level names and column
   lists come from it. Until then the editor would have to read the lake
   itself, which is the thing the catalog exists to stop. *Land G first.*
2. **`Engine.Replace` is the one piece with no precedent.** Everything else
   reuses a tested path. The mitigation is that it changes no commit logic:
   it swaps a field between updates, under the lock the engine already takes
   for a full refresh. The crash test in H2c is what proves it; if it does
   not pass, the fallback is a deploy that restarts the pipeline's runner,
   which costs an idle gap but is already correct.
3. **Wide tables, not big graphs, are the latency risk.** §4's measurement
   says binding is per-column work. A project with 200-column tables and 50
   nodes is the first shape that could pass 100 ms. The service measures its
   own bind time and reports it in the validation reply (`took_ms`); when it
   crosses 50 ms the subset path (§4.3) is the answer and H10 makes it exact.
4. **Comments inside edited statements.** §2.3's rule covers the common case
   and tells the user what it cannot keep. The risk is that a project leans
   on inline comments heavily and the warning becomes noise. H9 removes it,
   at the cost of trivia in the lexer, which touches the one package that
   every fingerprint depends on.
5. **Two front ends for one pipeline.** A user can edit the SQL in their
   own editor while the workspace editor has the document open. The document
   records the hash of the bytes it read; a changed hash means the editor
   reloads from the text and shows the result as an incoming change, the same
   display as another editor's edit (§10). It must never write over a file
   whose hash moved.
6. **Scope.** Track H is eight units and most of them are L. The sequence
   above is ordered so that each one is useful alone: H2 alone gives a
   lossless document and a diff; H3 alone gives live validation in the
   existing dashboard; H5 is the first unit that needs all of them. If the
   track is cut short, it is cut at a working boundary.

---

## Appendix: re-running the measurements

```sh
# bind latency against the real binder
go run ./internal/proto/editor/cmd/bindbench -runs 15

# the three canvas prototypes, and their benchmark
go run ./internal/proto/editor/cmd/canvas
#   http://127.0.0.1:8093/                      the launcher
#   http://127.0.0.1:8093/svg.html              try it by hand
#   http://127.0.0.1:8093/svg.html?bench=1      run and post the numbers
#   http://127.0.0.1:8093/svg.html?selftest=1   drive the interactions and check them
#   …?sizes=300,1000,3000&runs=5&frames=120     the sizes measured above

Run one prototype at a time, each with its own browser profile: three app
windows sharing one profile land in one browser process and their results
get mixed up.
```

The raw results behind §4 and §13 are in
`internal/proto/editor/results/`.
