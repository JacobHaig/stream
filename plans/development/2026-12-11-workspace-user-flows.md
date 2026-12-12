# Workspace user flows: what it means to build, check and run a pipeline

Date: 2026-12-11. This is the experience spec for roadmap track **H**
([the roadmap](2026-12-11-roadmap.md)). It sits beside
[the workspace editor design](2026-12-11-workspace-editor.md), which answers
*can we build it*. This file answers the question before it: **what is the
person doing, and how do they know it worked.**

The owner's words, which set the bar:

> We need to have an understanding of what it actually means for a developer
> to work through these things and what that would look like. How does a user
> know that the data they're getting actually looks good? Can they visualize
> the transformations as it happens? Can we see the input data and the output
> data as it streams along? Edit everything in one place and get a full and
> realistic view of what's going on with the pipelines and running them. If I
> string up a few nodes, add expressions, before I even get to the table, I
> still want to have some knowledge about what's going on, the runs, a
> preview of the data set.

Three agents build against this file next: the canvas and node forms
(`feat/editor-slice`), the data inspector backend, and the visual design
system. §7 names what each owns and where they collide.

Reads first: [the workspace editor design](2026-12-11-workspace-editor.md),
[server/API.md](../../server/API.md), [AGENTS.md](../../AGENTS.md).

Twelve wireframes walk these journeys in a browser:

```sh
go run ./internal/proto/flows/cmd/flows     # from the repo root
open http://127.0.0.1:8095/
```

---

## 0. The one sentence

A pipeline workspace is **one screen with one selection**, and the selection
is always backed by rows the user can see — sampled before deploy, live
during a run, recorded after it. Everything in §2 and §3 follows from that.

Two principles decide every fork below.

**Experience first.** Where showing the user real rows costs the engine work,
the engine does the work. The whole product claim is that you can see your
data; an implementation shortcut that breaks that claim is not a shortcut.

**Waiting is not failing.** An empty landing folder, a node with no input yet
and a table that has never been written are normal states of a pipeline being
built, not errors. The UI has a vocabulary for them (§2.4) because a developer
spends most of their first hour in them.

---

## 1. Where a developer stands today

Measured on 2026-12-11 by running `go run ./examples/run-serve -wait -addr
127.0.0.1:8095` and walking the dashboard in a browser.

**What already exists, and it is more than it looks.**

| Thing | Where | Granularity |
| --- | --- | --- |
| Pipeline list, state, trigger, backlog, success rate | `#/pipelines`, `GET /api/pipelines` ([server/API.md:60](../../server/API.md)) | pipeline |
| A whole run, with spans and a Gantt | `#/update/{p}/{id}`, `GET /api/pipelines/{p}/updates/{id}`, `server/ui/js/gantt.js` | update |
| Pipeline graph with row counts on edges | `#/pipeline/{p}`, `server/ui/js/dag.js` (386 lines, Sugiyama layered layout, SVG, pan and zoom) | **table**, not operator |
| Update history, duration and rows charts | `#/pipeline/{p}`, `GET /api/pipelines/{p}/updates` | update |
| **Per-operator rows in, rows out, time, state bytes** | the table page's **Plan** tab, `GET /api/pipelines/{p}/updates/{id}` → `flows[].operators[]` ([server/API.md:198-240](../../server/API.md)) | **operator**, after commit |
| Stage timings and spans (`plan`, `read`, `compute`, `write`, `checkpoint`) | same, `spans[]` | operator |
| Per-table decision with the engine's reason | `flows[].decision`, table page's **Recompute decisions** tab | table, per update |
| Expectation counts per rule | `flows[].expectations[]`, `observe.Expectations` ([observe/model.go:44](../../observe/model.go)) | rule, **counts only** |
| Table rows, schema, versions, schema history, size per version | `#/table/{p}/{t}` tabs, `GET /api/tables/{p}/{t}` | table version |
| Table rows browsing | **Data preview** tab, `GET /api/tables/{p}/{t}/preview?limit=` (default 100, max 1000) | current snapshot |
| Explain tree and definition SQL | **Plan** tab, `flows[].plan`, `flows[].sql` | table |
| Catalog `catalog.schema.table` with lineage | `#/catalog`, `GET /api/catalog/...` | table |
| Event log with type, level, pipeline and update filters | `#/events`, `GET /api/log` | event |
| Live updates with replay after a disconnect | `GET /api/events`, SSE, ids `<instance>-<seq>`, `Last-Event-ID` replay over ≥5000 messages, `event: reset` | stream |
| Control: run, full refresh, pause, resume, cancel | `POST /api/pipelines/{p}/...` | pipeline |

The surprise, and it reshapes the gap list: **per-operator row counts and
timings already exist for every committed update**. The Plan tab of
`spend_per_customer` reads `aggregate 3 → 2 rows, < 1 µs, state 487 B` today.
What is missing at a node is not the *counts*. It is the *rows*.

**What does not exist at all.**

1. Any way to edit a pipeline. The dashboard is read-only plus five control
   verbs. There is no document, no write path, no validation endpoint.
2. Any rows at a node. Rows exist only for a committed table
   (`GET /api/tables/{p}/{t}/preview`). Nothing shows what enters or leaves a
   filter.
3. Anything live inside an epoch. Operators are reported when the update is
   recorded. While it runs, the client gets `progress`, `flows_done` and
   `flows_total` and nothing else.
4. Per-column statistics. `observe.TableStats`
   ([observe/model.go:643](../../observe/model.go)) and
   `catalog.Stats` ([internal/catalog/catalog.go:179](../../internal/catalog/catalog.go))
   are rows, bytes, files, versions. A repo-wide search for `NullCount`,
   `DistinctCount`, `MinValue`, `ColumnStats` returns nothing.
5. Row provenance. A search for `SourceFile`, `_file_name`, `LineNumber` and
   friends across `source/` and `row/` returns nothing. No row knows where it
   came from.
6. The rows behind an expectation. `observe.Expectations` is three int64s.
7. Run-to-run comparison. Two updates can be read; nothing compares them.

**The front end, as it is.** This decides whether §2 is a retrofit or a new
shell, and the answer is: a new shell.

- **There is no shared state.** `server/ui/js/app.js` (297 lines) has a regex
  route table on `location.hash`; `route()` calls `destroy()` on the old page,
  clears `#content`, and awaits the new page's `mount(ctx)`. Each page keeps
  everything in closure variables. The only thing shared between pages is
  `api.js`'s response cache. **A path change destroys the view.** The one
  selection of §2.1 cannot be bolted on; it is the shell.
- The selected entity lives only in the URL today — path args plus hash query
  params (`?tab=`, `?flow=`, `?view=`). `ctx.setQuery` rewrites the query with
  `history.replaceState` and does *not* remount; a path change always does.
  That is the right instinct and §2.1 generalises it.
- HTML is built with `element`-style helpers, not template strings:
  `h(tag, attrs, ...children)` and `s()` for SVG at `server/ui/js/util.js:8-40`.
  `server/ui/js/components.js` already has `kpi`, `card`, `table`, `tabs`,
  `segmented`, `stateBadge`, `decisionBadge`, `kindChip`, `errorBox`,
  `codeBlock`, **`operatorList`**, `confirmDialog`, `toast` and `controls`.
- **Every event means a full refetch.** One `EventSource('/api/events')` per
  tab; `dispatch()` clears the whole `/api/` cache on every non-metrics event,
  and each page's `liveReloader` re-runs its entire `load()`, throttled to
  1,200 ms. Nothing is applied as a patch. **A per-epoch live tap cannot ride
  that mechanism** — see §7.
- CSS tokens exist for colour but not for space or type. `server/ui/app.css`
  defines `--bg`, `--bg-2`, `--panel`, `--panel-2`, `--panel-hover`,
  `--border`, `--border-strong`, `--text`, `--text-2`, `--muted`, `--faint`,
  `--accent`, `--accent-soft`, `--code-bg`; run states `--ok`, `--running`,
  `--recomputing`, `--queued`, `--waiting`, `--failed`, `--canceled`, `--idle`,
  `--paused`, `--skipped`; kinds `--k-source`, `--k-st`, `--k-mv`, `--k-view`,
  `--k-sink`, `--k-ext`; layers `--l-bronze/silver/gold`; stages
  `--stage-plan/read/compute/write/checkpoint/wait`; a chart palette `--c1`
  to `--c8`; and `--font`, `--mono`, `--radius`, `--radius-sm`, `--sidebar`,
  `--shadow`. **Every size and padding is a literal pixel value.** A
  `--space-*` and `--type-*` scale is the design system's first deliverable.
- Assets are `//go:embed index.html app.css js fixtures` (`server/ui/ui.go:15`),
  served with a content-hash ETag and `Cache-Control: no-cache`, under a CSP of
  `default-src 'self'` — so no CDN and no inline script. A new JS module needs
  no Go change, but any UI change needs a Go rebuild: there is no dev mode.
  `/?fixtures=1` and `/?fixtures=recorded` serve the UI with no server, which
  is how the design system can work without running a pipeline.
- Nothing in the UI is a diff of anything. Schema changes are text lines
  (`compatible: add column "seq" int at 3`). There is no plan diff, no data
  diff, no old/new column pairing and no draft-versus-deployed view.

**The one piece of luck.** `dataflow.Result` already holds every node's
output batch for the epoch in memory:
`func (r *Result) Output(id NodeID) any` returns `r.outputs[id]`
([internal/dataflow/graph.go:151](../../internal/dataflow/graph.go)), filled
for every node by `ExecGiven` ([:189](../../internal/dataflow/graph.go)), and
the runner already reads it at commit time for table nodes only
(`engine/runner.go:1042`). **A live per-node data tap is a sampled read of a
value the engine already computes and then throws away.** That is why G1 in
§6 is sized M and not L, and it is the single highest-value gap in this file.

---

## 2. The information architecture

One screen. Five regions. One selection.

```
┌──────────────────────────────────────────────────────────────────────────┐
│ RUN BAR   shop / ingest · Running · update #18 "new data in orders"      │
│           ▸ Run  ⏸ Pause  ⟳ Full refresh   [Deploy · 3 changes]          │
├────────────┬───────────────────────────────────────────┬─────────────────┤
│            │  ◂ Canvas │ SQL │ Table │ Runs ▸          │                 │
│  RAIL      │                                           │  INSPECTOR      │
│            │                                           │                 │
│  Pipelines │            T H E   S T A G E              │  the selected   │
│   ingest   │                                           │  node:          │
│   reports  │   ┌────┐    ┌──────┐    ┌───────┐         │   fields        │
│            │   │src │───▸│filter│───▸│ orders│         │   schema in/out │
│  Catalog   │   └────┘1550└──────┘1480└───────┘46       │   errors        │
│   main     │                                           │   expectations  │
│    ingest  │                                           │   decision      │
│    reports │                                           │                 │
│            ├───────────────────────────────────────────┤                 │
│  Runs      │  RUN TIMELINE  ●──●──●──◆──●──●──[live]   │                 │
│   #18 ◆    ├───────────────────────────────────────────┤                 │
│   #17      │  DATA PANEL                               │                 │
│   #16 ✕    │  Rows │ Compare │ Profile │ Expectations │ Lineage │ Diff   │
│            │  ┌─────────────────────────────────────┐  │                 │
│            │  │ id  amount  net    │  12 in → 7 out │  │                 │
│            │  └─────────────────────────────────────┘  │                 │
└────────────┴───────────────────────────────────────────┴─────────────────┘
```

### 2.1 The selection is the whole state

```
selection = { pipeline, node, run, epoch, panel, column }
```

Every region renders the selection. **Switching the stage mode never changes
it.** Picking a run on the timeline re-renders the canvas with that run's
numbers and the data panel with that run's rows, and keeps the selected node.
This is the mechanism that makes journey (h) true by construction rather than
by careful wiring, and it is the first thing `feat/editor-slice` should build,
before any node form.

The selection is the URL:

```
#/w/shop/ingest/canvas?node=n_7fb21c&run=18&epoch=3&panel=profile&column=fee
```

Every state is linkable and the back button is coherent. `run=live` is a legal
value and means "follow the running update".

### 2.2 The stage: four modes, one context

| Mode | What it is | Entering it from a node selection |
| --- | --- | --- |
| **Canvas** | the node graph, with live or recorded numbers on every edge | — |
| **SQL** | the pipeline's text files | scrolled to and highlighting that node's statement |
| **Table** | the committed table: rows, schema, versions, expectations | the table the node writes, or the nearest downstream table |
| **Runs** | the timeline expanded: every update, cause, decisions, failures | the selected run highlighted |

Today's `#/table/{p}/{t}` page becomes the **Table** mode with its tabs intact.
Today's `#/pipeline/{p}` becomes **Canvas** plus the run bar. Nothing is
thrown away; it is re-homed so that one screen holds it.

### 2.3 The data panel is always populated

This is the owner's "before I even get to the table". The panel has one shape
and **three sources**, and it always says which one it is showing:

| Source | When | Header reads | Backed by |
| --- | --- | --- | --- |
| `preview` | the node is a draft, or the user pressed Preview | "sample of 2,000 rows from 3 files · nothing written · 0.9 ms ago" | G2 (missing) |
| `tap` | a run is in flight and this node is in it | "live · epoch 14 · sampled 200 of 1,480 rows" with a pip | G1 (missing) |
| `recorded` | a past run is selected on the timeline | "update #17 · epoch 3 · sampled 200 of 1,480 rows" | G1 retention (missing) |
| `committed` | a table node with no run selected | "version 7 · 3,907 rows · snapshot read, capped at 1,000" | **exists**: `GET /api/tables/{p}/{t}/preview` |

One response shape serves all four (§5.1). If the editor's preview and the
inspector's tap ship with different shapes, the UI forks and the panel stops
being one thing. **That is the most expensive conflict in §7.**

Panel tabs:

- **Rows** — the rows at this node's output.
- **Compare** — rows in beside rows out, dropped rows struck through (journey b).
- **Profile** — per-column type, nulls, distinct, min/max, distribution (journey c).
- **Expectations** — per rule: policy, condition, passed/failed/dropped, and the failing rows.
- **Lineage** — one selected row traced down to its input file and line (journey e).
- **Diff** — this run beside the previous one, per column and per count (journeys c, f).

### 2.4 The node state vocabulary

Five states, from the editor design's validation service (§4.2 there), used
identically by the canvas, the rail and the inspector. Each has its own colour
and **its own shape**, so the canvas is readable without colour.

| State | Means | Deploy allowed |
| --- | --- | --- |
| `ok` | binds, schema known | yes |
| `waiting` | an input has no columns yet (`plan.ErrNoColumnsYet`) — an empty landing folder | **yes** |
| `error` | this node is wrong, and the message says where | no |
| `blocked` | an upstream node has an error, so this one could not be checked | no |
| `stale` | a newer validation is in flight | n/a |

`blocked` exists so one broken node does not paint the whole graph red.
`plan.Compile` already distinguishes it with `errUpstream`; the UI must not
collapse it back.

### 2.5 The run timeline

A horizontal strip of runs under the stage, newest at the right, `live` at the
far right. Each run is a dot sized by duration and coloured by state. Dragging
along it scrubs the whole screen through history.

Three marks matter and must be drawn differently from ordinary runs:

- a **definition marker** at the first run after a deploy, so no comparison
  silently crosses a definition change;
- a **failure** mark, which stays visible after later runs succeed;
- a **recompute** mark, where the engine rebuilt a table by difference.

---

## 3. The journeys

Each step is: *what the user does and sees* → *what the system shows back* →
**the doubt that step must answer.** A journey's table then lists what
information each step needs, where it lives, and what the engine or API must
provide, with `EXISTS` citing a file and `MISSING` citing a gap id from §6.

### A. First pipeline: a landing folder to a table, no SQL written by hand

1. **New pipeline.** The user names it `ingest`. The stage opens an empty
   canvas with a single placeholder, "Add a source", and the run bar reads
   *Draft · never deployed · nothing runs until you deploy*.
   → **Am I about to break something by clicking around?**
2. **Add a source.** A picker lists folders under the workspace, each with its
   file count, newest file, total bytes and detected format. The user picks
   `landing/orders/`. The picker reads one file and shows **the first 20 rows
   right there**, with the inferred type per column and the nulls it found in
   the sample.
   → **Is this the right folder, and did it read my file properly?** Answered
   before the node exists.
3. **The source node lands**, selected. The inspector shows path, format,
   inferred schema, and read options. The data panel below holds the sampled
   rows.
   → **What will this node hand downstream?**
4. **Drag from the output port** to empty canvas. A palette appears under the
   cursor: filter, select columns, derive, aggregate, join, AUTO CDC, write to
   table. The user picks **Write to table**. A table node appears pre-named
   `orders`, kind *streaming table*, schema shown greyed as *from upstream*.
   → **What do I have to fill in?** Nothing that can be inferred.
5. **Validation runs on every edit**, under a millisecond. Each node carries
   its state dot. The Deploy button activates and reads *Deploy — creates 1
   table*.
   → **Is what I have valid?** Answered continuously, never on a button press.
6. **Preview, not Deploy.** The user presses Preview on the table node. The
   bounded sample runs through the real operators and the data panel fills,
   headed *over a sample of 3 files, 2,000 rows · nothing written*.
   → **What will actually be in my table?** Answered **before** it exists.
7. **Deploy.** A sheet shows the diff (1 pipeline, 1 table created), the
   per-table decision (`new` — "first run, built from the beginning of
   `landing/orders/`") and the trigger. The user confirms.
   → **What is about to happen to my data?**
8. **The run goes live.** The canvas animates rows along the edges with rising
   counts. On commit the table node reads *3 rows · v1*.
   → **Did it work?** The canvas is the answer; no navigation needed.
9. **Click the table node.** The data panel switches to the committed rows at
   v1, with the column profile beside them.
   → **Is the data really there, and does it match what I previewed?**

| Step | Information needed | Where in the UI | Engine / API |
| --- | --- | --- | --- |
| 2 | folder listing with file count, bytes, newest mtime, format guess | source picker | **MISSING** G13 (folder browse) |
| 2 | inferred schema + sample rows from one file, without creating anything | source picker | **MISSING** G2 (preview); schema inference EXISTS via `source/files` + `plan.SourceSchema` |
| 4 | the node palette with every node kind and its required fields | canvas palette | **MISSING** H4 node registry ([editor design §7](2026-12-11-workspace-editor.md)) |
| 5 | per-node state, schema and errors, under 100 ms | node dots, inspector | **MISSING** H3 validation service; `plan.Compile` + `plan.SourceSchema` EXIST and were measured at 0.75 ms for 50 nodes |
| 6 | sample rows at the table node, nothing written | data panel, `preview` source | **MISSING** G2 |
| 7 | per-table decision for a change not yet applied | deploy sheet | **MISSING** G9 `engine.PlanChange`; `engine.decide` EXISTS unexported (`engine/evolve.go`) |
| 8 | live row counts per edge | canvas | **MISSING** G11 (live counters); post-commit counts EXIST (`flows[].operators[]`) |
| 9 | committed rows + profile | data panel | rows **EXIST** (`GET /api/tables/{p}/{t}/preview`); profile **MISSING** G5 |

**Success criterion.** A developer who has never written stream SQL commits a
table from a landing folder in under three minutes, has seen real rows at
least twice before deploying, and never types SQL.

### B. One expression, and knowing what it does before any table is written

1. **Insert a node on an edge.** The user clicks the `+` on the edge between
   source and table and picks **Filter**.
2. **One field, `condition`,** with autocomplete over *the columns that
   actually reach this node*, typed, plus the scalar function registry. Typing
   `amount > ` offers `amount int`.
   → **What am I allowed to refer to here?** Most errors become impossible.
3. **Validation on each 120 ms pause** returns the node's output schema and
   its errors. A wrong column name is shown at the field, with a caret under
   the offending span and the nearest existing name.
   → **Did I spell it right?**
4. **The data panel, in Compare mode,** shows two tables side by side: rows in
   on the left, rows out on the right, aligned, with the removed rows struck
   through on the left and absent on the right. A bar above reads
   `12 in → 7 out · 5 dropped`.
   → **Does my condition do what I meant?** Answered by rows, not by reasoning
   about the expression.
5. **Click a dropped row.** The panel shows why: the condition evaluated
   against that row's values, `amount(-20) > 0 → false`.
   → **Why did *this* row go?**
6. **Change to a Derive node** adding `net = amount - fee`. Compare now shows
   the same rows with one column added and highlighted, headed
   `net int · 2 nulls introduced`. A warning lands on the node: *2 of 12
   sampled rows get a null here, because `fee` is null*.
   → **Did I just introduce nulls?** Surfaced without being asked for.
7. **The Nulls and types strip** in the inspector lists, per output column:
   type, nulls in the sample, and whether the type changed from the input. A
   widened type (int → double) is flagged.
   → **Did my expression change a type behind my back?**
8. **Nothing has been written.** The panel header says so permanently.
   → **Am I safe to keep experimenting?**

| Step | Information needed | Where in the UI | Engine / API |
| --- | --- | --- | --- |
| 2 | typed columns reaching this node | inspector autocomplete | **MISSING** G8 `plan.Explain.Columns`; `Explain.Schema` EXISTS but is a formatted string (`plan/ops.go`, `schemaText`) |
| 2 | the scalar function registry with signatures | autocomplete | **EXISTS** `plan/funcs_registry.go` |
| 3 | per-node errors with field, span and suggestion | inspector, node badge | `*plan.BindError` carries table, column, input, suggestion, position — **EXISTS**; the node/field mapping is **MISSING** H3 |
| 4 | rows entering and leaving one node, aligned | data panel, Compare | **MISSING** G3 (input-versus-output diff), built on G1/G2 |
| 5 | per-row predicate evaluation | Compare row detail | **MISSING** G4b (why-dropped), small given G3 |
| 6 | nulls introduced, per output column, over the sample | node warning, Compare header | **MISSING** G5 (profiles over a sample) |
| 7 | input type beside output type per column | inspector strip | **MISSING** G8 |

**Success criterion.** The user can state, correctly, how many rows their
expression drops and which columns it adds or retypes, without deploying —
and those numbers match the first real run over the same input, to the row.

### C. "Does this data look right?"

1. **Select a node or a table** and open the data panel's **Profile** tab.
2. **Per column:** type, null count and percentage, distinct count, min and
   max, and a small distribution — a histogram for numbers and dates, the top
   ten values for strings with the rest bucketed as *other*. Computed over the
   sample for a draft node, over the committed version for a table, and
   labelled with which.
   → **Is this column what I think it is?**
3. **Row counts per step** run along the canvas edges and as a compact list in
   the panel: `source 1,550 → filter 1,480 → aggregate 46 → table 46`. The
   largest proportional drop is marked.
   → **Where did my rows go?**
4. **Expectations** lists each rule with its name, policy (`warn`, `drop`,
   `fail`), condition text and passed / failed / dropped for this run.
   Clicking a failing rule opens **the failing rows themselves**, up to a
   retained sample, with the offending column highlighted.
   → **Which rows actually broke the rule?** Today only a count exists, and a
   count is not an answer.
5. **Turn a finding into a check.** Clicking *0 nulls* on a column in the
   profile offers `expect amount IS NOT NULL` with a policy picker. The rule
   lands as a node field and validates like anything else.
   → **How do I keep what I just learned?**
6. **Compare with the previous run.** A toggle adds a delta to every number:
   `rows 46 (+4)`, `nulls in fee 2 (+2)`, `distinct customer_id 18 (0)`; a new
   column is marked new; columns whose profile moved past a threshold sort to
   the top.
   → **Has anything changed since last time?**
7. **The canvas carries the verdict.** A failed expectation or a sharply moved
   profile badges the node, so the user learns there is something to look at
   without opening the panel.
   → **Do I need to look at all?**

| Step | Information needed | Where in the UI | Engine / API |
| --- | --- | --- | --- |
| 2 | per-column null, distinct, min, max, distribution | Profile tab | **MISSING** G5 |
| 3 | rows in and out per operator | canvas edges, panel list | **EXISTS** for a committed update: `flows[].operators[].rows_in/rows_out` ([server/API.md:230](../../server/API.md)) |
| 4 | per-rule counts | Expectations tab | **EXISTS** `flows[].expectations[]`, `observe.Expectations` ([observe/model.go:44](../../observe/model.go)) |
| 4 | the failing rows | Expectations tab | **MISSING** G4 |
| 5 | writing an expectation back into the pipeline | inspector | **MISSING** H2 document + H4 registry |
| 6 | the previous run's counts and profile for the same node | Diff tab | counts **EXIST** per update; profiles **MISSING** G5; the comparison itself **MISSING** G7 |
| 7 | a per-node health verdict | canvas badge | derived from G5 + expectations; **MISSING** G7 thresholds |

**Success criterion.** A user answers "is this right?" from one panel without
writing a query, and can tell a change in the *data* from a change in the
*pipeline*, because the comparison names which run **and which definition**
each side came from.

### D. Watching a running pipeline

1. **The run bar** shows state, trigger, the current update's id and cause
   ("new data in `landing/orders`") and elapsed time.
   → **Is it running, and why did it start?**
2. **The canvas is the live view.** Each edge carries a count that rises
   during the epoch and a flow animation whose speed tracks rows per second,
   capped so it never becomes noise. Each node shows `rows in → rows out` and
   its share of the epoch's time as a thin bar along its lower edge.
   → **Where is the work happening?**
3. **Throughput is read where it is produced:** per source (rows/s and
   bytes/s) and per node (rows over its own time). The slowest node by time
   share is outlined.
   → **What is slow?**
4. **Lag is two different things and the UI separates them.** *Source backlog*
   is input not yet read; *staleness* is time since each table's last commit.
   Both sit on the run bar; backlog also sits on the source node.
   → **Am I behind — and behind on what?**
5. **Drops are drawn where they happen.** A node that drops rows labels its
   outgoing edge `1,480 → 46` with the ratio; rows dropped by an expectation
   get a separate strand labelled `12 dropped by valid_amount`.
   → **Are rows vanishing somewhere I did not intend?**
6. **A failure turns one node red** and the run bar names the stage it reached
   (`read`, `compute`, `write`, `checkpoint`) and the error kind. Everything
   downstream greys to `blocked`, not red.
   → **What failed, and what merely stopped?**
7. **Click any node while the run continues.** The data panel fills with rows
   passing through that node right now, sampled, refreshing per epoch with a
   live pip. A pause button freezes the sample so it can be read.
   → **What is actually flowing?** This is the owner's central ask and the
   single largest missing capability.
8. **On commit the live numbers freeze** into a point on the run timeline. The
   canvas layout does not move, only its numbers, so the user's eye keeps its
   place.
   → **Did this epoch finish, and what did it do?**

| Step | Information needed | Where in the UI | Engine / API |
| --- | --- | --- | --- |
| 1 | state, cause, trigger, elapsed | run bar | **EXISTS** `Pipeline.current_update`, SSE `update` event ([server/API.md:533](../../server/API.md)) |
| 2 | per-edge row counts **during** the epoch | canvas | **MISSING** G11; post-commit counts EXIST |
| 3 | per-source rows/s and bytes/s | source node, run bar | **EXISTS** `sources[].rows_per_sec`, `read_ns` (`observe.SourceRead`, [observe/model.go:53](../../observe/model.go)) |
| 3 | per-node time share | node bar | **EXISTS** post-commit `operators[].time_us`; live **MISSING** G11 |
| 4 | source backlog | source node, run bar | **EXISTS** `Pipeline.backlog`, `stream_source_backlog` |
| 4 | per-table staleness | run bar | **EXISTS** `stream_table_last_commit_timestamp_seconds`, `TableStats.LastCommit` |
| 5 | rows dropped by an expectation, per rule | edge strand | **EXISTS** as counts (`flows[].expectations[].dropped`) |
| 6 | failing stage and error kind | run bar, node | **EXISTS** `error_kind`, stages on `epoch_failed` / `run_failed` ([server/API.md:315](../../server/API.md)) |
| 7 | **live rows at an arbitrary node** | data panel, `tap` source | **MISSING** G1 — and `dataflow.Result.Output(id)` already holds them ([internal/dataflow/graph.go:151](../../internal/dataflow/graph.go)) |

**Success criterion.** With a pipeline running, a user says within ten seconds
which node is slowest, where rows are being dropped, and what a row at any
node looks like — without leaving the canvas.

### E. Debugging a bad row back to the input file and line

1. **The user sees a bad row** — in a table's data panel, in a failing
   expectation's rows, or in a live tap.
2. **Click the row's trace chevron.** The panel splits into a vertical
   **lineage ladder**: one rung per node the row passed through, the table at
   the top and the source file at the bottom.
   → **How did this row get here?**
3. **Each rung shows the row as it was at that node.** The derive rung shows
   before and after with the changed column highlighted; the filter rung shows
   it passed; the aggregate rung shows the group and its members.
   → **Which step made it wrong?**
4. **The bottom rung names the file and the position inside it:**
   `landing/orders/2026-12-11-03.jsonl · line 4,812 · bytes 318,204–318,396`,
   with the **raw text of that line shown verbatim, unparsed**.
   → **What did the machine actually read?** Showing the bytes is what ends
   the argument.
5. **Copy as a test case.** One action writes that input line into a fixture
   folder and offers to re-run the pipeline over just that file in preview.
   → **How do I reproduce this in seconds?**
6. **An aggregated row fans out.** `spent = 150` came from three input rows,
   each listed and each traceable to its own file and line.
   → **Which contributing row is wrong?**
7. **Where provenance is not available, the rung says so.** "Cannot attribute
   past this node in this run; re-run with tracing on." It never guesses.
   → **Can I trust this trace?** Honesty here is the feature's whole
   credibility.

| Step | Information needed | Where in the UI | Engine / API |
| --- | --- | --- | --- |
| 2 | the path of nodes a row passed through | lineage ladder | **MISSING** G6 |
| 3 | the row's value at each node | ladder rungs | **MISSING** G6, built on G1 retention |
| 4 | the source file, line and byte range | bottom rung | **MISSING** G6 — nothing in `source/` or `row/` records it today |
| 4 | the raw bytes of that line | bottom rung | **MISSING** G6b (raw-line read), small once the offset exists |
| 5 | writing a fixture and running a scoped preview | action | **MISSING** G2 + G13 |
| 6 | the input rows behind one aggregate group | ladder fan-out | **MISSING** G6c — needs the aggregate to retain key→contributors, the most invasive part |

**Success criterion.** From any visible bad row the user reaches the exact
input line in at most three clicks and sees its raw text.

### F. Changing a running pipeline

1. **Edit a node of a deployed pipeline.** Edited nodes get a change bar in
   the canvas gutter, as a diff does. The run bar reads *Running · 3 unsaved
   changes*.
   → **Have I changed anything that is live yet?** No. Nothing deploys itself.
2. **The Changes panel** lists the edits in plain words, grouped by node, not
   by file line: *filter `valid`: condition `amount > 0` → `amount > 10`*;
   *added column `net` to `silver`*.
   → **What have I actually changed?**
3. **What this will recompute,** before deploying, per table, in the engine's
   own vocabulary: `unchanged` (nothing), `schema_grew` ("columns added;
   stored rows stay valid, nothing is rewritten"), `recompute` ("rebuilt from
   its inputs' history; only the difference is written"), `new_data_only`,
   `breaking` ("needs a full refresh: column `fee` was dropped"). Each with
   the engine's own reason text, never reworded.
   → **Is this safe, and what will it cost?**
4. **A breaking decision does not block the user.** The button becomes *Deploy
   with a full refresh* and lists exactly which tables are rebuilt and how
   many rows they hold today.
   → **How bad is it?**
5. **Deploy, and the pipeline does not stop.** The run bar shows *swapping*,
   then the next update runs under the new definition. Affected nodes pulse
   while they recompute.
   → **Did I just drop rows on the floor?** The bar's guarantee line says *no
   rows lost or duplicated across the swap* — honest only if exactly-once
   holds through `Engine.Replace`, which is why G10 is gated on a crash test.
6. **A definition marker lands on the run timeline** at the first run after
   the deploy, so no later comparison silently crosses a definition change.
   → **Why did the numbers move — the data or my edit?**
7. **Confirm from rows.** Clicking the changed node shows the previous run's
   output beside this one's, on the same node.
   → **Did my change do what I meant, in production?**

| Step | Information needed | Where in the UI | Engine / API |
| --- | --- | --- | --- |
| 1 | which nodes differ from the deployed revision | canvas gutter | **MISSING** H2 document + revisions |
| 2 | a field-level diff of two documents | Changes panel | **MISSING** H2; trivial given stable node ids |
| 3 | per-table decisions for a change **not yet applied** | deploy sheet, node badges | **MISSING** G9 `engine.PlanChange`; `engine.decide` and `engine.tableMeta` EXIST unexported (`engine/evolve.go`) |
| 4 | rows and size of the tables that would be rebuilt | deploy sheet | **EXISTS** `TableStats` ([observe/model.go:643](../../observe/model.go)) |
| 5 | handing a running engine a new definition | run bar | **MISSING** G10 `Engine.Replace`; `Engine.Add` refuses once running, `prepareLive` copies `e.defs` at `Run` |
| 5 | the recompute happening, per table | canvas pulse | **EXISTS** after the fact: `flows[].decision`, `recomputed` |
| 6 | which definition each run used | timeline marker | **EXISTS** per table: `TableInfo.Fingerprint`, `tableMeta` in each commit record; not surfaced as a run-level marker — **MISSING** G7 |
| 7 | the same node's rows in two runs | data panel, Diff | **MISSING** G1 retention + G7 |

**Success criterion.** A user changes a filter on a live pipeline, sees
exactly which tables are recomputed before confirming, and afterwards proves
from rows that the change took effect — with no manual restart.

### G. A failed run: alert to cause to fix to rerun

1. **The alert arrives where the user is:** a banner in the workspace and a
   red count on the pipeline in the rail. It names the pipeline, the update,
   the **stage** and the **error kind**, not just "failed".
   → **What broke?**
2. **Clicking it lands on the canvas with the failing run selected on the
   timeline** — not on a log page. The failing node is red, its upstreams are
   green with their committed numbers, its downstreams are grey and labelled
   `blocked · waiting on silver`.
   → **What is the blast radius?**
3. **The inspector's Error section** carries the engine's message verbatim,
   the stage reached, the retry count and the epoch. Below it, **the last rows
   that entered the node before it failed**, from the retained tap.
   → **What was it chewing on when it died?** This is what turns a message
   into a diagnosis.
4. **An expectation failure with policy `fail`** lists the rows that broke the
   rule directly, because that is the cause.
   → **Which row killed the run?**
5. **A schema failure** shows the two schemas side by side with the
   incompatible column marked, and names the file that introduced it.
   → **Which input changed under me?**
6. **Fix, and the rerun scope is proposed, not guessed.** Validation goes
   green and the Rerun button offers the right scope from the engine's
   decision: *retry this update* (the input is unchanged) or *deploy and
   recompute `silver`*. It states that the epoch is idempotent and replays to
   the same state.
   → **What do I rerun, and will it double-count?**
7. **The timeline shows the failed run and the successful rerun adjacent,**
   and the banner clears itself.
   → **Is it actually fixed?**

| Step | Information needed | Where in the UI | Engine / API |
| --- | --- | --- | --- |
| 1 | failure with stage and kind, pushed live | banner, rail | **EXISTS** SSE `event` + `run_failed` with `error_kind` and stages ([server/API.md:315](../../server/API.md)) |
| 2 | which node failed, and which are merely blocked | canvas | failing **table** EXISTS (`flows[].state`); failing **operator** **MISSING** G11; `blocked` propagation **MISSING** (UI-side, from the graph) |
| 3 | the engine's message, stage, retries, epoch | inspector | **EXISTS** `error`, `error_kind`, `retries`, `epoch_failed` event |
| 3 | the rows in flight at the failure | inspector | **MISSING** G1 retention — keep the last tap sample of a failed epoch |
| 4 | the rows that broke a `fail` rule | inspector | **MISSING** G4 |
| 5 | the two schemas and the file that changed it | inspector | schema history **EXISTS** (`schema_changes[]`, table Schema tab); **which file** **MISSING** G6 |
| 6 | the correct rerun scope | Rerun button | **MISSING** G9 (to choose between retry and recompute); control verbs EXIST (`POST .../run`, `.../full-refresh`) |

**Success criterion.** From the alert, the user reaches the failing rows in
two clicks, and the rerun scope is proposed by the system rather than chosen
by the user.

### H. Moving between canvas, SQL, table data and run history

1. **One selection** (§2.1) is held by the workspace. Every view renders it.
   → **Will I lose my place?**
2. **Four modes on one strip** — Canvas, SQL, Table, Runs — with a keystroke
   to cycle them.
3. **Canvas → SQL** opens scrolled to the selected node's statement, with that
   statement highlighted. Editing the text updates the canvas; editing a node
   updates the text. The mapping is exact because positions come from the AST.
   → **Is the text really the same thing as the picture?**
4. **SQL → Table,** with a table node selected, shows that table's committed
   rows, schema, versions and expectations — today's table page, re-homed as a
   mode.
   → **What is in there now?**
5. **Table → Runs** expands the timeline: every update with cause, per-table
   decisions, duration, rows and failures. Picking a run **changes the run in
   the selection**, so the canvas re-renders with that run's numbers and the
   data panel with that run's rows. History becomes a dimension, not another
   page.
   → **What did this look like last Tuesday?**
6. **The data panel never closes across a mode switch.** Its tab, its scroll
   position and its selected column survive. If the user was reading the
   profile of `fee`, they still are.
7. **The URL encodes the whole selection,** so every state is linkable.
   → **Can I send this to a colleague?**
8. **Nothing opens a new page.** The catalog is a rail, not a destination:
   clicking a table there sets the selection and switches the mode.

| Step | Information needed | Where in the UI | Engine / API |
| --- | --- | --- | --- |
| 3 | node ↔ statement position mapping | SQL mode | **MISSING** H2 document `source.file` / `source.statement`; AST positions EXIST (`internal/sql/ast`) |
| 4 | table rows, schema, versions, expectations | Table mode | **EXISTS** `GET /api/tables/{p}/{t}` and `/preview` |
| 5 | a run's per-table and per-operator numbers | Runs mode, canvas | **EXISTS** `GET /api/pipelines/{p}/updates/{id}` |
| 5 | a run's rows at a node | data panel | **MISSING** G1 retention |
| 7 | selection in the URL | router | **MISSING** (front end; the current router is hash-based in `server/ui/js/app.js`, 297 lines) |

**Success criterion.** A user starts at a failing run, reads its SQL, inspects
the table it writes, compares it with the previous run and returns to the
canvas — with the same node selected throughout — and can paste a URL that
puts a colleague exactly there.

---

## 4. The node id problem

**This is the contract the three agents must agree on before they write code,
and nothing else in this file matters if they get it wrong.**

There are two node id namespaces and they are not the same:

- the **document** node id, `n_7fb21c`, stable for the life of the node,
  invented by the editor ([editor design §2.2](2026-12-11-workspace-editor.md));
- the **plan operator** id, an `int`, assigned per compile and already in the
  API as `flows[].operators[].id` and `.node` ([server/API.md:230](../../server/API.md)),
  and as `dataflow.NodeID` in the engine.

Every panel in §2.3 is keyed by *a node*. The canvas knows document ids. The
engine only ever knows operator ids. **Someone must own the map, it must be
produced by the compile that the validation service already runs, and it must
be part of the validation response**, because that is the only place both ids
exist at once:

```jsonc
"nodes": {
  "n_7fb21c": { "state": "ok", "operator": 2, "schema": [ … ], "errors": [] }
}
```

The map is also needed in reverse, for a *recorded* run whose document
revision may no longer exist. Every run must therefore record the document
revision it compiled from, so the workspace can resolve a historical operator
id back to a node the user can click. Without that, journey (h) step 5 and
journey (f) step 7 are not buildable.

**Owner: the validation service (H3).** The inspector backend consumes the map
and must not invent its own.

---

## 5. What the engine and API must provide

### 5.1 One rows response, four sources

The single most important interface decision in this file. `preview`, `tap`,
`recorded` and `committed` return the same shape:

```jsonc
{
  "node": "n_7fb21c",          // document id; absent for a committed table
  "operator": 2,               // plan operator id; absent for a committed table
  "source": "tap",             // preview | tap | recorded | committed
  "provenance": {              // what the header must say, never inferred by the UI
    "run": "18", "epoch": 14,
    "sampled": 200, "of": 1480, "truncated": true,
    "files_read": 3, "bytes_read": 245295,
    "wrote_anything": false,
    "computed_at": "2026-12-11T10:04:11Z"
  },
  "schema": [ {"name":"id","type":"int","nullable":true} ],
  "rows":    [ [1, 150, null] ],
  "weights": [ 1 ],            // the zset weight: +1 added, -1 removed
  "dropped": [ {"row": [4, -20, null], "by": "valid_amount", "why": "amount(-20) > 0 → false"} ]
}
```

Three things in it are not negotiable:

1. **`weights`.** The engine is a difference engine; a node's epoch output is
   a set of *changes*, not a snapshot. A UI that shows them as plain rows will
   lie the first time a row is retracted. The panel must render `-1` rows
   distinctly.
2. **`provenance.wrote_anything`.** The user is told, on every panel, whether
   looking cost them anything.
3. **`provenance.truncated` and `of`.** An aggregate over a sample is a
   *sample* aggregate. Showing `count(*)` from a 1% sample without the label
   is a lie the product cannot afford.

### 5.2 Routes the workspace needs

Existing routes are unchanged. New ones, grouped by owner:

```
# inspector backend
GET  /api/inspect/{p}/nodes/{node}/rows?run=&epoch=&limit=&side=in|out|dropped
GET  /api/inspect/{p}/nodes/{node}/profile?run=&epoch=
GET  /api/inspect/{p}/nodes/{node}/compare?run=&epoch=        (in vs out, journey b)
GET  /api/inspect/{p}/diff?from=&to=                          (run vs run, journey c, f)
GET  /api/inspect/{p}/expectations/{rule}/rows?run=
GET  /api/inspect/{p}/rows/{row}/lineage?run=                 (journey e)
POST /api/inspect/{p}/preview                                 (a document, a node, a budget)

# editor
GET  /api/editor/{p}/document
POST /api/editor/{p}/edit
POST /api/editor/{p}/deploy/plan                              (the diff + PlanChange)
POST /api/editor/{p}/deploy
GET  /api/editor/events?pipeline=
GET  /api/browse?path=                                        (the source picker, journey a)
```

The live tap rides the **existing** SSE stream rather than a second one, as a
`tap` event filtered by the client's subscribed node. `server/api.go` already
has replay, keepalive and `event: reset`; a second transport would have to
re-earn all of that.

---

## 6. The backend gaps, in priority order

Priority is **user value per unit of work**, not dependency order. Sizes
follow the roadmap: S under a day of agent time, M one to two days, L more.

| # | Gap | Size | Why it ranks here | Journeys |
| --- | --- | --- | --- | --- |
| **G1** | **Per-node data taps during a run.** Sample each node's epoch output, retain the last N per node per run, serve as `tap` (live) and `recorded` (history). | **M** | The owner's central ask, and the data already exists: `dataflow.Result.Output(id)` holds every node's output for the epoch ([internal/dataflow/graph.go:151](../../internal/dataflow/graph.go)) and the runner already reads it for table nodes (`engine/runner.go:1042`). The work is sampling, bounding memory, and serialization — not computation. | d, b, e, g, h |
| **G2** | **Preview at any node without writing.** Compile a one-table `__preview` pipeline from the node's sub-tree, bound sources with `MaxFilesPerEpoch` / `MaxBytesPerEpoch`, run one epoch into an in-memory sink. | **M** | Makes the canvas useful before anything is deployed — the "before I even get to the table" half of the ask. Fully designed already ([editor design §8](2026-12-11-workspace-editor.md) = H6); every piece exists. | a, b, c, e |
| **G3** | **Input-versus-output at a node.** Tap both sides of one node and align them, with dropped rows marked and, for a predicate, the evaluation that dropped each one. | **M** | Journey (b) is the whole "did my expression do what I meant" story, and it is what turns the canvas from a diagram into a tool. Cheap once G1 and G2 land; alignment is trivial for filter/project and needs a rule per stateful kind. | b, c |
| **G4** | **Expectation failing rows.** Retain up to N rows per rule per run that failed it, with the offending column. | **S** | The smallest gap with the largest credibility payoff: "47 rows failed" is not an answer, and the counts already flow (`observe.Expectations`, [observe/model.go:44](../../observe/model.go)). The rows are in hand at evaluation time. | c, g |
| **G5** | **Column profiles.** Nulls, distinct, min, max and a bounded distribution per column — over a sample for a node, over a committed version for a table. | **M** | Journey (c) rests on it, and it is the only way "does this look right?" is answerable without writing a query. Nothing exists: a repo-wide search for `NullCount`, `DistinctCount`, `ColumnStats` is empty. Exact distinct needs a sketch or an honest "over the sample" label. | c, b, a |
| **G6** | **Row lineage to the source file and line.** A provenance column attached at file sources (file, line, byte range), carried through stateless operators, and a retained key→contributors map for aggregates. | **L** | Journey (e) in full, and the thing a data engineer asks for first when something is wrong. Ranked below the cheaper gaps only because it is genuinely invasive: it touches `source/files`, the row representation and every stateful operator, and it costs bytes per row in flight. Split it: **G6a** stateless lineage to file+line (M), **G6b** raw-line read (S), **G6c** aggregate fan-out (L). | e, g |
| **G7** | **Run-to-run comparison.** Given two update ids, per-node row and time deltas, schema deltas, expectation deltas, profile deltas, and whether a definition change sits between them. | **S–M** | Almost all the data exists per update already (`flows[].operators[]`, `schema_changes[]`, `expectations[]`, `TableInfo.Fingerprint`); this is a comparison service, not new measurement. The definition marker is what stops the UI comparing across an edit and calling it a data change. | c, f, h |
| **G8** | **`plan.Explain.Columns`.** Typed `*row.Schema` per operator beside the existing formatted `Schema` string. | **S** | One field, filled where `Explain` values are made, no behaviour change. It unblocks every node form's column picker, the autocomplete, the type strip in journey (b) and the profile's column types. Already specified as H2a ([editor design §5](2026-12-11-workspace-editor.md)). | b, a, c |
| **G9** | **`engine.PlanChange`.** Export "what would this change do to the stored tables", without running. | **S** | Journey (f) step 3 and journey (g) step 6 both need it, and it is a wrapper: `engine.decide` and `engine.tableMeta` already do the work and are already crash-tested; they are only unexported (`engine/evolve.go`). Specified as H2b. | f, g, a |
| **G10** | **`Engine.Replace`.** Hand a running engine a new definition, swapped between updates while holding that pipeline's turn. | **M** | Journey (f) step 5. The one real gap in the editor design (§9.3): `Engine.Add` refuses once running and `prepareLive` copies `e.defs` at `Run`. The engine already recompiles the definition at the top of every update, so the mechanism is a swap, not a rewrite — but it must land with a `crashfs` test, because the "no rows lost or duplicated" line in the run bar is a promise. | f |
| **G11** | **Live per-operator counters mid-epoch.** Report `rows_in` / `rows_out` / elapsed per operator while the epoch runs, not only when it commits. | **M** | Journey (d) steps 2, 3 and 6: without it, a long epoch is a spinner, and a failure cannot be attributed to an operator. Post-commit counters already exist in exactly the right shape (`flows[].operators[]`), so this is a reporting cadence change, not a new measurement. | d, g |
| **G12** | **Table preview at a version, with a filter and a sort.** | **S** | Journeys (c), (e) and (g) all end at "show me the rows like this one". Today `/preview` is an uncapped-order snapshot read, capped at 1,000 ([server/API.md:375](../../server/API.md)). | c, e, g, h |
| **G13** | **Workspace file browse.** List folders and files under the workspace with count, bytes, newest mtime and a format guess. | **S** | Journey (a) step 2 — the first thing a new user does, and today there is no way to do it in the product at all. | a, e |

**The order to build in,** given the three agents:

1. G8 and G9 first. Both are S, both unblock other people, neither conflicts.
2. G1 and G2 together, to one response shape (§5.1). They are the product.
3. G4 and G13, both S, both finish a journey each.
4. G3, G5, G7.
5. G11, then G10 with its crash test.
6. G6a, G6b; G6c last and only if (e) proves it is wanted.

---

## 7. The three parallel agents: ownership and conflicts

| Agent | Owns | Must not own |
| --- | --- | --- |
| `feat/editor-slice` | the document (H2), the validation service (H3) **including the node↔operator map (§4)**, the node registry (H4), the canvas (H5), and **the shell**: the single selection, the router and the patch-not-refetch rule (§2.1, conflict 8) | the rows response (§5.1) |
| data inspector backend | G1, G2, G3, G4, G5, G7, G12, G13 — the whole data plane, behind one response shape | node ids; it consumes the map, it does not invent one |
| design system | the `--space-*` and `--type-*` scales `app.css` lacks (§1), the data panel's dense table, the null and type badges, the five node states as **colour and shape** (§2.4), the weight `-1` row treatment, the sparkline, the diff gutter, the live pip | — |

**Named conflicts, in the order they will bite.**

1. **Two previews, one panel.** The editor design's preview (§8: build a
   `__preview` pipeline and run an epoch) and the inspector's tap (read the
   running epoch's `Result`) are different mechanisms that fill the same
   panel. If they ship with different response shapes the panel forks into two
   and journey (b) becomes impossible. **Resolution: §5.1 is the contract; the
   inspector owns it; the editor calls it.**
2. **The node id map (§4).** Unowned today. It can only be produced by the
   compile the validation service runs. If the inspector builds its own, the
   two disagree the first time a node is deleted and re-added.
3. **`plan.Explain.Columns` (G8)** is wanted by the editor (forms,
   autocomplete) and the inspector (profile column types). One S-sized change,
   two consumers. **Land it first and separately**, before either builds on a
   local copy.
4. **Ports.** 8080 is the owner's, 8081 the dashboard's, 8093 the editor
   prototypes', 8095 these wireframes'. Any new prototype takes a new port.
5. **`server/` is a hot file.** The roadmap already names `engine/`, `server/`
   and `source/files/` as the collision points. The inspector's routes belong
   in a new `server/inspect.go` and the editor's in `server/editor.go`, with
   `server/server.go` touched once each for registration.
6. **The catalog is not on `main`.** The editor design's §15 risk stands and
   extends to this file: the rail's catalog, three-level names and column
   lists come from `feat/catalog`.
7. **`row=-1` is not a UI detail.** The engine is a difference engine (§5.1).
   The design system must give retractions a treatment, and the inspector must
   send `weights`, or every panel in §2.3 will mislead on the first retraction.
8. **The live-update mechanism will not carry a tap.** Today one SSE event
   clears the whole `/api/` cache and makes the current page re-run its entire
   `load()` (§1). A tap arrives once per epoch, which on a 500 ms trigger is
   twice a second, and it must update *one panel* without refetching the
   pipeline, the updates list and the catalog behind it. **The tap event must
   be applied as a patch to the data panel and must not invalidate the cache.**
   Whoever builds the shell owns that rule; whoever builds the tap must not
   reuse `liveReloader`.

**Two latent bugs found while surveying, neither caused by this work.**

- `api.js:229` reads `d.next_before` for update paging while the server sends
  `before` (`observe/model.go:810`). Nothing pages past the first 50 updates
  today, so it has not shown.
- The metrics page appends live points from an SSE `metrics` event that the
  server never sends: `observe/pubsub.go:17` has only `event`, `update` and
  `pipeline`. The live path works in fixture mode only.

---

## 8. What this file does not settle

- **Multi-user.** Presence and conflicts are designed in the editor file (§10
  there, H8). No journey here covers two people editing at once.
- **Permissions.** Every journey assumes one developer who may deploy.
- **Scheduling and alert routing.** Journey (g) step 1 assumes the alert finds
  the user; where it goes when the user is not in the workspace is the control
  plane's question (track F).
- **How much tap data to retain.** G1 must land with a stated memory bound and
  a measured cost per epoch; the number belongs in that unit's own write-up,
  not guessed here.
