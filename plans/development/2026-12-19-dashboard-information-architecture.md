# Dashboard information architecture: an overview of jobs, and clear levels

- **Status:** Proposal (2026-12-19). Nothing is built. Section 8 lists the
  decisions the owner must make first.
- **Scope:** the dashboard in `server/internal/ui/`: its routes, its
  navigation, what each page is about, and how the dashboard shows the
  levels workspace, pipeline, table, column and update. It does not change
  the engine or the run model.
- **Related plans:** [server and dashboard](2026-12-07-server-observability-dashboard.md)
  (§4.4.1 set the first requirements),
  [workspace user flows](2026-12-11-workspace-user-flows.md) (§2 proposed
  one screen for editing and running; this plan keeps them apart, see
  decision D3), [editor review](2026-12-17-editor-review.md).

## 1. What the owner said

> "I'm a little bit confused by the pipeline view. We have the editor, but
> the editor just shows the available pipelines. The pipeline view should
> show the pipelines. The dashboard should not show pipelines. It should
> show the overall high-level structure of jobs and where they're at —
> high-level stuff. When I click on a pipeline, I can't tell the difference
> between a table and a pipeline. We need more distinction between the
> different layers."

There are three requests in this:

1. A **home page about jobs**: what runs, what waits, what failed, what is
   late, what comes next. Not a list of pipelines.
2. **Each area has one job.** Pipelines shows pipelines. The editor is for
   writing pipelines, not for finding them.
3. **The levels look different.** A pipeline must never look like a table.

A note on words. The owner says "layers". The dashboard already uses
"layer" for bronze, silver and gold (the `BRONZE` and `SILVER` badges on
table nodes). This plan says **level** for workspace, pipeline, table,
column and update, and keeps "layer" for the medallion layers. Decision D6
asks the owner to confirm this.

## 2. How the review was done

- Built `stream` from this branch (`go build -o /tmp/stream-ia ./cmd/stream`).
- Copied `examples/sql-many-pipelines` to `/tmp/ia-demo` and removed its
  `main.go`. It has three pipelines: `ingest` (`orders` streaming table,
  `customers` AUTO CDC table), `reports` (two materialized views that read
  `ingest`'s tables) and `audit` (reads the order files by itself).
- Served it with `stream serve /tmp/ia-demo --addr 127.0.0.1:8093`. Each
  pipeline checks every 10 seconds. A small script added a new order file
  every 25 seconds, so the service ran about 6 updates of each pipeline.
- Opened every sidebar page in Orca's browser at 1440×900 and saved full
  page screenshots in `/tmp/ia-shots/` (not committed):

| File | Route |
|---|---|
| `01-pipelines.png` | `#/pipelines` (also the landing page) |
| `02-pipeline-ingest.png` | `#/pipeline/ingest` |
| `03-pipeline-reports.png` | `#/pipeline/reports` |
| `04-table-orders.png` | `#/table/ingest/orders` |
| `05-update.png` | `#/update/ingest/1` |
| `06-editor-index.png` | `#/editor` |
| `07-editor-canvas.png` | `#/editor/ingest` |
| `08-catalog.png` | `#/catalog` |
| `09-compute.png` | `#/compute` |
| `10-workloads.png` | `#/workloads` |
| `11-metrics.png` | `#/metrics` |
| `12-events.png` | `#/events` |
| `13-settings.png` | `#/pipeline/ingest/settings` |
| `14-catalog-table.png` | `#/catalog/main/ingest/orders` |
| `15-pipelines-light.png`, `16-reports-light.png` | light theme |

- Read `js/app.js` (routes and sidebar), every file in `js/pages/`,
  `js/dag.js` (graph drawing), `js/util.js` (kind labels), `css/tokens.css`,
  `app.css`, `server/API.md`, `observe/model.go` and `server/editor.go`.

## 3. The current state

### 3.1 The shell

The sidebar has three groups and a footer:

- **Workspace:** Pipelines (with a count), Catalog, Editor, Compute.
- **Monitoring:** Workloads (with a running count), Metrics, Event log.
- **Pipelines:** one link for each pipeline, with a state dot.
- Footer: Style guide, address and version.

The top bar has the breadcrumbs, a "Live" status and the theme button. The
brand shows the workspace name (`ia-demo`) under "stream", but nothing in
the page says that this is the workspace level.

### 3.2 Route map

| Route | Page file | What it shows | Level it is about | Mixed or duplicated |
|---|---|---|---|---|
| `#/` and `#/pipelines` | `pipelines.js` | Title "Pipelines"; 6 KPIs (running, failed, rows changed in 1h, update success, source backlog, expectation failures); the graph of pipelines; the table of all pipelines (state, trigger, last update, duration, rows sparkline, backlog, tables) | Workspace (KPIs) and pipeline (graph, list) | It is the home page and the pipeline list at once. The KPIs are workspace health; the rest is pipelines. |
| `#/pipeline/{p}` | `pipeline.js` | Name, state, trigger, compute, path; actions; 6 KPIs; a card **"Pipeline graph"** with the table graph; "Data at a node" inspector; update duration and rows charts; run history; sources; freshness; budget; the configuration as JSON | Pipeline, with tables, updates and sources inside one long page | The card is titled "Pipeline graph", the same as the graph of pipelines on the home page, but it shows tables. |
| `#/pipeline/{p}/settings` | `settings.js` | Trigger, compute, parameters, reading files, tables | Pipeline | Title is only "Settings". |
| `#/update/{p}/{id}` | `update.js` | "Update #1", 10 KPIs, a **"Flow graph"** (the same table graph with this update's numbers), span timeline, flows, events | Update | The graph looks the same as the pipeline's live graph. Nothing says "this is the past". |
| `#/table/{p}/{t}` | `table.js` | Name, kind chip, layer chip; KPIs; tabs Overview, Data preview, Schema, Versions, Expectations, Recompute decisions, Plan; lineage graph | Table (pipeline view) | One of two table pages. |
| `#/catalog` | `catalog.js` | Tree main → schema → table; rows and size; schema list with a Pipeline column | Workspace data | Each schema is one pipeline, so the tree is another list of pipelines. |
| `#/catalog/{c}/{s}/{t}` | `catalogtable.js` | `main.ingest.orders`, kind chip; KPIs; tabs Columns, Sample data, History, Lineage, Details; buttons "Use in editor", "Schema ingest", "Pipeline view" | Table (catalog view) | The second table page. It links to the first with "Pipeline view". |
| `#/editor` | `editorindex.js` | "Pipeline editor"; a name box; "Pipelines in this project" | Workspace (authoring) | A list of pipelines again. |
| `#/editor/{p}` | `editor.js` | The canvas: palette, steps, SQL, changes | Pipeline (authoring) | The sidebar highlights the pipeline `{p}` as if this were its pipeline page. |
| `#/compute` | `compute.js` | Process facts, memory, compute pools with their pipelines | Workspace (system) | Pool usage is useful on a home page too. |
| `#/workloads` | `workloads.js` | Running, queued, waiting, scheduled next, recently finished updates | Workspace (updates) | This is the closest page to "jobs and where they're at", but it is under Monitoring and is not the home page. |
| `#/metrics` | `metrics.js` | Process, state, update, table and source charts | Workspace (system) | Per-pipeline and per-table series again. |
| `#/events` | `events.js` | Event log with filters | Workspace (events) | None. |
| `#/styleguide` | `styleguide.js` | Tokens and components | None | None. |

### 3.3 Where pipelines are listed

A person can find the list of pipelines in **eight** places:

1. the sidebar "Pipelines" group;
2. the Pipelines page graph;
3. the Pipelines page table;
4. the Editor index ("Pipelines in this project");
5. the Catalog tree (one schema per pipeline);
6. the Catalog "Schemas" table (with a "Pipeline" column);
7. the Workloads "Scheduled next" table;
8. the Compute pools "Pipelines" column.

Some of these are correct for their page (Workloads lists pipelines because
updates belong to them). The ones that confuse are 1, 3 and 4: three lists
of the same pipelines with different rules.

- The sidebar list and the Pipelines table come from `GET /api/pipelines`.
- The Editor list comes from `GET /api/editor/pipelines`, which looks only
  at the folders directly under the project folder
  (`internal/editor/project.go`, `Project.Pipelines`). In the demo the
  pipelines are in `pipelines/<name>/`, so the Editor said **"No saved
  pipelines"** while three pipelines ran (`06-editor-index.png`). The
  response was `{"live_pipelines":["audit","ingest","reports"],"pipelines":[]}`.
- Opening `#/editor/ingest` showed an **empty canvas titled "ingest"**
  (`07-editor-canvas.png`). The editor cannot load that pipeline, but it
  does not say so. A save from there would write a new `ingest/ingest.sql`
  next to the running `pipelines/ingest/`. (Not tried; the review changed
  nothing.)
- The pipeline page hides "Edit pipeline" when the path is not `{p}` or
  `{p}/{p}.sql`, and gives no reason. So for this project the two areas do
  not link to each other at all.

### 3.4 Why a pipeline and a table look the same

On the Pipelines page (`01-pipelines.png`) a pipeline is drawn by
`drawPipelineNode` in `js/dag.js`. On the pipeline page (`02`, `03`) a
table is drawn by `drawTableNode`. Side by side:

| Property | Pipeline node | Table node | Source node | External table node |
|---|---|---|---|---|
| Shape | rectangle, radius 8 | rectangle, radius 8 | rectangle, radius 8 | rectangle, radius 8, dashed border |
| Left strip | state colour, 4 px | state colour, 4 px | state colour | state colour |
| Top-left | name only | kind code (`ST`, `MV`, `CDC`) then name | `SRC` then name | `EXT` then name |
| Top-right | state badge (`IDLE`) | layer badge (`BRONZE`) | none | none |
| Size | 236 × 74 | about the same | same | same |
| Card title | "Pipeline graph" | **"Pipeline graph"** | | |
| Canvas | dot grid | dot grid | | |

So the only cue is a small grey code in the corner, and the pipeline node
has no code at all. In the light theme (`15`, `16`) the difference is even
smaller.

More specific problems:

- **The card title is the same at both levels.** "Pipeline graph" is the
  graph of pipelines on `#/pipelines` and the graph of tables on
  `#/pipeline/{p}`.
- **Other pipelines appear as tables.** On `ingest`'s graph the readers
  downstream are drawn as `EXT orders ↘ read by reports` and
  `EXT customers ↘ read by reports`. So `ingest`'s graph shows `orders →
  orders`: the same name twice, once as a streaming table and once as a
  grey table. The thing downstream is really the pipeline `reports`. On
  `reports`' graph the upstream tables are `EXT orders ↗ from ingest`. The
  pipeline boundary is a word in small grey text.
- **Nothing in the breadcrumbs names the level.** `Pipelines / ingest /
  orders` (a table) and `Pipelines / ingest / Update #1` (an update) have
  the same shape. `Catalog / main.ingest / orders` is the same table with
  another path.
- **Headings do not say what the object is.** The pipeline page `h1` is
  `ingest`; the table page `h1` is `orders` plus a chip; the settings page
  `h1` is `Settings`. A pipeline and a table with the same name (common:
  a pipeline `orders` with a table `orders`) have the same heading.
- **The update graph looks like the live graph.** `#/update/ingest/1` is
  titled "Flow graph" and draws the same nodes. Nothing says that it is a
  recorded run and not the current state.
- **Colours collide.**
  - `--kind-streaming-table` (`#1b55cc` / `#6aa8ff`) is almost the same as
    `--accent` (`#1f58d0` / `#6aa8ff`) and `--status-running-solid`. A
    streaming table chip looks like a link and like "running".
  - AUTO CDC tables use `--kind-source` (`app.css`:
    `.kind-source, .kind-auto_cdc`), so the `CDC` chip has the colour of a
    source.
  - `--kind-external`, `--kind-view` and `--status-blocked-solid` are three
    similar greys.
- **Screen readers do not hear the level.** A graph node's `aria-label`
  is `name, status, sub, meta` (`dag.js`). A pipeline node reads
  "ingest, idle, 2 tables · Every 10s, …" without the word "pipeline".

### 3.5 What the landing page shows

`#/` opens the Pipelines page. Its top half (KPIs) is about the
workspace and its bottom half is about pipelines. Things a person
running jobs needs first are on other pages or missing:

| Need | Where it is today |
|---|---|
| What is running now, with progress | Workloads (count only on the landing page) |
| What is queued and why | Workloads; per-row text in the pipeline table |
| What waits for input | Workloads |
| What failed, and the error | the "Failed" KPI (names only), the pipeline table |
| What is late (freshness) | a column in the pipeline table, only if a pipeline declares a bound |
| What runs next | Workloads "Scheduled next" |
| Recent update outcomes across all pipelines | Workloads "Recently finished" |
| Compute pool usage | Compute |
| Budget holds | a KPI, only if a budget is declared |

## 4. How other tools separate the levels (from memory)

This section is from memory, not from a fresh look at each product. The
details may be out of date.

- **Databricks Lakeflow.** "Jobs & Pipelines" is one list of jobs and
  pipelines, with the recent run outcomes of each as small coloured
  squares. A pipeline page shows its **dataflow graph of datasets**
  (streaming tables, materialized views, views), each with a type icon.
  Each run of a pipeline is an **update**; the page has a list of updates,
  and selecting one shows that update's graph, its event log and the
  details of each flow. Tables open in Catalog Explorer, which has a
  separate page per table with columns, sample data, history and lineage.
  The Lakeflow Pipelines Editor is a separate place for writing the code,
  with the graph beside the files.
- **Dagster.** The **Overview** page has a timeline of runs, jobs, and
  the health of assets. The **asset graph** is the definition: it draws
  assets, and it can collapse them into **group** boxes, so a group and an
  asset look different. **Runs** are a separate list; a run page has a
  Gantt chart of its steps. "What exists" (assets) and "what happened"
  (runs) are never on the same graph style.
- **Airflow.** The home page is the **DAG list**: one row per DAG, with
  the state of its recent runs as coloured circles. A DAG page has the
  **grid view** (columns are DAG runs, rows are tasks) and the **graph
  view**. A **DAG run** and a **task instance** are separate objects with
  their own pages. Newer versions add a dashboard with health and run
  statistics, and an assets (datasets) view that links DAGs by data.

What they share:

1. A home page about **runs and health**, not about the structure.
2. The **definition** (graph of datasets or tasks) and the **runs** are
   separate views, often with a different style.
3. A container (pipeline, group, DAG) and its items (tables, assets,
   tasks) are drawn differently.
4. The editor or code is a separate place.

## 5. The proposed information architecture

### 5.1 The levels and their names

| Level | What it is | Page | Icon (new, 16 px) |
|---|---|---|---|
| Workspace | the project folder `stream serve` runs | Overview | a house over a stack |
| Pipeline | a folder of SQL (or a Go pipeline) | Pipeline page | the current "Pipelines" nav glyph: three boxes joined |
| Table | a streaming table, materialized view, AUTO CDC table, view or sink | Table page | a grid of cells; the kind chip says which kind |
| Column | a column of a table | a panel on the table page | a single vertical bar |
| Source | a file folder, Kafka topic, Delta table or manual rows | a row on the pipeline page | an inlet (an arrow into a tray) |
| Update | one run of one pipeline | Update page | a clock with a play arrow |

Each level has exactly one home page. Other pages link to it; they do not
copy it.

### 5.2 Navigation

```
 stream
 ia-demo  · workspace
 ───────────────────
 ⌂  Overview
 OPERATE
 ⧉  Pipelines        3
      ● audit
      ● ingest
      ● reports
 ⏱  Updates           1   (was Workloads)
 ▤  Catalog
 BUILD
 ✎  Editor
 SYSTEM
 ▣  Compute
 ∿  Metrics
 ☰  Event log
 ───────────────────
 Style guide · 127.0.0.1:8093 · version
```

- The pipeline links move **under** the Pipelines item, indented, so the
  sidebar shows that they are inside "Pipelines". There is no second
  "Pipelines" heading. With many pipelines the group shows the failed and
  running ones first and a "Show all" link (decision D5).
- "Workloads" becomes **"Updates"**: every run of every pipeline, running,
  queued, scheduled and finished (decision D2 about the word).
- The Editor is alone in a **Build** group. It is not under "Workspace"
  next to Pipelines.
- The pipeline links are highlighted only on pipeline, table, update and
  settings pages, not on the editor canvas.

### 5.3 Routes

Nested routes make the level visible in the address, and every page
below a pipeline has the pipeline in its path.

| New route | Page | Replaces |
|---|---|---|
| `#/` | **Overview** (new) | `#/` was the Pipelines page |
| `#/pipelines` | Pipelines: the graph of pipelines and the list | same, without the KPIs |
| `#/pipelines/{p}` | Pipeline page (tab Graph) | `#/pipeline/{p}` |
| `#/pipelines/{p}/updates` | Pipeline page (tab Updates) | the "Run history" card |
| `#/pipelines/{p}/tables` | Pipeline page (tab Tables, new list) | none |
| `#/pipelines/{p}/sources` | Pipeline page (tab Sources) | the "Sources" card |
| `#/pipelines/{p}/settings` | Pipeline page (tab Settings) | `#/pipeline/{p}/settings` |
| `#/pipelines/{p}/updates/{id}` | Update page | `#/update/{p}/{id}` |
| `#/pipelines/{p}/tables/{t}` | Table page | `#/table/{p}/{t}` |
| `#/pipelines/{p}/tables/{t}?column={c}` | Table page with the column panel open | the Schema tab |
| `#/updates` | Updates (all pipelines) | `#/workloads` |
| `#/catalog`, `#/catalog/{c}/{s}/{t}` | Catalog | same (see D4) |
| `#/editor`, `#/editor/{p}` | Editor | same |
| `#/compute`, `#/metrics`, `#/events`, `#/styleguide` | same | same |

ADR-0023 says to change routes without shims. The old routes go away in
the same change, and every link in the code moves to the new ones. A
bookmarked old link shows the "Page not found" page, which links to the
Overview (decision D7 if the owner wants redirects).

### 5.4 Overview (the new home page)

The Overview is about **jobs**: updates and health. It shows no pipeline
graph and no table of pipelines. Every name on it is a link into the level
below.

```
WORKSPACE
Overview                                                [Pipelines] [Updates]
ia-demo · 3 pipelines · 6 tables · up 2h 4m

┌Running 1──┬Queued 1──┬Waiting 0─┬Failed 1──┬Late 2────┬Paused 0──┬Healthy 4─┐
│ ingest    │ reports   │           │ billing   │ 2 tables  │           │           │
└───────────┴───────────┴───────────┴───────────┴───────────┴───────────┴───────────┘
  (each tile links to #/pipelines?state=…)

Needs attention                                    Now running
 ✕ billing   update #42 failed 3m ago               ingest  #7  ▓▓▓▓░░ 2/3 flows 4s
   "column fee not found in source…"  [Open]        Queued
 ⚠ orders (ingest) 12m late, bound 10m  [Open]       reports  woken by ingest (orders)
 ⏸ audit held by budget: rows 104% of 1M/day

Coming up                       Recent updates (all pipelines)
 ingest   every 10s  in 4s       ✓ reports #6 upstream commit  15ms  21s ago
 audit    every 10s  in 4s       ✓ ingest  #6 new data         18ms  21s ago
 reports  every 10s  in 5s       ✕ billing #42 schedule        2.1s  3m ago
                                 [All updates →]

Last hour                                        Compute pools
 14 updates · 93% completed · 1 failed           default  1 of no limit · 3 pipelines
 1,204 rows changed · 0 source backlog           batch    0 of 2        · 1 pipeline
 ▮▮▮▮▮▮▮▮▮▮▮▮▮▯ outcomes, oldest → newest          CPU 1.2% · heap 2.5 MB  [Compute →]
```

Sections and their data:

| Section | Data | Already in the API? |
|---|---|---|
| Header (workspace name, counts, uptime) | `GET /api/info` (`name`, `started_at`, `pipelines`), `GET /api/pipelines` (`tables`) | Yes |
| Health tiles (running, queued, waiting, failed, late, paused, held, healthy) | `GET /api/pipelines`: `state`, `paused`, `queued`, `waiting`, `freshness`, `budget.held` | Yes |
| Needs attention | `GET /api/pipelines`: `error`, `last_update`, `freshness[]` (level, table, age, bound, cause), `budget`, `sources` read errors are in the detail only | Mostly. Source read errors need `GET /api/pipelines/{p}` per pipeline, or a count on the summary (gap G1) |
| Now running and queued | `GET /api/workloads`: `running[]` (update, flows, progress), `queued[]`, `waiting[]` | Yes |
| Coming up | `GET /api/workloads`: `scheduled[]` | Yes |
| Recent updates | `GET /api/workloads`: `recent[]` (at most 20) | Yes |
| Last hour (counts, success, rows) | `GET /api/pipelines`: `history[]` (at most 30 per pipeline) | Yes, but 30 updates of a 10-second pipeline cover only 5 minutes (gap G2) |
| Compute pools | `GET /api/compute`: `pools[]` (`running`, `max_concurrent_updates`, `pipelines`), CPU and heap | Yes |

The page refreshes from the live feed with `liveReloader`, the same as
the other pages, and reads the three endpoints at once.

### 5.5 Pipelines

`#/pipelines` lists and shows pipelines, and only pipelines.

- **Header:** eyebrow "WORKSPACE", title "Pipelines", counts.
- **Filter:** the name box and state chips (All, Running, Failed, Late,
  Paused). The Overview tiles link here with `?state=`.
- **"Pipeline dependencies" graph:** the graph of pipelines, drawn in the
  *pipeline style* (5.8). Edges are labelled with the names of the tables
  that cross (`orders, customers`), not only "2 tables".
- **"All pipelines" table:** as today. The workspace KPIs move to the
  Overview.

`#/pipelines/{p}` shows one pipeline. The long page becomes tabs, so the
page holds one level at a time:

| Tab | What it holds |
|---|---|
| **Graph** (default) | "Tables in ingest": the table graph in the *table style* (5.8), with this pipeline's frame, and the "Data at a node" inspector under it |
| **Updates** | every update of this pipeline: duration and rows charts, the list |
| **Tables** (new) | one row per table: kind chip, layer chip, rows, last commit, freshness, expectations, link to the table page |
| **Sources** | the sources table |
| **Settings** | today's settings page |
| **Definition** | the configuration, and "Open in editor" or why it cannot be edited (5.7) |

The header stays above the tabs: eyebrow "PIPELINE", name, state, trigger,
compute, "reads from" and "read by" links, and the actions (Run now,
Pause, Full refresh, Run with…).

### 5.6 Updates, tables and columns

- **Update page** (`#/pipelines/{p}/updates/{id}`): eyebrow "UPDATE · of
  pipeline ingest", title "Update #6", state. The graph is titled "What
  update #6 did" and has a **recorded** banner with the start time. The
  canvas uses `--surface-sunken` instead of the dot grid, so a past run
  does not look like the live graph. "Newer" and "Older" stay.
- **Updates page** (`#/updates`): today's Workloads page, renamed, plus
  filters by pipeline and state and "load older".
- **Table page** (`#/pipelines/{p}/tables/{t}`): eyebrow "TABLE ·
  Streaming table · in pipeline ingest", title `orders`, layer chip. The
  lineage graph uses the table style with the pipeline frame.
- **Column panel:** a side panel opened by `?column=amount` from the
  Schema tab: eyebrow "COLUMN", type, nullability, and its lineage from
  `GET /api/lineage/{p}/{t}/trace?column=` and `.../impact?column=`. The
  column is the lowest level and gets no page of its own.

### 5.7 The editor's role

The Editor is for **writing** pipelines. It does not show run state.

- The index page becomes **"Pipeline files"**: one row per SQL pipeline
  the editor can open, with "last saved", "changes not deployed" and
  "Open". It shows no state dot, trigger or last update; those live on
  the pipeline page.
- A running pipeline the editor **cannot** open (a folder of several
  files, a Go pipeline, a path the editor does not read) is listed under
  "Not editable here", with the reason, and links to its pipeline page.
- `#/editor/{p}` for a name that is a running pipeline the editor cannot
  load shows that message, not an empty canvas.
- The pipeline page always shows an "Edit" button: enabled, or disabled
  with the reason in its title and in the Definition tab.
- The editor header says **"EDITING · pipeline ingest"** with a pencil
  icon, and the canvas uses the editor's own step nodes (already distinct:
  palette colours, step shapes). The sidebar does not highlight the
  pipeline while the canvas is open.

### 5.8 Visual language for levels

Rules:

1. **Shape and icon say the level. Colour says the state or the kind.**
   A level is never shown by colour alone.
2. **Every page heading names its level** in an eyebrow above the `h1`:
   `WORKSPACE`, `PIPELINE`, `TABLE · Materialized view`, `UPDATE · of
   pipeline reports`, `EDITING · pipeline ingest`. The eyebrow has the
   level icon. `document.title` includes the level: `orders · Table ·
   ingest · stream`.
3. **Breadcrumbs start at the workspace and carry the level icon** of each
   part: `⌂ ia-demo / ⧉ ingest / ▦ orders`. The crumb's accessible name
   includes the level ("Pipeline ingest").
4. **Accent blue is for interaction only** (links, selection, focus) and
   the running state. No kind uses it.

Two graph styles:

| | Pipeline style (graph of pipelines) | Table style (graph of tables in a pipeline) |
|---|---|---|
| Node shape | a **stacked card**: two offset outlines behind the card, radius 12, wider (260 × 88) | a flat card, radius 4, narrower (220 × 64) |
| Node header | pipeline icon, name, state badge | kind chip (`ST`, `MV`, `CDC`, `VIEW`, `SINK`), name, layer chip |
| Node body | trigger; last update (`#6 completed · 15 ms · 21s ago`); a row of small kind chips for its tables (`2 ST · 1 CDC`) | rows, duration, decision or expectation badge |
| Source | not drawn | a **notched tray**: the left edge cut in, `SRC` and an inlet icon |
| Other pipelines' tables | not drawn | inside a **dashed frame** labelled with the pipeline icon and name (`⧉ ingest`), linking to that pipeline. Upstream frames on the left, downstream on the right |
| A downstream reader | | drawn as a small **pipeline chip** (`⧉ reports`), not as a table named `orders` |
| This pipeline | | its tables sit inside a solid frame labelled `⧉ ingest` |
| Edges | thick (2 px), labelled with the table names that cross | thin (1.25 px), labelled with rows moved |
| Canvas | plain `--surface-panel` | dot grid (live) or `--surface-sunken` (an update) |
| Legend | "Pipeline" with the stacked shape, and the states | the kinds, "Source", "Other pipeline", and the states |
| `aria-label` | "Pipeline ingest, idle, 2 tables, every 10 seconds, …" | "Streaming table orders, in pipeline ingest, completed, …" |

Colour token changes, all in `css/tokens.css` and checked by
`internal/tools/contrast` in both themes:

- Add `--kind-auto-cdc` and stop sharing `--kind-source` for AUTO CDC.
- Move `--kind-streaming-table` away from `--accent`. One choice: keep blue
  for the accent and the running state, and give streaming tables a cyan
  that is still clearly apart from the source teal. The exact values need
  the contrast gate and the owner's eye (decision D8).
- Make `--kind-view` and `--kind-external` clearly apart from each other
  and from `--status-blocked-solid`, or draw external tables only as
  frames (above), so `--kind-external` is used less.
- Add `--level-frame` (a border colour for the pipeline frames) and
  `--level-frame-bg` (a faint fill), both from existing neutrals with
  `color-mix`, so no new hue is needed.

The style guide gets a **"Levels"** section that shows each level's
icon, eyebrow, breadcrumb, node shape and graph style in both themes.

## 6. API gaps

The Overview and the new pages can be built from today's API. These gaps
make them better; none blocks Phase 2.

| Gap | What | Where | Needed by |
|---|---|---|---|
| G1 | A count of sources with a read error on each pipeline summary (`source_errors`) | `observe/model.go` `Pipeline`, `server/API.md` | Overview "Needs attention" without one request per pipeline |
| G2 | Update outcome counts over a time window (`?since=`) for the workspace, or a longer `history` | a new `GET /api/overview` or `GET /api/workloads?since=` | Overview "Last hour" when pipelines run often |
| G3 | The kinds of each pipeline's tables on the summary (`table_kinds: {"streaming_table": 1, "auto_cdc": 1}`) | `observe/model.go` `Pipeline` | Pipeline-style node body |
| G4 | For each live pipeline, whether the editor can open it and why not (`editable`, `reason`) | `server/editor.go` `handleEditorPipelines`, `internal/editor/project.go` | Editor index and the pipeline page "Edit" button |
| G5 | `GET /api/pipelines?state=` is not needed: the filter stays in the browser | none | |

G1, G2 and G3 change `observe/`, and G4 changes `server/`. Another agent
edits `server/` and `schedule/` now; these changes wait for that work or
go to its owner.

## 7. Implementation plan

Each phase is one reviewable PR. Each one keeps both themes, the narrow
layout (the sidebar in a dialog under 960 px) and fixture mode working,
and runs `make check` (which includes the contrast gate).

### Phase 1: the level vocabulary

Make every page say its level, with no change to routes or layout.

- `js/components.js`: add `levelIcon(level)` (workspace, pipeline, table,
  column, source, update, editor) and `pageHead({ level, title, chips,
  sub, actions })`, which draws the eyebrow, icon and `h1`.
- `js/app.js`: `ctx.setCrumbs` takes `{ label, href, level }`. It draws the
  icon, adds the level to the accessible name and to `document.title`, and
  starts every trail with the workspace (`api.INFO.name`).
- Every page in `js/pages/`: use `pageHead` and give each crumb a level.
  Card titles change: on `pipelines.js` "Pipeline graph" → "Pipeline
  dependencies"; on `pipeline.js` "Pipeline graph" → "Tables in {p}"; on
  `update.js` "Flow graph" → "What update #{id} did". `settings.js` title
  "Settings" → eyebrow "PIPELINE · ingest", title "Settings".
- `js/dag.js`: put the level and kind in each node's `aria-label`.
- `css/tokens.css`, `app.css`: `--kind-auto-cdc`; the new streaming-table
  colour; `.kind-auto_cdc` uses its own token. `internal/tools/contrast/pairs.go`:
  add the new pairs.
- `js/pages/styleguide.js`: the "Levels" section.
- Tests: a new `tests/levels.html` and `tests/levels.js` that mount each
  page against the hand-made fixtures and check that each has an eyebrow
  with a level and a breadcrumb that starts at the workspace.

### Phase 2: Overview and navigation

- New `js/pages/overview.js` (5.4). It reads `api.info()`,
  `api.pipelines()`, `api.workloads()` and `api.get('/api/compute')`.
- `js/app.js`: `ROUTES` maps `#/` to the Overview; `NAV` gets "Overview"
  first and the Build and System groups; the pipeline links move under
  the Pipelines item; "Workloads" is renamed (route `#/updates`, D2);
  `parse()` defaults to `/`; "Page not found" links to the Overview.
- `index.html`: remove the separate "Pipelines" heading; the pipeline nav
  sits inside the main nav.
- `js/pages/pipelines.js`: remove the KPIs; add state chips that read
  `?state=`.
- `js/pages/workloads.js` → `js/pages/updates.js`, with filters.
- Fixtures (`fixtures/api/`): add a failed pipeline with an error, a late
  table (`freshness`), a held budget, `compute` on each pipeline and
  `pools` in `compute.json`. Re-record `fixtures/api/recorded/` with
  `STREAM_RECORD_FIXTURES=1 go test ./server -run TestRecordFixtures`.
- Tests: `tests/overview.html` and `tests/overview.js` check the tiles
  against the fixtures, that each tile links to `#/pipelines?state=…`,
  and that the page has no pipeline graph. Extend `tests/dashboard.js`
  timing to include the Overview.

### Phase 3: the pipeline-level graph

- `js/dag.js`: a new `drawPipelineNode` (stacked card, icon, kind row)
  and per-style options in `renderDAG` (`style: 'pipelines' | 'tables'`)
  for edge width, canvas and legend.
- `js/pages/pipelines.js`: edge labels with table names; pass the style.
- The kind row needs G3. Until G3 lands, the node shows the table count
  as today.
- Tests: `tests/canvas.js` (or a new `tests/graph-styles.js`) checks that
  the two styles draw different node shapes and legends.

### Phase 4: the table-level graph with pipeline frames

- `js/dag.js`: `layout()` accepts groups (this pipeline, each upstream
  pipeline, each downstream pipeline). Upstream groups take the left
  columns, this pipeline the middle, downstream readers the right. Draw a
  frame per group with its label. Sources get the notched shape.
- `js/pages/pipeline.js` (`graphOf`): put `external` nodes in the group of
  their pipeline; replace downstream `EXT {table} read by {p}` nodes with
  one pipeline chip per reading pipeline, linked to it.
- `js/pages/table.js` and `js/pages/update.js`: use the same groups; the
  update graph uses the recorded canvas.
- Data: `GET /api/pipelines/{p}` graph nodes (`kind`, `pipeline`,
  `direction`) and `links` from `GET /api/pipelines` already have what is
  needed.
- Tests: layout tests for groups (no node outside its frame, frames do
  not overlap) and the timing in `tests/dashboard.js` for a 100-table
  graph, since `layout()` is on the hot path
  ([dashboard performance](2026-12-17-dashboard-performance.md)).

### Phase 5: nested routes and the pipeline page tabs

- `js/app.js`: the routes in 5.3; remove the old ones; change every
  `href` that builds `#/pipeline/`, `#/table/` or `#/update/` (in
  `components.js` `pipelineLink`, `updateLink`, and the pages).
- `js/pages/pipeline.js`: tabs Graph, Updates, Tables, Sources, Settings,
  Definition; the tab is part of the route. `settings.js` mounts inside
  the Settings tab.
- The new Tables tab reads the graph nodes from `GET /api/pipelines/{p}`
  and `GET /api/tables/{p}/{t}` only for the rows on screen, or uses the
  catalog schema (`GET /api/catalog/{c}/{s}`), which already has rows and
  size per table.
- `js/pages/table.js`: the column panel (`?column=`), from
  `GET /api/lineage/{p}/{t}` and `.../trace` and `.../impact`.
- Fixtures: the hand-made `pipelines/*.json` and `tables/` already cover
  the tabs; add lineage fixtures for one table.
- Tests: a route table test that each route in 5.3 mounts the right page
  with the right level; keyboard tests for the tabs (arrow keys, focus).

### Phase 6: the editor's role

- Needs G4 in `server/editor.go` and `internal/editor/project.go`: list
  each live pipeline with `editable` and a `reason`.
- `js/pages/editorindex.js`: "Pipeline files" and "Not editable here".
- `js/pages/editor.js`: the "EDITING" header; the message for a live
  pipeline it cannot load; no sidebar highlight
  (`app.js` `highlightPipelineNav` skips `nav === 'editor'`).
- `js/pages/pipeline.js`: the "Edit" button always shows, enabled or with
  a reason.
- Tests: Go tests for G4 in `server/editor_test.go`; a UI test that the
  editor index shows no run state.

### Phase 7 (optional): one table page

Only if the owner chooses it (D4). `#/catalog/{c}/{s}/{t}` resolves the
table and shows the same table page as `#/pipelines/{p}/tables/{t}`, with
the catalog breadcrumb. `catalogtable.js` tabs (Columns, Sample data,
History, Lineage, Details) merge into `table.js` tabs. This is the largest
change and the most likely to need its own design pass.

### Accessibility, for every phase

- Level icons are `aria-hidden`; the level is in the text (eyebrow,
  crumb name, `aria-label`).
- Shapes are never the only cue: every node has a text kind or level.
- New colours pass the contrast gate in both themes; frames have a
  visible label, not only a fill.
- The stacked-card shadows and the pulse respect
  `prefers-reduced-motion` (`css/components.css` already has the block).
- Tabs follow the ARIA tabs pattern, and the tab is in the URL so the
  back button works.

## 8. Decisions for the owner

| # | Decision | Recommendation |
|---|---|---|
| D1 | Is the home page the Overview (jobs and health), with Pipelines one click away? | Yes. |
| D2 | The word for a run of a pipeline in the navigation: "Updates" (the API and Lakeflow word), "Runs", or "Jobs" (the owner's word). | "Updates", with the subtitle "every run of every pipeline". "Jobs" is not used anywhere in the API. |
| D3 | The [user-flows plan](2026-12-11-workspace-user-flows.md) §2 joined editing and running into one screen. This plan keeps the Editor separate and links both ways. | Keep them separate now; revisit when the editor can open every pipeline. |
| D4 | One table page or two (pipeline view and catalog view). | One, in Phase 7, after Phases 1 to 6. |
| D5 | Keep the pipeline links in the sidebar? | Keep them, nested under Pipelines; show at most 10, failed and running first. |
| D6 | "Level" for workspace, pipeline, table, column and update; "layer" only for bronze, silver and gold. | Yes. |
| D7 | Old routes (`#/pipeline/…`, `#/table/…`, `#/update/…`, `#/workloads`): remove (ADR-0023) or redirect. | Remove; "Page not found" links to the Overview. |
| D8 | The new colours for streaming tables and AUTO CDC. | Pick from two or three candidates in the style guide that pass the gate. |
| D9 | The API additions G1 to G4, which touch `observe/` and `server/`. | G4 first (it fixes a real gap), then G3; G1 and G2 when the Overview is in use. |

## 9. Other findings

- **The editor cannot see pipelines in `pipelines/<name>/`.** It lists
  only folders directly under the project folder. With
  `examples/sql-many-pipelines` it said "No saved pipelines" while three
  ran, and `#/editor/ingest` opened an empty canvas with the name of a
  running pipeline. This is part of why the editor and the pipeline view
  feel unconnected. Phase 6 and G4 address it.
- **Pipeline names in tables do not look like links.** `.tbl .name a` uses
  `--text-primary` (`css/components.css`), so on Workloads the pipeline
  names look like plain bold text until hovered. Phase 1 can give these
  links an underline on focus and the pipeline icon.
