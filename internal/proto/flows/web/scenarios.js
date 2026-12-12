// The wireframe scenarios, one per screen, read by workspace.js.
//
// Each scenario is data only. Everything a screen shows comes from here, so
// the renderer stays one function and the screens stay comparable. The
// numbers are invented; the shapes are the ones the flows doc specifies.

export const SHOP_PIPELINES = [
  { name: "ingest", state: "ok" },
  { name: "reports", state: "ok" },
];

const SCAN_ROWS = [
  ["1001", "1", "150", "2.50", "2026-12-11T03:14:02Z"],
  ["1002", "2", "80", "1.20", "2026-12-11T03:14:08Z"],
  ["1003", "1", "-20", "null", "2026-12-11T03:15:44Z"],
  ["1004", "3", "45", "0.90", "2026-12-11T03:16:01Z"],
  ["1005", "2", "0", "null", "2026-12-11T03:16:30Z"],
];

const ORDER_SCHEMA = [
  { name: "order_id", type: "int" },
  { name: "customer_id", type: "int" },
  { name: "amount", type: "int" },
  { name: "fee", type: "double" },
  { name: "seen_at", type: "timestamp" },
];

const TIMELINE_HEALTHY = [
  { id: "14", state: "ok" },
  { id: "15", state: "ok" },
  { id: "16", state: "recomputing" },
  { id: "17", state: "ok" },
  { id: "18", state: "live", sel: true },
];

export const SCENARIOS = {
  // ---------------------------------------------------------------- A ----
  "a-pick": {
    journey: "A",
    title: "Pick a landing folder, and see its rows before the node exists",
    doubt: "Is this the right folder, and did it read my file properly?",
    pipeline: "ingest",
    runbar: {
      state: "draft",
      label: "Draft",
      why: "never deployed · nothing runs until you deploy",
      buttons: [{ label: "Deploy", disabled: true }],
    },
    mode: "canvas",
    nodes: [{ id: "placeholder", x: 300, y: 150, kind: "ghost", kindLabel: "+", name: "Add a source", sub: "click, or drag a folder here", state: "waiting" }],
    edges: [],
    timeline: [],
    inspector: { title: "Nothing selected", sub: "pick a node on the canvas", blocks: [{ type: "info", text: "A draft pipeline runs nothing. You can place nodes, preview rows and look at profiles without writing a byte." }] },
    panel: null,
    overlay: {
      kind: "picker",
      title: "Add a source",
      sub: "folders under the workspace · nothing is created until you confirm",
      picks: [
        { path: "landing/orders/", meta: "412 files · 38.4 MiB · newest 4m ago · jsonl", on: true },
        { path: "landing/customers/", meta: "6 files · 211 KiB · newest 2d ago · csv" },
        { path: "landing/returns/", meta: "0 files · empty · format unknown" },
      ],
      sampleTitle: "First 20 rows of landing/orders/2026-12-11-03.jsonl",
      sampleProv: "read 1 of 412 files · nothing written",
      schema: ORDER_SCHEMA,
      rows: SCAN_ROWS,
      nulls: "fee: 2 of 5 sampled rows are null",
      actions: [{ label: "Cancel" }, { label: "Add source", kind: "primary" }],
    },
  },

  "a-preview": {
    journey: "A",
    title: "Preview the table before it exists",
    doubt: "What will actually be in my table?",
    pipeline: "ingest",
    runbar: {
      state: "draft",
      label: "Draft",
      why: "never deployed · 2 nodes · validated 0.9 ms ago",
      buttons: [{ label: "Preview", kind: "" }, { label: "Deploy — creates 1 table", kind: "primary" }],
    },
    mode: "canvas",
    nodes: [
      { id: "src", x: 120, y: 130, kind: "source", kindLabel: "SRC", name: "orders_files", sub: "landing/orders/", state: "ok" },
      { id: "orders", x: 430, y: 130, kind: "table", kindLabel: "ST", name: "orders", sub: "streaming table · never written", state: "ok", sel: true },
    ],
    edges: [{ from: "src", to: "orders", label: "5 rows" }],
    timeline: [],
    inspector: {
      title: "orders",
      sub: "streaming table · n_90ab44 · operator 1",
      blocks: [
        { type: "fields", fields: [{ label: "Name", value: "orders" }, { label: "Kind", value: "streaming table" }, { label: "Location", value: "(default)" }] },
        { type: "heading", text: "Output schema" },
        { type: "schema", columns: ORDER_SCHEMA.map((column) => ({ ...column, tag: "from upstream" })) },
        { type: "info", text: "Nothing is required here that could be inferred. Deploy creates the table; until then it does not exist." },
      ],
    },
    panel: {
      tab: "rows",
      source: "preview",
      prov: "sample of 5 rows from 1 of 412 files · nothing written · 0.9 ms ago",
      content: { type: "rows", schema: ORDER_SCHEMA, rows: SCAN_ROWS, weights: [1, 1, 1, 1, 1] },
    },
  },

  "a-deploy": {
    journey: "A",
    title: "Deploy: what is about to happen to my data",
    doubt: "What is about to happen to my data?",
    pipeline: "ingest",
    runbar: { state: "draft", label: "Draft", why: "deploying", buttons: [] },
    mode: "canvas",
    nodes: [
      { id: "src", x: 120, y: 130, kind: "source", kindLabel: "SRC", name: "orders_files", sub: "landing/orders/", state: "ok" },
      { id: "orders", x: 430, y: 130, kind: "table", kindLabel: "ST", name: "orders", sub: "streaming table", state: "ok", sel: true },
    ],
    edges: [{ from: "src", to: "orders", label: "5 rows" }],
    timeline: [],
    inspector: { title: "orders", sub: "streaming table · n_90ab44", blocks: [] },
    panel: null,
    overlay: {
      kind: "deploy",
      title: "Deploy ingest",
      sub: "1 pipeline added · 1 table created · trigger: every 500ms",
      decisions: [
        { table: "orders", decision: "new", reason: "first run, built from the beginning of landing/orders/ (412 files, 38.4 MiB)" },
      ],
      note: "Nothing downstream reads this table yet.",
      actions: [{ label: "Cancel" }, { label: "Deploy", kind: "primary" }],
    },
  },

  // ---------------------------------------------------------------- B ----
  "b-compare": {
    journey: "B",
    title: "One expression, and knowing what it does before any table is written",
    doubt: "Does my condition do what I meant?",
    pipeline: "ingest",
    runbar: {
      state: "draft",
      label: "Draft",
      why: "3 nodes · validated 0.8 ms ago · nothing written",
      buttons: [{ label: "Preview" }, { label: "Deploy — 2 changes", kind: "primary" }],
    },
    mode: "canvas",
    nodes: [
      { id: "src", x: 60, y: 140, kind: "source", kindLabel: "SRC", name: "orders_files", sub: "landing/orders/", state: "ok", flow: "→ 12 rows" },
      { id: "filt", x: 300, y: 140, kind: "op", kindLabel: "FILTER", name: "valid", sub: "amount > 0", state: "ok", sel: true, flow: "12 → 7 rows" },
      { id: "derive", x: 540, y: 140, kind: "op", kindLabel: "DERIVE", name: "net", sub: "net = amount - fee", state: "ok", flow: "7 → 7 rows" },
      { id: "orders", x: 780, y: 140, kind: "table", kindLabel: "ST", name: "orders", sub: "streaming table", state: "ok" },
    ],
    edges: [
      { from: "src", to: "filt", label: "12" },
      { from: "filt", to: "derive", label: "7 · 5 dropped", cls: "drop" },
      { from: "derive", to: "orders", label: "7" },
    ],
    timeline: [],
    inspector: {
      title: "valid",
      sub: "filter · n_7fb21c · operator 2",
      blocks: [
        {
          type: "expr",
          label: "Condition",
          value: "amount > ",
          suggestions: [
            { name: "amount", type: "int", on: true },
            { name: "fee", type: "double" },
            { name: "order_id", type: "int" },
            { name: "abs(x)", type: "→ int" },
          ],
        },
        { type: "heading", text: "Nulls and types" },
        {
          type: "typestrip",
          columns: [
            { name: "order_id", type: "int", nulls: 0 },
            { name: "amount", type: "int", nulls: 0 },
            { name: "fee", type: "double", nulls: 2, bad: true },
            { name: "net", type: "int", nulls: 2, bad: true, tag: "new" },
          ],
        },
        { type: "warn", text: "2 of 12 sampled rows get a null in net, because fee is null." },
      ],
    },
    panel: {
      tab: "compare",
      source: "preview",
      prov: "sample of 12 rows from 1 of 412 files · nothing written · 0.8 ms ago",
      content: {
        type: "compare",
        counts: { in: 12, out: 7, dropped: 5 },
        schemaIn: ORDER_SCHEMA.slice(0, 4),
        schemaOut: ORDER_SCHEMA.slice(0, 4).concat([{ name: "net", type: "int", isNew: true }]),
        rows: [
          { in: ["1001", "1", "150", "2.50"], out: ["1001", "1", "150", "2.50", "147"] },
          { in: ["1002", "2", "80", "1.20"], out: ["1002", "2", "80", "1.20", "78"] },
          { in: ["1003", "1", "-20", "null"], why: "amount(-20) > 0 → false" },
          { in: ["1004", "3", "45", "null"], out: ["1004", "3", "45", "null", "null"] },
          { in: ["1005", "2", "0", "null"], why: "amount(0) > 0 → false" },
        ],
      },
    },
  },

  // ---------------------------------------------------------------- C ----
  "c-profile": {
    journey: "C",
    title: "Does this data look right? Column profiles, against the previous run",
    doubt: "Is this column what I think it is, and has it moved?",
    pipeline: "ingest",
    runbar: { state: "ok", label: "Idle", why: "update #17 completed 3m ago · every 500ms", buttons: [{ label: "Run now" }, { label: "Pause" }] },
    mode: "canvas",
    nodes: [
      { id: "src", x: 60, y: 140, kind: "source", kindLabel: "SRC", name: "orders_files", sub: "landing/orders/", state: "ok", flow: "→ 1,550" },
      { id: "filt", x: 300, y: 140, kind: "op", kindLabel: "FILTER", name: "valid", sub: "amount > 0", state: "ok", flow: "1,550 → 1,480" },
      { id: "agg", x: 540, y: 140, kind: "op", kindLabel: "AGG", name: "per_customer", sub: "sum(amount) BY customer_id", state: "ok", flow: "1,480 → 46", badge: "profile moved" },
      { id: "orders", x: 780, y: 140, kind: "mv", kindLabel: "MV", name: "spend", sub: "materialized view", state: "ok", sel: true, flow: "46 → 46" },
    ],
    edges: [
      { from: "src", to: "filt", label: "1,550" },
      { from: "filt", to: "agg", label: "1,480 · 70 dropped", cls: "drop" },
      { from: "agg", to: "orders", label: "46" },
    ],
    timeline: [{ id: "14", state: "ok" }, { id: "15", state: "ok" }, { id: "16", state: "ok" }, { id: "17", state: "ok", sel: true }],
    inspector: {
      title: "spend",
      sub: "materialized view · n_c31f02 · operator 1",
      blocks: [
        { type: "heading", text: "Rows per step" },
        { type: "steps", steps: [{ name: "orders_files", rows: "1,550" }, { name: "valid", rows: "1,480", drop: "−70" }, { name: "per_customer", rows: "46", drop: "−1,434", big: true }, { name: "spend", rows: "46" }] },
        { type: "info", text: "The biggest proportional drop is the aggregate, which is expected: it groups 1,480 rows into 46." },
      ],
    },
    panel: {
      tab: "profile",
      source: "committed",
      prov: "version 7 · 3,907 rows · compared with update #16",
      compare: true,
      content: {
        type: "profile",
        columns: [
          { name: "customer_id", type: "int", nulls: 0, distinct: "18", range: "1 – 44", bars: [4, 9, 14, 11, 7, 5, 3, 2], delta: "" },
          { name: "spent", type: "int", nulls: 0, distinct: "41", range: "0 – 9,840", bars: [18, 12, 7, 4, 3, 2, 1, 1], delta: "+4 rows" },
          { name: "fee", type: "double", nulls: 2, nullPct: "4.3%", distinct: "29", range: "0.10 – 12.40", bars: [2, 6, 11, 9, 6, 4, 2, 1], delta: "+2 nulls", bad: true },
          { name: "tier", type: "string", nulls: 0, distinct: "3", range: "gold, silver, bronze", bars: [14, 19, 13], delta: "new column", isNew: true },
        ],
      },
    },
  },

  "c-expect": {
    journey: "C",
    title: "Expectations, and the rows that broke them",
    doubt: "Which rows actually broke the rule?",
    pipeline: "ingest",
    runbar: { state: "ok", label: "Idle", why: "update #17 completed 3m ago · 1 expectation failing", buttons: [{ label: "Run now" }] },
    mode: "canvas",
    nodes: [
      { id: "filt", x: 160, y: 140, kind: "op", kindLabel: "FILTER", name: "valid", sub: "amount > 0", state: "ok", flow: "1,550 → 1,480" },
      { id: "orders", x: 470, y: 140, kind: "table", kindLabel: "ST", name: "orders", sub: "streaming table", state: "ok", sel: true, flow: "1,480 → 1,468", badge: "12 dropped" },
    ],
    edges: [{ from: "filt", to: "orders", label: "1,480 · 12 dropped by valid_fee", cls: "drop" }],
    timeline: [{ id: "15", state: "ok" }, { id: "16", state: "ok" }, { id: "17", state: "ok", sel: true }],
    inspector: {
      title: "orders",
      sub: "streaming table · n_90ab44",
      blocks: [
        { type: "heading", text: "From the profile" },
        { type: "info", text: "fee has 2 nulls in this version. Turn that into a check:" },
        { type: "suggestrule", text: "expect fee IS NOT NULL", policies: ["warn", "drop", "fail"] },
      ],
    },
    panel: {
      tab: "expectations",
      source: "recorded",
      prov: "update #17 · epoch 3 · counts exact, rows sampled",
      content: {
        type: "expectations",
        rules: [
          { name: "has_order_id", policy: "fail", cond: "order_id IS NOT NULL", passed: "1,480", failed: "0", dropped: "0" },
          { name: "valid_fee", policy: "drop", cond: "fee >= 0", passed: "1,468", failed: "12", dropped: "12", failing: true, schema: ORDER_SCHEMA.slice(0, 4), rows: [["1003", "1", "-20", "-1.00"], ["1021", "4", "90", "-0.50"], ["1044", "2", "15", "-2.25"]], badColumn: 3 },
        ],
      },
    },
  },

  // ---------------------------------------------------------------- D ----
  "d-live": {
    journey: "D",
    title: "Watching a running pipeline, with rows at a node while it runs",
    doubt: "What is actually flowing, and where is the work happening?",
    pipeline: "ingest",
    runbar: {
      state: "running",
      label: "Running",
      why: 'update #18 · "new data in landing/orders" · epoch 14 · 1.8 s elapsed',
      lag: "backlog 38 files · orders stale 2 s",
      buttons: [{ label: "Cancel" }, { label: "Pause" }],
    },
    mode: "canvas",
    nodes: [
      { id: "src", x: 50, y: 150, kind: "source", kindLabel: "SRC", name: "orders_files", sub: "38 files behind", state: "ok", flow: "→ 1,550", rate: "2,539 rows/s", time: 0.42 },
      { id: "filt", x: 285, y: 150, kind: "op", kindLabel: "FILTER", name: "valid", sub: "amount > 0", state: "ok", flow: "1,550 → 1,480", time: 0.08, sel: true },
      { id: "agg", x: 520, y: 150, kind: "op", kindLabel: "AGG", name: "per_customer", sub: "sum(amount)", state: "ok", flow: "1,480 → 46", time: 0.55, slow: true, rate: "2,693 rows/s" },
      { id: "orders", x: 755, y: 150, kind: "mv", kindLabel: "MV", name: "spend", sub: "writing…", state: "ok", flow: "46 → 46", time: 0.12 },
    ],
    edges: [
      { from: "src", to: "filt", label: "1,550", cls: "live" },
      { from: "filt", to: "agg", label: "1,480 · 70 dropped", cls: "drop" },
      { from: "agg", to: "orders", label: "46", cls: "live" },
    ],
    timeline: TIMELINE_HEALTHY,
    inspector: {
      title: "valid",
      sub: "filter · n_7fb21c · operator 2",
      blocks: [
        { type: "heading", text: "This epoch" },
        { type: "fields", fields: [{ label: "Rows in → out", value: "1,550 → 1,480" }, { label: "Time share", value: "8% of compute" }, { label: "State", value: "stateless" }] },
        { type: "heading", text: "Slowest node" },
        { type: "warn", text: "per_customer is 55% of this epoch's compute time (2,693 rows/s)." },
      ],
    },
    panel: {
      tab: "rows",
      source: "tap",
      live: true,
      prov: "live · epoch 14 · sampled 5 of 1,480 rows at valid · nothing written",
      pause: true,
      content: { type: "rows", schema: ORDER_SCHEMA, rows: SCAN_ROWS, weights: [1, 1, -1, 1, 1] },
    },
  },

  // ---------------------------------------------------------------- E ----
  "e-lineage": {
    journey: "E",
    title: "A bad row, back to the input file and line",
    doubt: "What did the machine actually read?",
    pipeline: "ingest",
    runbar: { state: "ok", label: "Idle", why: "tracing a row of update #17", buttons: [{ label: "Copy as a test case" }] },
    mode: "canvas",
    nodes: [
      { id: "src", x: 50, y: 150, kind: "source", kindLabel: "SRC", name: "orders_files", sub: "landing/orders/", state: "ok" },
      { id: "filt", x: 285, y: 150, kind: "op", kindLabel: "FILTER", name: "valid", sub: "amount > 0", state: "ok" },
      { id: "agg", x: 520, y: 150, kind: "op", kindLabel: "AGG", name: "per_customer", sub: "sum(amount)", state: "ok" },
      { id: "orders", x: 755, y: 150, kind: "mv", kindLabel: "MV", name: "spend", sub: "materialized view", state: "ok", sel: true },
    ],
    edges: [
      { from: "src", to: "filt", label: "1,550", cls: "trace" },
      { from: "filt", to: "agg", label: "1,480", cls: "trace" },
      { from: "agg", to: "orders", label: "46", cls: "trace" },
    ],
    timeline: [{ id: "15", state: "ok" }, { id: "16", state: "ok" }, { id: "17", state: "ok", sel: true }],
    inspector: {
      title: "Tracing one row",
      sub: "spend · customer_id=1 · spent=9,840",
      blocks: [
        { type: "info", text: "The row is traced through every node that produced it. Where a node cannot attribute it, the rung says so rather than guessing." },
        { type: "fields", fields: [{ label: "Run", value: "#17" }, { label: "Epoch", value: "3" }, { label: "Contributors", value: "3 input rows" }] },
      ],
    },
    panel: {
      tab: "lineage",
      source: "recorded",
      prov: "update #17 · epoch 3 · lineage retained for this run",
      content: {
        type: "lineage",
        rungs: [
          { who: "spend", kind: "materialized view · n_c31f02", what: "customer_id=1, spent=<hl>9,840</hl>", hit: true },
          { who: "per_customer", kind: "aggregate · n_a11f03", what: "group customer_id=1 ← 3 rows: 150, 9,710, −20", hit: true, fan: [
            { what: "order_id=1001 amount=150", file: "landing/orders/2026-12-11-03.jsonl", line: "4,810" },
            { what: "order_id=1017 amount=<hl>9,710</hl>", file: "landing/orders/2026-12-11-03.jsonl", line: "4,812", bad: true },
            { what: "order_id=1003 amount=−20", file: "landing/orders/2026-12-11-03.jsonl", line: "4,815" },
          ] },
          { who: "valid", kind: "filter · n_7fb21c", what: "passed: amount(9710) > 0 → true" },
          { who: "orders_files", kind: "source · n_1a0c22", what: "landing/orders/2026-12-11-03.jsonl · line 4,812 · bytes 318,204–318,396", source: true,
            raw: '{"order_id":1017,"customer_id":1,"amount":9710,"fee":0.4,"seen_at":"2026-12-11T03:14:55Z"}' },
        ],
        unknown: "",
      },
    },
  },

  // ---------------------------------------------------------------- F ----
  "f-deploy": {
    journey: "F",
    title: "Changing a running pipeline: diff, decisions, live swap",
    doubt: "Is this change safe, and what will it cost?",
    pipeline: "ingest",
    runbar: {
      state: "running",
      label: "Running",
      why: "3 unsaved changes · nothing deployed yet",
      buttons: [{ label: "Discard" }, { label: "Deploy — 3 changes", kind: "primary" }],
    },
    mode: "canvas",
    nodes: [
      { id: "src", x: 50, y: 150, kind: "source", kindLabel: "SRC", name: "orders_files", sub: "landing/orders/", state: "ok" },
      { id: "filt", x: 285, y: 150, kind: "op", kindLabel: "FILTER", name: "valid", sub: "amount > 10", state: "ok", changed: true, sel: true },
      { id: "agg", x: 520, y: 150, kind: "op", kindLabel: "AGG", name: "per_customer", sub: "sum(amount)", state: "ok" },
      { id: "orders", x: 755, y: 150, kind: "mv", kindLabel: "MV", name: "spend", sub: "materialized view", state: "ok", changed: true },
    ],
    edges: [
      { from: "src", to: "filt", label: "1,550" },
      { from: "filt", to: "agg", label: "1,480" },
      { from: "agg", to: "orders", label: "46" },
    ],
    timeline: TIMELINE_HEALTHY,
    inspector: {
      title: "Changes",
      sub: "3 edits against revision 173",
      blocks: [
        { type: "changes", items: [
          { node: "valid", text: "condition amount > 0 → amount > 10" },
          { node: "spend", text: "added column net" },
          { node: "spend", text: "dropped column fee" },
        ] },
        { type: "warn", text: "Dropping fee is a breaking change for spend. Deploy is still allowed, with a full refresh." },
      ],
    },
    panel: null,
    overlay: {
      kind: "deploy",
      title: "Deploy ingest",
      sub: "3 changes · the pipeline keeps running · the swap happens between updates",
      decisions: [
        { table: "orders", decision: "recompute", reason: "rebuilt from its inputs' history; only the difference is written (filter valid changed)" },
        { table: "spend", decision: "breaking", reason: "needs a full refresh: column fee was dropped. spend holds 3,907 rows today and will be rebuilt from the beginning of its sources." },
        { table: "customers", decision: "unchanged", reason: "" },
      ],
      note: "No rows are lost or duplicated across the swap. The first update after the deploy is marked on the run timeline, so later comparisons do not silently cross a definition change.",
      actions: [{ label: "Cancel" }, { label: "Deploy with a full refresh", kind: "danger" }],
    },
  },

  // ---------------------------------------------------------------- G ----
  "g-failure": {
    journey: "G",
    title: "A failed run: from the alert to the rows it died on",
    doubt: "What broke, what is the blast radius, and what do I rerun?",
    pipeline: "ingest",
    banner: { text: "<b>ingest update #18 failed</b> in stage <b>compute</b> · error kind <b>expectation</b> · 2 retries · 4m ago", action: "Open" },
    runbar: {
      state: "failed",
      label: "Failed",
      why: "update #18 · epoch 14 · failed in compute · kind: expectation",
      buttons: [{ label: "Retry this update" }, { label: "Deploy and recompute spend", kind: "primary" }],
    },
    mode: "canvas",
    nodes: [
      { id: "src", x: 50, y: 150, kind: "source", kindLabel: "SRC", name: "orders_files", sub: "read 1,550 rows", state: "ok", flow: "→ 1,550" },
      { id: "filt", x: 285, y: 150, kind: "op", kindLabel: "FILTER", name: "valid", sub: "amount > 0", state: "ok", flow: "1,550 → 1,480" },
      { id: "agg", x: 520, y: 150, kind: "op", kindLabel: "AGG", name: "per_customer", sub: "expectation has_fee failed", state: "error", sel: true, flow: "1,480 → —" },
      { id: "orders", x: 755, y: 150, kind: "mv", kindLabel: "MV", name: "spend", sub: "waiting on per_customer", state: "blocked" },
    ],
    edges: [
      { from: "src", to: "filt", label: "1,550" },
      { from: "filt", to: "agg", label: "1,480" },
      { from: "agg", to: "orders", label: "blocked" },
    ],
    timeline: [{ id: "15", state: "ok" }, { id: "16", state: "ok" }, { id: "17", state: "ok" }, { id: "18", state: "failed", sel: true }],
    inspector: {
      title: "per_customer",
      sub: "aggregate · n_a11f03 · operator 2",
      blocks: [
        { type: "heading", text: "Error" },
        { type: "err", msg: 'expectation has_fee failed for 12 row(s) in table spend (policy: fail)', stage: "compute", kind: "expectation", retries: "2", epoch: "14" },
        { type: "heading", text: "Rerun scope" },
        { type: "info", text: "The input is unchanged, so retrying this update replays the same epoch. The epoch is idempotent: it converges to the same state and cannot double-count." },
      ],
    },
    panel: {
      tab: "expectations",
      source: "recorded",
      prov: "update #18 · epoch 14 · the rows in flight when it failed",
      content: {
        type: "expectations",
        rules: [
          { name: "has_fee", policy: "fail", cond: "fee IS NOT NULL", passed: "1,468", failed: "12", dropped: "0", failing: true, schema: ORDER_SCHEMA.slice(0, 4), rows: [["1003", "1", "-20", "null"], ["1005", "2", "0", "null"], ["1061", "7", "32", "null"]], badColumn: 3 },
        ],
      },
    },
  },

  // ---------------------------------------------------------------- H ----
  "h-sql": {
    journey: "H",
    title: "Canvas to SQL, with the same node still selected",
    doubt: "Is the text really the same thing as the picture?",
    pipeline: "ingest",
    runbar: { state: "running", label: "Running", why: "update #18 · node valid selected in every mode", buttons: [{ label: "Pause" }] },
    mode: "sql",
    nodes: [
      { id: "src", x: 50, y: 150, kind: "source", kindLabel: "SRC", name: "orders_files", sub: "landing/orders/", state: "ok" },
      { id: "filt", x: 285, y: 150, kind: "op", kindLabel: "FILTER", name: "valid", sub: "amount > 0", state: "ok", sel: true },
      { id: "agg", x: 520, y: 150, kind: "op", kindLabel: "AGG", name: "per_customer", sub: "sum(amount)", state: "ok" },
      { id: "orders", x: 755, y: 150, kind: "mv", kindLabel: "MV", name: "spend", sub: "materialized view", state: "ok" },
    ],
    edges: [
      { from: "src", to: "filt", label: "1,550" },
      { from: "filt", to: "agg", label: "1,480" },
      { from: "agg", to: "orders", label: "46" },
    ],
    timeline: TIMELINE_HEALTHY,
    sql: {
      file: "pipelines/ingest/orders.sql",
      lines: [
        "-- the landing folder, watched every 500ms",
        "CREATE STREAMING TABLE orders",
        "AS SELECT order_id, customer_id, amount, fee",
        "   FROM STREAM read_files('landing/orders/')",
        "   WHERE amount > 0;",
        "",
        "CREATE MATERIALIZED VIEW spend AS",
        "  SELECT customer_id, sum(amount) AS spent",
        "  FROM STREAM(orders) GROUP BY customer_id;",
      ],
      highlight: [4],
    },
    inspector: {
      title: "valid",
      sub: "filter · n_7fb21c · orders.sql statement 1",
      blocks: [
        { type: "expr", label: "Condition", value: "amount > 0", suggestions: [] },
        { type: "info", text: "Editing the text updates the canvas; editing the node updates the text. Positions come from the AST, so the mapping is exact." },
      ],
    },
    panel: {
      tab: "rows",
      source: "tap",
      live: true,
      prov: "live · epoch 14 · the panel did not close when the mode changed",
      content: { type: "rows", schema: ORDER_SCHEMA.slice(0, 4), rows: SCAN_ROWS.map((row) => row.slice(0, 4)), weights: [1, 1, -1, 1, 1] },
    },
  },

  "h-runs": {
    journey: "H",
    title: "Run history as a dimension, not another page",
    doubt: "What did this look like last Tuesday, and can I send it to a colleague?",
    pipeline: "ingest",
    runbar: { state: "ok", label: "Viewing #16", why: "scrubbed back 2 runs · the canvas shows that run's numbers", buttons: [{ label: "Back to live" }] },
    mode: "runs",
    nodes: [
      { id: "src", x: 50, y: 150, kind: "source", kindLabel: "SRC", name: "orders_files", sub: "landing/orders/", state: "ok" },
      { id: "filt", x: 285, y: 150, kind: "op", kindLabel: "FILTER", name: "valid", sub: "amount > 0", state: "ok", sel: true },
      { id: "agg", x: 520, y: 150, kind: "op", kindLabel: "AGG", name: "per_customer", sub: "sum(amount)", state: "ok" },
      { id: "orders", x: 755, y: 150, kind: "mv", kindLabel: "MV", name: "spend", sub: "materialized view", state: "recomputing" },
    ],
    edges: [
      { from: "src", to: "filt", label: "1,204" },
      { from: "filt", to: "agg", label: "1,180" },
      { from: "agg", to: "orders", label: "42" },
    ],
    timeline: [
      { id: "14", state: "ok" },
      { id: "15", state: "ok" },
      { id: "16", state: "recomputing", sel: true, mark: true },
      { id: "17", state: "ok" },
      { id: "18", state: "live" },
    ],
    runs: [
      { id: "18", cause: "new data", state: "live", dur: "1.8 s", rows: "+46 −0", dec: "recompute spend" },
      { id: "17", cause: "new data", state: "ok", dur: "640 ms", rows: "+46 −0", dec: "unchanged" },
      { id: "16", cause: "definition change", state: "recomputing", dur: "4.2 s", rows: "+42 −8", dec: "recompute spend, orders", mark: true },
      { id: "15", cause: "upstream", state: "ok", dur: "480 ms", rows: "+39 −0", dec: "unchanged" },
      { id: "14", cause: "new data", state: "ok", dur: "512 ms", rows: "+39 −0", dec: "unchanged" },
    ],
    inspector: {
      title: "valid",
      sub: "filter · n_7fb21c · as it was in update #16",
      blocks: [
        { type: "info", text: "Picking a run changes only the run in the selection. The node stays selected, the panel stays open on the same tab." },
        { type: "heading", text: "Shareable" },
        { type: "url", text: "#/w/shop/ingest/runs?node=n_7fb21c&run=16&panel=diff" },
      ],
    },
    panel: {
      tab: "diff",
      source: "recorded",
      prov: "update #16 compared with #15 · a definition change sits between them",
      content: {
        type: "diff",
        warn: "These two runs used different definitions. Row and profile changes below are not necessarily data changes.",
        rows: [
          { label: "rows at valid", a: "1,180", b: "1,204", dir: "up" },
          { label: "rows at per_customer", a: "39", b: "42", dir: "up" },
          { label: "time at per_customer", a: "610 ms", b: "3.9 s", dir: "down" },
          { label: "nulls in fee", a: "0", b: "2", dir: "down" },
          { label: "columns in spend", a: "customer_id, spent", b: "customer_id, spent, tier", dir: "up" },
          { label: "expectations failed", a: "0", b: "0", dir: "" },
        ],
      },
    },
  },
};

export const ORDER = [
  "a-pick", "a-preview", "a-deploy",
  "b-compare",
  "c-profile", "c-expect",
  "d-live",
  "e-lineage",
  "f-deploy",
  "g-failure",
  "h-sql", "h-runs",
];
