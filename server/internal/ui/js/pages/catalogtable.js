// #/catalog/{catalog}/{schema}/{table} — one table of the catalog: its
// columns, a sample of its rows, its history, its lineage and its details.
//
// Everything but the sample comes from one request; the sample is read only
// when its tab is opened, because it reads the table's files.

import { h, fill, fmtNum, fmtBytes, fmtTime, fmtAgo, plural, typeFamily, KIND_LABEL } from '../util.js';
import * as api from '../api.js';
import { renderDAG } from '../dag.js';
import { kpi, card, table, tabs, kindChip, typeTag, pipelineLink, eyebrow, errorBox, skeleton } from '../components.js';
import { liveReloader } from './live.js';

const enc = encodeURIComponent;
const LIMITS = [25, 100, 250, 500, 1000];

const TABS = [
  { id: 'columns', label: 'Columns' },
  { id: 'sample', label: 'Sample data' },
  { id: 'history', label: 'History' },
  { id: 'lineage', label: 'Lineage' },
  { id: 'details', label: 'Details' },
];
// the URL may name a tab by an older or longer name; anything unknown falls
// back to the first tab rather than an empty pane
const ALIAS = { schema: 'columns', preview: 'sample', 'sample-data': 'sample', data: 'sample', rows: 'sample', versions: 'history', overview: 'columns' };

export async function mount(ctx) {
  const { catalog: cat, schema: sch, table: tbl } = ctx.args;
  ctx.setCrumbs([
    { label: 'Catalog', href: '#/catalog' },
    { label: `${cat}.${sch}`, href: `#/catalog?c=${enc(cat)}&s=${enc(sch)}` },
    { label: tbl, level: 'table' },
  ]);
  const el = h('div');
  let tab = ctx.query.get('tab') || TABS[0].id;
  if (!TABS.some((x) => x.id === tab)) tab = ALIAS[String(tab).toLowerCase()] || TABS[0].id;
  let limit = 100, sampleRequest = 0;
  let sample = null; // the last preview read, for this limit
  let known = new Map(); // "catalog.schema.table" -> its entry in the tree

  const setTab = (t, d) => {
    tab = t;
    const q = new URLSearchParams(ctx.query); q.set('tab', t); ctx.setQuery(q);
    paint(d);
    el.querySelector('.tabs .on')?.focus({ preventScroll: true });
  };

  function paint(d) {
    const st = d.stats;
    const head = h('div', { class: 'page-head' },
      h('div', null,
        eyebrow('table', [KIND_LABEL[d.type] || d.type, d.type ? ' · ' : null, 'in catalog ', `${d.catalog}.${d.schema}`]),
        h('h1', null, h('span', null, h('span', { class: 'muted' }, `${d.catalog}.${d.schema}.`), d.name), kindChip(d.type)),
        h('div', { class: 'sub' },
          d.pipeline ? h('span', null, 'Pipeline ', pipelineLink(d.pipeline)) : h('span', null, 'No owning pipeline'),
          h('span', null, st.last_commit ? `last commit ${fmtAgo(st.last_commit)}` : 'never committed'),
          d.format ? h('span', null, 'format ', d.format) : null,
          d.comment ? h('span', { class: 'muted' }, d.comment) : null)),
      h('div', { class: 'actions' },
        !api.FIXTURES && h('a', { class: 'btn primary',
          href: '#/editor?source=' + enc([d.catalog, d.schema, d.name].join('.')) }, 'Use in editor'),
        h('a', { class: 'btn', href: `#/catalog?c=${enc(d.catalog)}&s=${enc(d.schema)}` }, 'Schema ' + d.schema),
        d.pipeline ? h('a', { class: 'btn', href: `#/table/${enc(d.pipeline)}/${enc(d.name)}` }, 'Pipeline view') : null));

    const kpis = h('div', { class: 'kpis' },
      kpi('Rows', fmtNum(st.rows), { d: st.rows != null ? plural(st.rows, 'row') : 'the log does not say' }),
      kpi('Size on disk', fmtBytes(st.bytes), { d: plural(st.files || 0, 'file') }),
      kpi('Versions', fmtNum(st.versions ?? d.versions.length), { d: d.versions[0] ? `latest v${d.versions[0].version} · ${d.versions[0].operation || ''}` : 'no commit yet' }),
      kpi('Last commit', st.last_commit ? fmtAgo(st.last_commit) : '—', { d: st.last_commit ? fmtTime(st.last_commit, true) : '' }),
      kpi('Columns', String(d.columns.length), { d: d.schema_history.length > 1 ? plural(d.schema_history.length - 1, 'schema change') : 'schema unchanged' }),
      kpi('Lineage', `${d.upstream.length} → ${d.downstream.length}`, { d: 'upstream → downstream' }));

    const list = TABS.map((t) => ({ ...t,
      count: t.id === 'columns' ? d.columns.length : t.id === 'history' ? d.versions.length : t.id === 'lineage' ? d.upstream.length + d.downstream.length : null }));

    const body = h('div');
    if (tab === 'columns') body.append(columnsPane(d));
    else if (tab === 'sample') body.append(samplePane(d));
    else if (tab === 'history') body.append(historyPane(d));
    else if (tab === 'lineage') body.append(lineagePane(d));
    else body.append(detailsPane(d));

    fill(el, head,
      d.error ? h('div', { style: { marginBottom: '16px' } }, errorBox('This table could not be read in full', d.error)) : null,
      kpis, tabs(list, tab, (x) => setTab(x, d)), body);
  }

  // ---- panes ---------------------------------------------------------------

  // Four short columns do not need a 1600px row: the panel keeps the name,
  // the type and the constraint close enough to read as one line.
  const columnsPane = (d) => h('div', { class: 'measure-narrow' }, card('Columns', table([
    { label: '#', width: '44px', num: true, render: (_, index) => h('span', { class: 'faint' }, index + 1) },
    { label: 'Column', render: (column) => h('span', { class: 'name mono' }, column.name) },
    { label: 'Type', width: '34%', render: (column) => typeTag(column.type) },
    { label: 'Nullable', width: '110px', render: (column) => (column.nullable ? h('span', { class: 'muted' }, 'yes') : h('span', { class: 'chip' }, 'not null')) },
  ], d.columns, { compact: true, empty: 'No columns recorded yet.' }), { flush: true, hint: d.schema_history.length ? `schema version ${d.schema_history[0].version}` : null }));

  function samplePane(d) {
    const host = h('div', { style: { padding: 'var(--space-5)' } }, skeleton('rows', 8));
    const pick = h('select', { class: 'sel', 'aria-label': 'Rows to read', onchange: (e) => { limit = Number(e.target.value); sample = null; paint(d); } },
      LIMITS.map((n) => h('option', { value: n, selected: n === limit || null }, n + ' rows')));
    const box = card('Sample data', host, { flush: true, hint: 'read from the table at its latest version', tools: h('div', { class: 'row' }, pick, h('button', { class: 'btn sm', onclick: () => { sample = null; paint(d); } }, 'Refresh')) });
    const show = (p) => fill(host, sampleGrid(p));
    if (sample && sample.limit === limit) show(sample);
    else {
      const request = ++sampleRequest;
      api.catalogPreview(d.catalog, d.schema, d.name, limit)
        .then((rows) => {
          if (request !== sampleRequest) return;
          sample = { ...rows, limit };
          if (tab === 'sample') show(sample);
        })
        .catch((e) => fill(host, h('div', { class: 'empty-state small' }, e.message)));
    }
    return box;
  }

  const historyPane = (d) => h('div', { class: 'stack' },
    card('Versions', table([
      { label: 'Version', render: (v) => h('b', null, 'v' + v.version) },
      { label: 'Committed', render: (v) => h('span', { class: 'nowrap', title: fmtTime(v.time, true) }, fmtTime(v.time, true)) },
      { label: 'Operation', render: (v) => h('span', { class: 'chip' }, v.operation || '—') },
      { label: 'Writer', render: (v) => h('span', { class: 'muted mono' }, v.writer || '—') },
      { label: 'Epoch', num: true, render: (v) => (v.epoch != null ? String(v.epoch) : '—') },
      { label: 'Rows after', num: true, render: (v) => fmtNum(v.rows) },
      { label: 'Added', num: true, render: (v) => h('span', { class: ['diff-added', 'bare'] }, '+' + fmtNum(v.rows_added || 0)) },
      { label: 'Removed', num: true, render: (v) => h('span', { class: v.rows_removed ? ['diff-removed', 'bare'] : 'faint' }, '−' + fmtNum(v.rows_removed || 0)) },
      { label: 'Files', num: true, render: (v) => fmtNum(v.files || 0) },
      { label: 'Bytes', num: true, render: (v) => fmtBytes(v.bytes || 0) },
    ], d.versions, { compact: true, empty: 'No versions committed yet.' }), { flush: true, hint: 'newest first' }),
    card('Schema history', table([
      { label: 'Schema version', render: (x) => h('b', null, 'v' + x.version) },
      { label: 'Table version', render: (x) => (x.table_version != null ? 'v' + x.table_version : '—') },
      { label: 'When', render: (x) => h('span', { class: 'nowrap', title: fmtTime(x.time, true) }, fmtTime(x.time, true)) },
      { label: 'Changes', render: (x) => h('div', null, x.changes.map((c) => h('div', { class: c.startsWith('initial') ? '' : 'schema-change' }, c))) },
      { label: 'Columns', wide: true, render: (x) => h('span', { class: 'muted mono truncate' }, x.columns.map((column) => column.name).join(', ')) },
    ], d.schema_history, { compact: true, empty: 'No schema history.' }), { flush: true }));

  function lineagePane(d) {
    const self = `${d.catalog}.${d.schema}.${d.name}`;
    const nodes = [{ id: self, name: d.name, kind: d.type, status: 'completed', rows: d.stats.rows, pipeline: d.pipeline }];
    const edges = [];
    for (const [dir, refs] of [['u', d.upstream], ['d', d.downstream]]) {
      for (const r of refs) {
        const n = { id: dir + ':' + r, status: 'idle', ...refNode(d, r) };
        if (dir === 'd') n.direction = 'down';
        nodes.push(n);
        edges.push(dir === 'u' ? { from: n.id, to: self } : { from: self, to: n.id });
      }
    }
    return card('Lineage', renderDAG({ nodes, edges }, { maxHeight: 320, legend: false, selected: self, nodeW: 210, gapX: 64, ariaLabel: 'Lineage of ' + self, empty: 'This table has no recorded lineage.' }),
      { hint: 'what this table reads, and who reads it' });
  }

  // refNode turns an upstream or downstream entry into a DAG node: a
  // "source:<name>" entry is an input that is not a table, a three-level name
  // links to that table's catalog page. A neighbour in another schema stays an
  // external node, which says where it comes from; one in this schema is drawn
  // as what the tree says it is.
  function refNode(d, ref) {
    const r = String(ref);
    if (r.startsWith('source:')) return { name: r.slice(7), kind: 'source' };
    const p = r.split('.').length === 3 ? r.split('.') : [d.catalog, d.schema, r];
    const full = p.join('.');
    const seen = known.get(full);
    const same = p[0] === d.catalog && p[1] === d.schema;
    return {
      name: p[2], kind: same ? (seen ? seen.type : 'table') : 'external', pipeline: seen ? seen.pipeline || p[1] : p[1],
      rows: seen ? seen.stats.rows : null, href: `#/catalog/${enc(p[0])}/${enc(p[1])}/${enc(p[2])}`,
    };
  }

  function detailsPane(d) {
    const st = d.stats;
    const props = Object.entries(d.properties);
    const kv = (rows) => h('dl', { class: 'kv' }, rows.filter(Boolean).map(([k, v]) => [h('dt', null, k), h('dd', null, v)]));
    return h('div', { class: 'grid g2' },
      card('Table', kv([
        ['Full name', h('span', { class: 'mono' }, `${d.catalog}.${d.schema}.${d.name}`)],
        ['Type', kindChip(d.type) || '—'],
        ['Format', d.format || '—'],
        ['Location', h('span', { class: 'mono' }, d.location || '—')],
        ['Owner pipeline', d.pipeline ? pipelineLink(d.pipeline) : h('span', { class: 'muted' }, 'none: found in the lake, claimed by no pipeline')],
        ['Comment', d.comment || h('span', { class: 'muted' }, 'none')],
        d.updated ? ['Catalog entry written', h('span', { title: fmtTime(d.updated, true) }, fmtAgo(d.updated))] : null,
      ])),
      h('div', { class: 'stack' },
        card('Stats', kv([
          ['Rows', fmtNum(st.rows)],
          ['Size on disk', fmtBytes(st.bytes)],
          ['Files', fmtNum(st.files)],
          ['Versions', fmtNum(st.versions)],
          ['Last commit', st.last_commit ? h('span', { title: fmtTime(st.last_commit, true) }, fmtAgo(st.last_commit)) : h('span', { class: 'muted' }, 'never')],
        ])),
        card('Properties', props.length ? kv(props) : h('p', { class: 'muted' }, 'No properties set.')),
        d.pipeline ? card('Elsewhere in the dashboard', h('div', { class: 'row' },
          h('a', { class: 'btn', href: `#/pipeline/${enc(d.pipeline)}` }, 'Pipeline ' + d.pipeline),
          h('a', { class: 'btn', href: `#/table/${enc(d.pipeline)}/${enc(d.name)}` }, 'Table ' + d.name))) : null));
  }

  // The tree is what the lineage needs to draw a neighbour as itself: the
  // details of one table name its neighbours but not their kind. It is cached
  // and optional, so a failure costs the drawing nothing else.
  async function load() {
    const [d, tree] = await Promise.all([api.catalogTable(cat, sch, tbl), api.catalogTree().catch(() => null)]);
    known = new Map();
    for (const c of (tree ? tree.catalogs : [])) for (const s of c.schemas) for (const t of s.tables) known.set(`${c.name}.${s.name}.${t.name}`, t);
    paint(d);
  }

  await load();
  // the sample tab is left alone: a reload there would re-read the table's
  // files under the reader's feet
  const live = liveReloader(async () => { if (tab !== 'sample') await load(); });
  return { el, onLive: live.onLive, destroy: live.destroy };
}

// sampleGrid draws rows as a data grid: monospace values, numbers on the
// right, the first column frozen while the rest scrolls sideways, and an
// absent value shown as absent rather than as the word "null".
function sampleGrid(p) {
  const cols = p.columns.map((column) => (typeof column === 'string' ? { name: column } : column));
  if (!p.rows.length) return h('div', { class: 'empty-state small' }, 'The table is empty.');
  const numeric = cols.map((column) => typeFamily(column.type) === 'number');
  const cell = (value, index) => {
    if (value == null) return h('td', { class: ['cell-null', numeric[index] && 'num'] }, 'null');
    const text = typeof value === 'object' ? JSON.stringify(value) : String(value);
    return h('td', { class: [numeric[index] && 'num', index === 0 && 'pin'], title: text.length > 24 ? text : null }, text);
  };
  return h('div', null,
    h('div', { class: 'preview-grid' }, h('table', { class: 'tbl compact data' },
      h('thead', null, h('tr', null, cols.map((column, index) => h('th', { class: [numeric[index] && 'num', index === 0 && 'pin'] },
        column.name, column.type ? h('small', null, column.type) : null)))),
      h('tbody', null, p.rows.map((row) => h('tr', null, (Array.isArray(row) ? row : cols.map((column) => row[column.name])).map(cell)))))),
    h('div', { class: 'panel-foot' },
      `${plural(p.rows.length, 'row')} of ${fmtNum(p.total ?? p.rows.length)}${p.truncated ? ' (capped at the limit)' : ''}`,
      p.version != null ? h('span', null, `version ${p.version}`) : null));
}
