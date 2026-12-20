// #/table/PIPELINE/TABLE — a table: size and growth, schema and its history,
// versions, expectations over time, recompute decisions, plan, preview.

import { h, fill, fmtNum, fmtBytes, fmtTime, fmtAgo, toMs, esc, clear, sum, plural, KIND_LABEL } from '../util.js';
import * as api from '../api.js';
import { lineChart, barChart, meter } from '../charts.js';
import { renderDAG, framePipelines } from '../dag.js';
import { kpi, card, table, tabs, decisionBadge, layerChip, kindChip, pipelineLink, eyebrow, updateLink, codeBlock, operatorList } from '../components.js';
import { liveReloader } from './live.js';

async function resolve(args) {
  if (args.pipeline) return [args.pipeline, args.table];
  if (args.table.includes('.')) { const i = args.table.indexOf('.'); return [args.table.slice(0, i), args.table.slice(i + 1)]; }
  const { pipelines } = await api.pipelines();
  for (const p of pipelines) {
    const d = await api.pipeline(p.name);
    if (d.graph.nodes.some((n) => n.name === args.table && !['source', 'external'].includes(n.kind))) return [p.name, args.table];
  }
  throw new Error(`table ${args.table} was not found`);
}

export async function mount(ctx) {
  const [pname, tname] = await resolve(ctx.args);
  ctx.setCrumbs([{ label: 'Pipelines', href: '#/pipelines' }, { label: pname, href: '#/pipeline/' + encodeURIComponent(pname), level: 'pipeline' }, { label: tname, level: 'table' }]);
  const el = h('div');
  let tab = ctx.query.get('tab') || 'overview';
  let previewData = null;

  let pdet = null, links = [];
  async function load() {
    const [t, p, all] = await Promise.all([api.table(pname, tname), api.pipeline(pname).catch(() => null), api.pipelines().catch(() => ({ links: [] }))]);
    pdet = p; links = all.links || [];
    paint(t);
  }

  const setTab = (t, data) => {
    tab = t;
    const q = new URLSearchParams(ctx.query); q.set('tab', t); ctx.setQuery(q);
    paint(data);
    el.querySelector('.tabs .on')?.focus({ preventScroll: true });
  };

  function lineage(t) {
    const gnodes = pdet ? pdet.graph.nodes : [];
    const kindOf = (name) => gnodes.find((n) => n.name === name && !['source', 'external'].includes(n.kind))?.kind || 'table';
    const nodes = [{ id: t.name, name: t.name, kind: t.kind, layer: t.layer, status: 'completed', rows: t.stats?.rows }];
    const edges = [];
    // a source node keeps the pipeline graph's backlog, error and status
    const srcNode = (name) => {
      const g = gnodes.find((n) => n.kind === 'source' && (n.name === name || n.id === 'source:' + name)) || {};
      return { name, kind: 'source', format: g.format, backlog: g.backlog, backlog_unit: g.backlog_unit, backlog_bytes: g.backlog_bytes, error: g.error, ...(g.status ? { status: g.status } : {}) };
    };
    const ref = (r) => {
      if (r.startsWith('source:')) return srcNode(r.slice(7));
      const i = r.indexOf('.');
      if (i > 0) return { name: r.slice(i + 1), kind: 'external', pipeline: r.slice(0, i), href: `#/table/${encodeURIComponent(r.slice(0, i))}/${encodeURIComponent(r.slice(i + 1))}` };
      const src = gnodes.find((n) => n.name === r && n.kind === 'source');
      if (src) return srcNode(r);
      return { name: r, kind: kindOf(r), href: `#/table/${encodeURIComponent(pname)}/${encodeURIComponent(r)}` };
    };
    let ups = t.upstream || [];
    if (!ups.length && pdet) ups = pdet.graph.edges.filter((e) => e.to === t.name).map((e) => e.from);
    for (const u of ups) {
      nodes.push({ id: 'u:' + u, status: 'idle', ...ref(u) });
      edges.push({ from: 'u:' + u, to: t.name });
    }
    let downs = t.downstream || [];
    if (!downs.length) {
      if (pdet) downs = pdet.graph.edges.filter((e) => e.from === t.name).map((e) => e.to);
      downs = downs.concat(links.filter((l) => l.from.pipeline === pname && l.from.table === t.name && l.to.pipeline !== pname).map((l) => `${l.to.pipeline}.${l.to.table}`));
    }
    for (const d of [...new Set(downs)]) {
      const r = ref(d);
      nodes.push({ id: 'd:' + d, status: 'idle', ...r, direction: 'down', href: r.kind === 'external' ? `#/pipeline/${encodeURIComponent(r.pipeline)}` : r.href });
      edges.push({ from: t.name, to: 'd:' + d });
    }
    const graph = framePipelines(pname, { nodes, edges }, { selfHref: '#/pipeline/' + encodeURIComponent(pname) });
    return renderDAG(graph, { maxHeight: 320, legend: false, selected: t.name, nodeW: 200, gapX: 80, ariaLabel: 'Lineage of ' + t.name, pipeline: pname });
  }

  function paint(t) {
    const st = t.stats || {};
    const versions = t.versions || [];
    const lastDec = (t.decisions || [])[0];
    const head = h('div', { class: 'page-head' },
      h('div', null,
        eyebrow('table', [KIND_LABEL[t.kind] || t.kind, t.kind ? ' · ' : null, 'in pipeline ', pipelineLink(pname)]),
        h('h1', null, t.name, kindChip(t.kind), layerChip(t.layer)),
        h('div', { class: 'sub' },
          h('span', null, st.last_commit ? `last commit ${fmtAgo(st.last_commit)}` : 'never committed'),
          (t.upstream || []).length ? h('span', null, 'reads ', (t.upstream || []).map((u) => u.replace(/^source:/, '')).join(', ')) : null)));

    const kpis = h('div', { class: 'kpis' },
      kpi('Rows', fmtNum(st.rows), { d: st.rows != null ? plural(st.rows, 'row') : '' }),
      kpi('Size on disk', fmtBytes(st.bytes), { d: plural(st.files || 0, 'file') }),
      kpi('Versions', fmtNum(st.versions ?? versions.length), { d: versions[0] ? `latest v${versions[0].version} · ${versions[0].operation || ''}` : '' }),
      kpi('Last commit', st.last_commit ? fmtAgo(st.last_commit) : '—', { d: st.last_commit ? fmtTime(st.last_commit, true) : '' }),
      kpi('Columns', String((t.schema || []).length), { d: (t.schema_history || []).length > 1 ? `${(t.schema_history || []).length - 1} schema change${(t.schema_history || []).length === 2 ? '' : 's'}` : 'schema unchanged' }),
      kpi('Last decision', lastDec ? h('span', { style: { fontSize: '15px' } }, decisionBadge(lastDec), h('span', { class: 'muted', style: { fontSize: '13px', fontWeight: 400 } }, ` · #${lastDec.update_id}`)) : '—', { d: lastDec ? lastChangeText(t.decisions, lastDec) : '', title: lastDec ? lastChangeText(t.decisions, lastDec) : null }));

    const expHist = t.expectation_history || [];
    const tabList = [
      { id: 'overview', label: 'Overview' },
      { id: 'preview', label: 'Data preview' },
      { id: 'schema', label: 'Schema', count: (t.schema || []).length },
      { id: 'history', label: 'Versions', count: versions.length },
      { id: 'expectations', label: 'Expectations', count: (t.expectations || []).length },
      { id: 'decisions', label: 'Recompute decisions' },
      { id: 'plan', label: 'Plan' },
    ];
    // the URL may name a tab by its label or an old name; anything unknown
    // falls back to the first tab rather than an empty pane
    const alias = { versions: 'history', 'version-history': 'history', expectation: 'expectations', recompute: 'decisions', 'recompute-decisions': 'decisions', explain: 'plan', data: 'preview', rows: 'preview', columns: 'schema' };
    if (!tabList.some((x) => x.id === tab)) tab = alias[String(tab).toLowerCase()] || tabList[0].id;
    const body = h('div');
    if (tab === 'overview') {
      const chrono = versions.slice().reverse();
      body.append(
        card('Lineage', lineage(t), { hint: 'upstream sources and tables, and who reads this table' }),
        h('div', { style: { height: '16px' } }),
        h('div', { class: 'grid g2' },
          card('Row count', lineChart({ series: [{ name: 'Rows', color: 'var(--series-1)', area: true, points: chrono.map((v) => [toMs(v.time), v.rows]) }], height: 180, empty: 'No versions yet' }), { hint: 'per version' }),
          card('Size on disk', lineChart({ series: [{ name: 'Bytes', color: 'var(--series-5)', area: true, points: chrono.map((v) => [toMs(v.time), v.bytes]) }], yFormat: fmtBytes, height: 180, empty: 'No versions yet' }), { hint: plural(st.files || 0, 'file') })),
        h('div', { style: { height: '16px' } }),
        h('div', { class: 'grid g2' },
          card('Rows written per version', barChart({ bars: chrono.slice(-40).map((v) => ({ stack: [{ value: v.rows_added, color: 'var(--status-ok-solid)' }, { neg: -(v.rows_removed || 0), color: 'var(--status-error-solid)' }], tip: `<div class="tt-title">v${esc(v.version)} · ${esc(v.operation || '')}</div><div class="tt-kv"><span>Added</span><b>+${esc(fmtNum(v.rows_added))}</b></div><div class="tt-kv"><span>Removed</span><b>−${esc(fmtNum(v.rows_removed))}</b></div>` })), height: 170, legend: [{ name: 'Added', color: 'var(--status-ok-solid)' }, { name: 'Removed', color: 'var(--status-error-solid)' }], xLabel: (i) => 'v' + chrono.slice(-40)[i].version })),
          card('Schema history', schemaTimeline(t))));
    } else if (tab === 'schema') {
      body.append(h('div', { class: 'grid g-side' },
        card('Columns', table([
          { label: '#', render: (_, i) => h('span', { class: 'muted' }, i + 1) },
          { label: 'Column', render: (c) => h('span', { class: 'name mono' }, c.name) },
          { label: 'Type', render: (c) => h('span', { class: 'mono', style: { color: 'var(--kind-materialized-view)' } }, c.type) },
          { label: 'Nullable', render: (c) => (c.nullable ? 'yes' : h('span', { class: 'muted' }, 'NOT NULL')) },
          { label: 'Added', render: (c) => (c.added_in ? h('span', { class: 'schema-change' }, 'in update ', updateLink(pname, c.added_in)) : h('span', { class: 'muted' }, 'initial')) },
        ], t.schema || [], { compact: true }), { flush: true }),
        card('Schema history', schemaTimeline(t))));
    } else if (tab === 'history') {
      body.append(card('Versions', table([
        { label: 'Version', render: (v) => h('b', null, 'v' + v.version) },
        { label: 'Committed', render: (v) => h('span', { title: fmtTime(v.time, true) }, fmtTime(v.time, true)) },
        { label: 'Update', render: (v) => (v.update_id ? updateLink(pname, v.update_id) : '—') },
        { label: 'Operation', render: (v) => h('span', { class: 'chip', style: v.operation === 'RECOMPUTE' ? { color: 'var(--status-recompute-fg)' } : v.operation === 'FULL REFRESH' ? { color: 'var(--kind-sink)' } : null }, v.operation || '—') },
        { label: 'Added', num: true, render: (v) => h('span', { style: { color: 'var(--status-ok-fg)' } }, '+' + fmtNum(v.rows_added)) },
        { label: 'Removed', num: true, render: (v) => h('span', { style: { color: v.rows_removed ? 'var(--status-error-fg)' : null } }, '−' + fmtNum(v.rows_removed)) },
        { label: 'Rows after', num: true, render: (v) => fmtNum(v.rows) },
        { label: 'Size', num: true, render: (v) => fmtBytes(v.bytes) },
        { label: 'Files', num: true, render: (v) => fmtNum(v.files) },
      ], versions, { compact: true, empty: 'No versions committed yet.' }), { flush: true }));
    } else if (tab === 'expectations') {
      const exps = t.expectations || [];
      if (!exps.length) body.append(card(null, h('div', { class: 'empty-state small' }, 'This table has no expectations.')));
      else {
        const totals = exps.map((e) => ({ ...e, passed: sum(expHist, (u) => (u.results.find((r) => r.name === e.name) || {}).passed), failed: sum(expHist, (u) => (u.results.find((r) => r.name === e.name) || {}).failed) }));
        body.append(card('Expectations', table([
          { label: 'Name', render: (e) => h('span', { class: 'name' }, e.name) },
          { label: 'Rule', render: (e) => { const r = e.expr || e.rule || e.constraint || e.condition || e.sql || ''; return r ? h('span', { class: 'mono' }, r) : h('span', { class: 'muted', title: 'the server did not send the rule text' }, 'not reported'); } },
          { label: 'On violation', render: (e) => h('span', { class: 'chip' }, e.policy) },
          { label: 'Passed', num: true, render: (e) => fmtNum(e.passed) },
          { label: 'Failed', num: true, render: (e) => (e.failed ? h('b', { style: { color: 'var(--status-error-fg)' } }, fmtNum(e.failed)) : '0') },
          { label: 'Fail rate', num: true, render: (e) => (e.passed + e.failed ? ((e.failed / (e.passed + e.failed)) * 100).toFixed(2) + '%' : '—') },
          { label: '', render: (e) => h('div', { style: { width: '120px' } }, meter([{ value: e.passed, color: 'var(--status-ok-fg)', name: 'passed' }, { value: e.failed, color: 'var(--status-error-fg)', name: 'failed' }])) },
        ], totals, { compact: true }), { flush: true, hint: `over the last ${plural(expHist.length, 'update')}` }));
        body.append(h('div', { style: { height: '16px' } }), h('div', { class: 'grid g2' }, exps.map((e) => card(`${e.name}: failed rows per update`, barChart({
          bars: expHist.map((u) => { const r = u.results.find((x) => x.name === e.name) || { passed: 0, failed: 0 }; return { value: r.failed, color: r.failed ? 'var(--status-error-solid)' : 'var(--status-ok-solid)', tip: `<div class="tt-title">Update #${esc(u.update_id)}</div><div class="tt-kv"><span>Passed</span><b>${esc(fmtNum(r.passed))}</b></div><div class="tt-kv"><span>Failed</span><b>${esc(fmtNum(r.failed))}</b></div>`, onClick: () => { location.hash = `#/update/${encodeURIComponent(pname)}/${encodeURIComponent(u.update_id)}`; } }; }),
          height: 150, xLabel: (i) => '#' + expHist[i].update_id,
        }), { hint: e.policy }))));
      }
    } else if (tab === 'decisions') {
      body.append(card('What the engine decided for this table, per update', table([
        { label: 'Update', render: (d) => (d.update_id ? updateLink(pname, d.update_id) : '—') },
        { label: 'When', render: (d) => (d.time ? h('span', { title: fmtTime(d.time, true) }, fmtAgo(d.time)) : '—') },
        { label: 'Decision', render: (d) => decisionBadge(d) },
        { label: 'Reason', render: (d) => h('span', { class: 'muted' }, d.reason || '') },
      ], t.decisions || [], { compact: true, empty: 'No decisions recorded.' }), { flush: true }));
    } else if (tab === 'plan') {
      body.append(h('div', { class: 'grid g2' },
        card('Definition', t.sql ? codeBlock(t.sql) : h('p', { class: 'muted' }, 'No SQL definition (Go pipeline).')),
        card('Explain', t.plan ? codeBlock(t.plan, 'plan') : h('p', { class: 'muted' }, 'No plan.'))),
      h('div', { style: { height: '16px' } }),
      card('Operators and expressions', operatorList(t.operators), {
        // the counts and times are from the last update that ran the table
        hint: t.operators_update ? `rows and times from update #${t.operators_update}` : 'no update has run this table yet',
        tools: t.operators_update ? h('a', { class: 'btn sm', href: `#/update/${encodeURIComponent(pname)}/${encodeURIComponent(t.operators_update)}` }, 'Open update #' + t.operators_update) : null,
      }));
    } else if (tab === 'preview') {
      const host = h('div', null, h('div', { class: 'loading' }, 'Reading a snapshot…'));
      body.append(card('Current rows', host, { flush: true, hint: 'snapshot read, capped', tools: h('button', { class: 'btn sm', onclick: () => { previewData = null; paint(t); } }, 'Refresh') }));
      const show = (d) => fill(host, previewGrid(d));
      if (previewData) show(previewData);
      else api.preview(pname, tname, 100).then((d) => { previewData = d; if (tab === 'preview') show(d); }).catch((e) => fill(host, h('div', { class: 'empty-state small' }, e.message)));
    }
    fill(el, head, kpis, tabs(tabList, tab, (x) => setTab(x, t)), body);
  }

  await load();
  const live = liveReloader(async () => { if (tab !== 'preview') await load(); }, { filter: (ev) => !ev.data || !ev.data.pipeline || ev.data.pipeline === pname });
  return { el, onLive: live.onLive, destroy: live.destroy };
}

function schemaTimeline(t) {
  const hist = t.schema_history || [];
  if (!hist.length) return h('div', { class: 'muted' }, 'No schema history.');
  return h('div', { class: 'timeline' }, hist.map((s) => h('div', { class: 'tl-item' },
    h('div', null, (s.changes || []).map((c) => h('div', { class: c.startsWith('initial') ? '' : 'schema-change' }, c))),
    h('div', { class: 'when' }, s.update_id ? ['update ', updateLink(t.pipeline, s.update_id)] : null, s.version != null ? ` · v${s.version}` : '', s.time ? ` · ${fmtAgo(s.time)}` : ''))));
}

function previewGrid(d) {
  const cols = (d.columns || []).map((c) => (typeof c === 'string' ? { name: c } : c));
  const rows = d.rows || [];
  if (!rows.length) return h('div', { class: 'empty-state small' }, 'The table is empty.');
  return h('div', null,
    h('div', { class: 'preview-grid' }, h('table', { class: 'tbl compact' },
      h('thead', null, h('tr', null, cols.map((c) => h('th', null, c.name, c.type ? h('small', null, c.type) : null)))),
      h('tbody', null, rows.map((r) => h('tr', null, (Array.isArray(r) ? r : cols.map((c) => r[c.name])).map((v) => h('td', { class: v == null ? 'null' : null }, v == null ? 'null' : typeof v === 'object' ? JSON.stringify(v) : String(v)))))))),
    h('div', { class: 'muted', style: { padding: '8px 12px', fontSize: '11.5px' } }, `${plural(rows.length, 'row')}${d.truncated ? ' (capped)' : ''}${d.version != null ? ` · version ${d.version}` : ''}`));
}

// lastChangeText names the latest decision that changed the table's data or
// shape, so a table whose last update was a no-op still says when it last
// really changed; the latest decision itself is shown above it
const CHANGE_WORD = { recompute: 'recompute', full_refresh: 'full refresh', schema_grew: 'schema change', grow: 'schema change', breaking: 'breaking change', new: 'created' };
function lastChangeText(decisions, latest) {
  const ch = (decisions || []).find((d) => CHANGE_WORD[d.kind]);
  if (!ch) return 'no recompute recorded';
  if (ch === latest) return ch.reason || '';
  return `${ch.kind === 'new' ? '' : 'last '}${CHANGE_WORD[ch.kind]} #${ch.update_id}${ch.reason ? ' · ' + ch.reason : ''}`;
}
