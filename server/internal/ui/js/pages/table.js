// #/pipelines/PIPELINE/tables/TABLE — a table: size and growth, schema and its history,
// versions, expectations over time, recompute decisions, plan, preview.
// ?column=NAME opens the column panel beside the Schema tab: the column's
// type and where its values come from and go to.

import { h, fill, fmtNum, fmtBytes, fmtTime, fmtAgo, toMs, esc, clear, sum, plural, pipelineHref, tableHref, updateHref } from '../util.js';
import * as api from '../api.js';
import { lineChart, barChart, meter } from '../charts.js';
import { renderDAG, framePipelines } from '../dag.js';
import { maintenancePane } from './maintenance.js';
import { kpi, card, table, tabs, decisionBadge, layerChip, kindChip, pipelineLink, eyebrow, updateLink, codeBlock, operatorList, toast } from '../components.js';
import { gatesTable, checkRunsTable, gateResult, resultBadge } from '../checks.js';
import { liveReloader } from './live.js';
import { versionTools } from './versions.js';

export async function mount(ctx) {
  const { pipeline: pname, table: tname } = ctx.args;
  ctx.setCrumbs([{ label: 'Pipelines', href: '#/pipelines' }, { label: pname, href: pipelineHref(pname), level: 'pipeline' }, { label: tname, level: 'table' }]);
  const el = h('div');
  let tab = ctx.query.get('tab') || 'overview';
  let column = ctx.query.get('column') || '';
  if (column) tab = 'schema';
  let previewData = null;
  let shown = null; // the table detail on screen
  // The column panel's lineage, read once per column.
  const lineage = new Map();

  let pdet = null, links = [];
  // The Versions tab's tags and comparison keep their inputs across repaints.
  const tools = versionTools(pname, tname, { reload: () => load() });
  async function load() {
    const [t, p, all] = await Promise.all([api.table(pname, tname), api.pipeline(pname).catch(() => null), api.pipelines().catch(() => ({ links: [] }))]);
    pdet = p; links = all.links || [];
    shown = t;
    paint(t);
  }

  const setTab = (t, data) => {
    tab = t;
    if (t !== 'schema') column = '';
    const q = new URLSearchParams(); q.set('tab', t); if (column) q.set('column', column); ctx.setQuery(q);
    paint(data);
    el.querySelector('.tabs .on')?.focus({ preventScroll: true });
  };

  function lineageGraph(t) {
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
      if (i > 0) return { name: r.slice(i + 1), kind: 'external', pipeline: r.slice(0, i), href: tableHref(r.slice(0, i), r.slice(i + 1)) };
      const src = gnodes.find((n) => n.name === r && n.kind === 'source');
      if (src) return srcNode(r);
      return { name: r, kind: kindOf(r), href: tableHref(pname, r) };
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
      nodes.push({ id: 'd:' + d, status: 'idle', ...r, direction: 'down', href: r.kind === 'external' ? pipelineHref(r.pipeline) : r.href });
      edges.push({ from: t.name, to: 'd:' + d });
    }
    const graph = framePipelines(pname, { nodes, edges }, { selfHref: pipelineHref(pname) });
    return renderDAG(graph, { maxHeight: 320, legend: false, selected: t.name, nodeW: 200, gapX: 80, ariaLabel: 'Lineage of ' + t.name, pipeline: pname });
  }

  // checksPane shows the table's gates as last measured, every recent
  // check run, and a button that measures the gates again over the stored
  // table without running the pipeline.
  let checking = false;
  function checksPane(t) {
    const runs = t.checks || [];
    const latest = runs[0];
    // A role below operator keeps the button in its place, off, with a
    // tooltip naming the role it needs (server/API.md, "Roles").
    const allowed = api.can('operator', pname) && !api.INFO.read_only;
    const runNow = h('button', {
      class: 'btn sm', 'data-focus': 'run-checks', disabled: checking || !allowed || null,
      'data-needs-role': allowed ? null : 'operator',
      title: allowed ? 'Measure the gates again over the stored table. Nothing is recomputed and no action is taken.' : api.whyNot('operator', pname),
      onclick: async () => {
        checking = true;
        paint(t);
        try {
          const run = await api.runChecks(pname, tname);
          const worst = (run.summary && run.summary.worst) || 'passed';
          toast(`${tname}: checks ${run.fixture ? 'requested (fixture mode: no server)' : worst === 'passed' ? 'passed' : 'reached ' + worst}`, worst === 'error' || worst === 'critical');
          api.invalidate('/api/');
          await load();
        } catch (error) { toast(`${tname}: ${error.message}`, true); }
        finally { checking = false; if (shown) paint(shown); }
      },
    }, checking ? 'Checking…' : 'Run checks now');
    if (!latest) {
      return card('Checks', h('div', { class: 'empty-state small' }, 'No gate has measured this table yet. A table has checks when its SQL declares CONSTRAINT name GATE (rule).'), { tools: runNow });
    }
    const worst = latest.gates.map(gateResult).find((result) => ['critical', 'error', 'unmeasured', 'warn'].includes(result));
    return h('div', { class: 'stack' },
      card('Gates as last measured', gatesTable(latest.gates), { flush: true,
        hint: h('span', null, resultBadge(worst || 'passed'), ' ', latest.source === 'rerun' ? 'checks-only run ' : 'update ', latest.update_id ? updateLink(pname, latest.update_id, '#' + latest.update_id) : null, ' · ', fmtAgo(latest.time)),
        tools: runNow }),
      card('Check runs', checkRunsTable(pname, runs), { flush: true, hint: plural(runs.length, 'run') + ', newest first' }));
  }

  function paint(t) {
    const st = t.stats || {};
    const versions = t.versions || [];
    const lastDec = (t.decisions || [])[0];
    const issues = (t.quality || []).filter(entry => ['warn', 'breach'].includes(entry.status));
    const head = h('div', { class: 'page-head' },
      h('div', null,
        eyebrow('table', [kindChip(t.kind), ' in pipeline ', pipelineLink(pname)]),
        h('h1', null, t.name, layerChip(t.layer)),
        h('div', { class: 'sub' },
          issues.map(entry => h('span', { class: 'badge ' + QUALITY_BADGE[entry.status], title: entry.detail || null },
            entry.name + ' · ' + entry.status)),
          (t.upstream || []).length ? h('span', null, 'reads ', (t.upstream || []).map((u) => u.replace(/^source:/, '')).join(', ')) : null)));

    const kpis = h('div', { class: 'kpis' },
      kpi('Rows', fmtNum(st.rows), { d: st.rows == null ? 'No count recorded' : h('a', { href: tableHref(pname, tname, { tab: 'preview' }) }, 'Preview rows') }),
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
      { id: 'checks', label: 'Checks', count: (t.checks || [])[0]?.gates.length || 0 },
      { id: 'decisions', label: 'Recompute decisions' },
      { id: 'plan', label: 'Plan' },
      { id: 'maintenance', label: 'Maintenance' },
    ];
    // the URL may name a tab by its label or an old name; anything unknown
    // falls back to the first tab rather than an empty pane
    const alias = { gates: 'checks', check: 'checks', retention: 'maintenance', versions: 'history', 'version-history': 'history', expectation: 'expectations', recompute: 'decisions', 'recompute-decisions': 'decisions', explain: 'plan', data: 'preview', rows: 'preview', columns: 'schema' };
    if (!tabList.some((x) => x.id === tab)) tab = alias[String(tab).toLowerCase()] || tabList[0].id;
    const body = h('div');
    if (tab === 'overview') {
      const chrono = versions.slice().reverse();
      body.append(
        card('Lineage', lineageGraph(t), { hint: 'upstream sources and tables, and who reads this table' }),
        h('div', { style: { height: '16px' } }));
      if ((t.quality || []).length) body.append(qualityCard(t.quality), h('div', { style: { height: '16px' } }));
      const marks = watermarksCard(pname, t);
      if (marks) body.append(marks, h('div', { style: { height: '16px' } }));
      body.append(deltaCopyCard(t), h('div', { style: { height: '16px' } }));
      body.append(
        h('div', { class: 'grid g2' },
          card('Row count', lineChart({ series: [{ name: 'Rows', color: 'var(--series-1)', area: true, points: chrono.map((v) => [toMs(v.time), v.rows]) }], height: 180, empty: 'No versions yet' }), { hint: 'per version' }),
          card('Size on disk', lineChart({ series: [{ name: 'Bytes', color: 'var(--series-5)', area: true, points: chrono.map((v) => [toMs(v.time), v.bytes]) }], yFormat: fmtBytes, height: 180, empty: 'No versions yet' }), { hint: plural(st.files || 0, 'file') })),
        h('div', { style: { height: '16px' } }),
        h('div', { class: 'grid g2' },
          card('Rows written per version', barChart({ bars: chrono.slice(-40).map((v) => ({ stack: [{ value: v.rows_added, color: 'var(--status-ok-solid)' }, { neg: -(v.rows_removed || 0), color: 'var(--status-error-solid)' }], tip: `<div class="tt-title">v${esc(v.version)} · ${esc(v.operation || '')}</div><div class="tt-kv"><span>Added</span><b>+${esc(fmtNum(v.rows_added))}</b></div><div class="tt-kv"><span>Removed</span><b>−${esc(fmtNum(v.rows_removed))}</b></div>` })), height: 170, legend: [{ name: 'Added', color: 'var(--status-ok-solid)' }, { name: 'Removed', color: 'var(--status-error-solid)' }], xLabel: (i) => 'v' + chrono.slice(-40)[i].version })),
          card('Schema history', schemaTimeline(t))));
    } else if (tab === 'schema') {
      const open = column ? (t.schema || []).find((c) => c.name === column) || { name: column, missing: true } : null;
      body.append(h('div', { class: 'grid g-side' },
        card('Columns', table([
          { label: '#', render: (_, i) => h('span', { class: 'muted' }, i + 1) },
          { label: 'Column', render: (c) => h('a', { class: 'name mono', href: tableHref(pname, tname, { tab: 'schema', column: c.name }), 'aria-current': c.name === column ? 'true' : null, title: 'Open the column ' + c.name }, c.name) },
          { label: 'Type', render: (c) => h('span', { class: 'mono', style: { color: 'var(--kind-materialized-view)' } }, c.type) },
          { label: 'Nullable', render: (c) => (c.nullable ? 'yes' : h('span', { class: 'muted' }, 'NOT NULL')) },
          { label: 'Added', render: (c) => (c.added_in ? h('span', { class: 'schema-change' }, 'in update ', updateLink(pname, c.added_in)) : h('span', { class: 'muted' }, 'initial')) },
        ], t.schema || [], { compact: true, selected: (c) => c.name === column }), { flush: true, hint: column ? null : 'open a column to see where its values come from' }),
        open ? columnPanel(t, open) : card('Schema history', schemaTimeline(t))));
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
        { label: 'Watermark', render: (v) => (v.watermark ? h('span', { class: 'mono', title: v.watermark }, fmtTime(v.watermark, true)) : h('span', { class: 'muted' }, '—')) },
        { label: 'Tags', render: (v) => (v.tags || []).map((name) => h('span', { class: 'chip mono', title: 'clean-up keeps this version' }, name)) },
      ], versions, { compact: true, empty: 'No versions committed yet.' }), { flush: true }));
      tools.update(t);
      body.append(tools.el);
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
          bars: expHist.map((u) => { const r = u.results.find((x) => x.name === e.name) || { passed: 0, failed: 0 }; return { value: r.failed, color: r.failed ? 'var(--status-error-solid)' : 'var(--status-ok-solid)', tip: `<div class="tt-title">Update #${esc(u.update_id)}</div><div class="tt-kv"><span>Passed</span><b>${esc(fmtNum(r.passed))}</b></div><div class="tt-kv"><span>Failed</span><b>${esc(fmtNum(r.failed))}</b></div>`, onClick: () => { location.hash = updateHref(pname, u.update_id); } }; }),
          height: 150, xLabel: (i) => '#' + expHist[i].update_id,
        }), { hint: e.policy }))));
      }
    } else if (tab === 'checks') {
      body.append(checksPane(t));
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
        tools: t.operators_update ? h('a', { class: 'btn sm', href: updateHref(pname, t.operators_update) }, 'Open update #' + t.operators_update) : null,
      }));
    } else if (tab === 'maintenance') {
      body.append(maintenancePane(t));
    } else if (tab === 'preview') {
      const host = h('div', null, h('div', { class: 'loading' }, 'Reading a snapshot…'));
      body.append(card('Current rows', host, { flush: true, hint: 'snapshot read, capped', tools: h('button', { class: 'btn sm', onclick: () => { previewData = null; paint(t); } }, 'Refresh') }));
      const show = (d) => fill(host, previewGrid(d));
      if (previewData) show(previewData);
      else api.preview(pname, tname, 100).then((d) => { previewData = d; if (tab === 'preview') show(d); }).catch((e) => fill(host, h('div', { class: 'empty-state small' }, e.message)));
    }
    fill(el, head, kpis, tabs(tabList, tab, (x) => setTab(x, t)), body);
  }

  // columnPanel is the lowest level: one column of this table, with the
  // columns it reads (one step), its trace back to the sources, and the
  // columns of other tables that read it.
  function columnPanel(t, col) {
    const body = h('div', { class: 'column-body' });
    const panel = h('aside', { class: 'card column-panel', 'aria-label': 'Column ' + col.name },
      h('div', { class: 'column-head' },
        h('div', null,
          eyebrow('column', ['of table ', h('span', { class: 'mono' }, tname)]),
          h('h2', { class: 'mono', tabindex: -1 }, col.name)),
        h('a', { class: 'btn sm', href: tableHref(pname, tname, { tab: 'schema' }), 'aria-label': 'Close the column ' + col.name }, 'Close')),
      col.missing ? h('div', { class: 'note-box info' }, `This table has no column ${col.name}.`) : h('dl', { class: 'ov-facts column-facts' },
        h('div', null, h('dt', null, 'Type'), h('dd', { class: 'mono' }, col.type || '—')),
        h('div', null, h('dt', null, 'Nullable'), h('dd', null, col.nullable ? 'yes' : 'NOT NULL')),
        h('div', null, h('dt', null, 'Added'), h('dd', null, col.added_in ? ['in update ', updateLink(pname, col.added_in)] : 'initial'))),
      body);
    if (col.missing) return panel;
    const known = lineage.get(col.name);
    if (known) fill(body, columnLineage(known));
    else {
      body.append(h('div', { class: 'loading' }, 'Reading the lineage…'));
      readLineage(col.name).then((found) => { lineage.set(col.name, found); if (column === col.name && body.isConnected) fill(body, columnLineage(found)); });
    }
    return panel;
  }

  // readLineage reads the three lineage answers for one column. Each one
  // can fail on its own: a table whose pipeline has not compiled has none.
  async function readLineage(name) {
    const settle = (promise) => promise.then((value) => ({ value }), (error) => ({ error: error.message || String(error) }));
    const [graph, trace, impact] = await Promise.all([settle(api.lineageTable(pname, tname)), settle(api.lineageTrace(pname, tname, name)), settle(api.lineageImpact(pname, tname, name))]);
    const entry = graph.value ? (graph.value.columns || []).find((item) => item.name === name) : null;
    return {
      name,
      inputs: graph.error ? { error: graph.error } : { origin: entry?.origin || '', edges: entry?.edges || [] },
      // The answer names its column; one about another column is not this one's.
      trace: trace.error ? { error: trace.error } : trace.value.column === name ? { steps: trace.value.steps || [] } : { error: 'No lineage is recorded for this column.' },
      impact: impact.error ? { error: impact.error } : impact.value.column === name ? { columns: impact.value.columns || [] } : { error: 'No lineage is recorded for this column.' },
    };
  }

  function columnLineage(found) {
    const ref = (item, name) => (item.kind === 'source'
      ? h('span', null, h('span', { class: 'chip kind kind-source' }, 'source'), ' ', h('span', { class: 'mono' }, item.name), name ? h('span', { class: 'mono' }, '.' + name) : null)
      : h('a', { class: 'mono', href: tableHref(item.schema || pname, item.name, name && name !== '*' ? { tab: 'schema', column: name } : null) },
        (item.schema && item.schema !== pname ? item.schema + '.' : '') + item.name + (name ? '.' + name : '')));
    const failed = (part) => h('p', { class: 'muted' }, part.error);
    const derivation = (word) => h('span', { class: 'chip derivation' }, String(word).replace(/_/g, ' '));
    const inputs = found.inputs.error ? failed(found.inputs)
      : found.inputs.edges.length ? h('ul', { class: 'column-list' }, found.inputs.edges.map((edge) => h('li', null, derivation(edge.derivation), ' ', ref(edge.from, edge.column),
        edge.expression ? h('div', { class: 'sub mono' }, edge.expression) : null)))
        : h('p', { class: 'muted' }, found.inputs.origin ? `No input column: the value is ${found.inputs.origin}.` : 'No input column.');
    const trace = found.trace.error ? failed(found.trace)
      : found.trace.steps.length ? h('ol', { class: 'column-list column-trace' }, found.trace.steps.map((step) => h('li', { style: { paddingLeft: `calc(${step.depth} * var(--space-5))` } },
        derivation(step.derivation), ' ', ref(step, step.column), step.terminal ? h('span', { class: 'muted' }, ' · origin') : null)))
        : h('p', { class: 'muted' }, 'Nothing upstream.');
    const impact = found.impact.error ? failed(found.impact)
      : found.impact.columns.length ? h('ul', { class: 'column-list' }, found.impact.columns.map((item) => h('li', null, ref(item, item.column))))
        : h('p', { class: 'muted' }, 'No other column reads it.');
    return h('div', { class: 'stack' },
      h('section', null, h('h3', null, 'Comes from'), inputs),
      h('section', null, h('h3', null, 'Traced to its sources'), trace),
      h('section', null, h('h3', null, 'Read by'), impact));
  }

  await load();
  const live = liveReloader(async () => { if (tab !== 'preview') await load(); }, { filter: (ev) => !ev.data || !ev.data.pipeline || ev.data.pipeline === pname });
  return {
    el, onLive: live.onLive, destroy: live.destroy,
    // navigate opens another tab or column without mounting the page again.
    navigate({ query }) {
      const closed = column;
      column = query.get('column') || '';
      tab = column ? 'schema' : query.get('tab') || 'overview';
      if (shown) paint(shown);
      // The focus follows the panel: into it when it opens, back to the
      // column's link when it closes.
      if (column) el.querySelector('.column-panel h2')?.focus({ preventScroll: true });
      else if (closed) [...el.querySelectorAll('a[aria-current]'), ...el.querySelectorAll('.tbl a.name')].find((link) => link.textContent === closed)?.focus({ preventScroll: true });
      return true;
    },
  };
}

// watermarksCard lists the watermarks that reach a table: its own, those
// of the tables of its pipeline it reads, and those of another pipeline's
// tables whose change feed it reads, each with the pipeline that declares
// it and its latest value. It is null when none does.
function watermarksCard(pname, t) {
  const marks = t.watermarks || [];
  if (!marks.length && !t.watermark) return null;
  const from = (m) => {
    if (m.source) return h('span', null, 'pipeline ', pipelineLink(m.pipeline), ', through its table ', h('a', { href: tableHref(m.pipeline, m.table) }, m.table));
    if (m.table === t.name) return h('span', null, 'this table');
    return h('span', null, 'table ', h('a', { href: tableHref(pname, m.table) }, m.table), ' of this pipeline');
  };
  const own = t.watermark
    ? h('p', { class: 'watermark-own' }, 'This table commits its watermark on ', h('b', { class: 'mono' }, t.watermark.column), ': ',
      h('b', { title: t.watermark.time }, fmtTime(t.watermark.time, true)), ` as of v${t.watermark.version}.`)
    : null;
  const list = marks.length ? table([
    { label: 'Watermark', render: (m) => h('span', { class: 'name mono' }, m.name) },
    { label: 'Declared by', render: from },
    { label: 'Now', render: (m) => (m.time ? h('span', { title: m.time }, fmtTime(m.time, true)) : h('span', { class: 'muted' }, 'none yet')) },
    { label: 'Version', num: true, render: (m) => (m.version ? 'v' + m.version : '—') },
  ], marks, { compact: true }) : null;
  return card('Watermarks', h('div', { class: 'watermarks' }, own, list), { flush: !own, hint: 'rows below a watermark are late, and state below it is dropped' });
}

// deltaCopyCard says whether the table has a Delta copy (ADR-0042) that
// outside readers such as DuckDB and Spark read, and which table version
// its latest Delta commit holds.
function deltaCopyCard(t) {
  const copy = t.delta_copy;
  if (!copy) {
    return card('Delta copy', h('p', { class: 'muted delta-copy-off' }, 'This table has no Delta copy. ',
      "Turn one on with TBLPROPERTIES ('delta.copy' = 'true'), and outside readers such as DuckDB and Spark can read the table."));
  }
  const fact = (label, value) => h('div', null, h('dt', null, label), h('dd', null, value));
  const facts = h('dl', { class: 'ov-facts delta-copy-facts' },
    fact('Location', h('span', { class: 'mono delta-copy-location' }, copy.location || '—')),
    copy.written
      ? fact('Copied version', h('span', { class: 'delta-copy-version' }, `v${copy.table_version}`, h('span', { class: 'muted' }, ` · Delta version ${copy.delta_version}`)))
      : fact('Copied version', h('span', { class: 'muted delta-copy-version' }, 'none yet: the next commit of the table writes it')),
    copy.written ? fact('Copied', h('span', { title: fmtTime(copy.time, true) }, fmtAgo(copy.time))) : null,
    copy.written ? fact('Files', `${plural(copy.files, 'file')} · ${plural(copy.rows, 'row')} · ${fmtBytes(copy.bytes)}`) : null,
    fact('Weights', copy.weights === 'column' ? 'in the _weight column' : 'a row of weight n is n rows'));
  return card('Delta copy', h('div', { class: 'stack' },
    copy.error ? h('div', { class: 'error-box' }, h('b', null, 'Cannot read the Delta copy'), h('span', null, copy.error)) : null,
    facts), { hint: 'written with each commit of the table' });
}

// The four quality dimensions of the table (ADR-0038): what it declares for
// each one, and the status the last update and the freshness reading gave.
const QUALITY_BADGE = { ok: 'sem-ok', warn: 'sem-warning', breach: 'sem-error' };
function qualityCard(dimensions) {
  const ruleText = (rule) => (rule.name ? rule.name + ': ' : '') + rule.rule + (rule.source === 'expectation' || rule.source === 'gate' ? (rule.enforced ? '' : ' (warns only)') : '');
  return card('Quality', table([
    { label: 'Dimension', render: (d) => h('span', { class: 'name' }, d.name) },
    { label: 'Status', render: (d) => h('span', { class: 'badge ' + (QUALITY_BADGE[d.status] || 'outline'), title: d.detail || null }, d.status) },
    { label: 'Declared by', wide: true, render: (d) => (d.rules.length ? h('div', null, d.rules.map((rule) => h('div', { class: 'mono', title: rule.source }, ruleText(rule)))) : h('span', { class: 'muted' }, 'nothing declared')) },
    { label: 'Last measured', wide: true, render: (d) => (d.detail ? d.detail : h('span', { class: 'muted' }, '—')) },
  ], dimensions, { records: true, compact: true }), { flush: true, hint: 'from the contract, expectations, gates and freshness bound' });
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
