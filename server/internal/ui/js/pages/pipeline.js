// #/pipelines/NAME[/TAB] — one pipeline. Its header, alerts and numbers
// stay above the tabs, and each tab holds one level: Graph (its tables as a
// graph, and the data at a node), Updates, Tables, Sources, Backfills,
// Settings and Definition. The tab is the last part of the address.

import { h, fill, fmtNum, fmtBytes, fmtDur, fmtAgo, fmtIn, fmtTime, triggerText, stateColor, esc, now, sum, plural, OPEN, countUnit, PIPELINE_TABS, pipelineHref, tableHref, updateHref } from '../util.js';
import * as api from '../api.js';
import { barChart } from '../charts.js';
import { renderDAG, nodeTipHTML, framePipelines } from '../dag.js';
import { kpi, card, pageHead, table, stateBadge, causeText, controls, errorBox, pipelineLink, whenCell, budgetCard, budgetBadge, budgetValue, worstLimit, freshnessBadge, worstFreshness, linkTabs, kindChip, layerChip, decisionBadge, codeBlock, pageError, updateLink } from '../components.js';
import { liveReloader, repaint } from './live.js';
import { checksBadge } from '../checks.js';
import { inspector } from '../inspect.js';
import * as settingsPage from './settings.js';
import { backfillsPanel } from './backfills.js';

const TAB_LABEL = { graph: 'Graph', updates: 'Updates', tables: 'Tables', sources: 'Sources', backfills: 'Backfills', settings: 'Settings', definition: 'Definition' };
const UPDATES_SHOWN = 50;
const isTable = (node) => !['source', 'external'].includes(node.kind);

export async function mount(ctx) {
  const name = ctx.args.pipeline;
  let tab = PIPELINE_TABS.includes(ctx.args.tab) ? ctx.args.tab : PIPELINE_TABS[0];
  ctx.setCrumbs([{ label: 'Pipelines', href: '#/pipelines' }, { label: name, level: 'pipeline' }]);
  const el = h('div', { class: 'detail-page' });
  const top = h('div');
  const panel = h('div', { id: 'pipeline-panel', class: 'pipeline-panel' });
  const strip = linkTabs(PIPELINE_TABS.map((id) => ({ id, label: TAB_LABEL[id] })), tab,
    { hrefOf: (id) => pipelineHref(name, id), panel, label: 'Pipeline ' + name });
  el.append(top, strip.el, panel);
  let lastSig = '', dagBox = null;
  // The newest state: the pipeline, its updates, the links between
  // pipelines and what the editor says about it.
  let latest = null;
  // Updates read with "Load older", and where the next older page starts.
  let older = [], olderFrom = undefined, olderBusy = false;
  // Read only when their tab opens: table sizes from the catalog, and the
  // SQL of each table.
  let catalog = null, definitions = null;
  // The Settings tab is the settings page, mounted once and kept.
  let settings = null;
  // The Backfills tab is built once, so its form keeps what was typed.
  let backfills = null;
  // The data panel keeps its own live stream and its own state, so it is
  // built once and moved, never rebuilt by a repaint.
  const dataPanel = api.FIXTURES ? null : inspector({ pipeline: name });
  // Whether the editor can open this pipeline, asked once per visit.
  const editing = api.FIXTURES ? Promise.resolve(null) : api.get('/api/editor/pipelines')
    .then((found) => (found.pipelines || []).find((item) => item.name === name) || null, () => null);

  async function load() {
    const [p, ups, all, edit] = await Promise.all([api.pipeline(name), api.updates(name, { limit: UPDATES_SHOWN }), api.pipelines().catch(() => ({ links: [] })), editing]);
    const r = reconcile(p, ups.updates);
    latest = { p: r.p, ups: r.ups, links: all.links || [], edit, before: ups.before };
    if (olderFrom === undefined) olderFrom = ups.before;
    if (tab === 'tables') catalog = await tableStats().catch(() => catalog);
    repaint(top, paintTop);
    repaint(panel, paintPanel);
  }

  // tableStats reads the rows, size and last commit of each table from the
  // catalog schema of this pipeline.
  async function tableStats() {
    const tree = await api.catalogTree();
    const stats = new Map();
    for (const catalogView of tree.catalogs) {
      for (const schema of catalogView.schemas) {
        if (schema.pipeline !== name && schema.name !== name) continue;
        for (const entry of schema.tables) stats.set(entry.name, { ...entry.stats, catalog: catalogView.name, schema: schema.name });
      }
    }
    return stats;
  }

  // readDefinitions reads the SQL of each table of a SQL pipeline.
  async function readDefinitions(p) {
    const names = p.graph.nodes.filter(isTable).map((node) => node.name);
    const found = await Promise.all(names.map((table) => api.table(name, table).then((detail) => [table, detail.sql || ''], () => [table, ''])));
    return new Map(found);
  }

  // open reads what a tab needs the first time it is shown, then paints it.
  function open() {
    strip.select(tab);
    repaint(panel, paintPanel);
    if (tab === 'tables' && !catalog) tableStats().then((stats) => { catalog = stats; if (tab === 'tables') repaint(panel, paintPanel); }, () => {});
    if (tab === 'definition' && !definitions && latest?.p.origin === 'sql') {
      readDefinitions(latest.p).then((found) => { definitions = found; if (tab === 'definition') repaint(panel, paintPanel); });
    }
  }

  function graphOf(p, links) {
    const nodes = p.graph.nodes.map((n) => ({
      ...n,
      href: isTable(n) ? tableHref(name, n.name) : n.kind === 'external' && n.pipeline ? tableHref(n.pipeline, n.name) : null,
    }));
    const edges = p.graph.edges.map((e) => ({ ...e, cross: nodes.find((n) => n.id === e.from)?.kind === 'external' }));
    // upstream pipelines' tables in their frames, readers as chips on the right
    return framePipelines(name, { nodes, edges }, { links });
  }

  function paintTop() {
    const { p, ups, edit } = latest;
    const cur = p.current_update;
    const last = p.last_update;
    const lu = cur || last;
    // success counts completed against failed; waiting, canceled and open updates count as neither
    const done = ups.filter((u) => u.state === 'completed' || u.state === 'failed');
    const okRate = done.length ? done.filter((u) => u.state === 'completed').length / done.length : null;
    const downstreams = p.downstreams || [];
    const head = pageHead({
      level: 'pipeline', detail: p.origin === 'sql' ? 'SQL' : 'Go',
      title: name, chips: [stateBadge(p.state, { lg: true }), p.budget ? budgetBadge(p.budget, { lg: true }) : null],
      sub: [
        h('span', null, triggerText(p.trigger)),
        p.compute ? h('span', null, 'compute ', h('b', null, p.compute)) : null,
        h('span', null, cur ? `update #${cur.id} running` : p.next_check ? 'next check ' + fmtIn(p.next_check) : 'no check scheduled'),
        h('span', null, p.origin === 'sql' ? (p.path === '.' ? 'Project root' : p.path || 'SQL pipeline') : 'Go pipeline'),
        p.upstreams.length ? h('span', null, 'reads from ', p.upstreams.flatMap((u, i) => [i ? ', ' : '', pipelineLink(u)])) : null,
        downstreams.length ? h('span', null, 'read by ', downstreams.flatMap((u, i) => [i ? ', ' : '', pipelineLink(u)])) : null],
      actions: [
        api.FIXTURES || api.INFO.read_only ? null : h('button', { class: 'btn', type: 'button', ...(api.can('operator', name) ? {} : { disabled: true, title: api.whyNot('operator', name), 'data-needs-role': 'operator' }),
          onclick: () => settingsPage.runWithDialog(name, null, () => live.now()) }, 'Run with…'),
        editButton(name, edit),
        controls(p, () => live.now())],
    });

    const alerts = [];
    if (p.state === 'failed') {
      const title = last?.state === 'failed'
        ? [updateLink(name, last.id, 'Update #' + last.id), ' failed']
        : 'Pipeline failed';
      alerts.push(errorBox(title, p.error || last?.error));
    }
    if (p.run_override) alerts.push(h('div', { class: 'warn-box' }, h('b', null, 'Running with its own settings. '),
      `Update #${p.run_override.update_id} runs with ${p.run_override.reason.replace(/^run with /, '')}. The saved settings come back when it ends.`,
      ' ', h('a', { href: pipelineHref(name, 'settings') }, 'Settings')));
    if (p.state === 'waiting' && p.waiting) alerts.push(h('div', { class: 'warn-box' }, h('b', null, 'Waiting for input. '), p.waiting));
    if (p.budget && p.budget.held) {
      const limit = (p.budget.limits || []).find((l) => l.dimension === p.budget.held_by);
      alerts.push(errorBox('Held by its cost budget',
        limit ? `${limit.dimension} used ${budgetValue(limit.used, limit.unit)} of ${budgetValue(limit.limit, limit.unit)} ${limit.window === 'epoch' ? 'in one epoch' : 'in the current ' + limit.window}.` : ''));
    }
    if (p.state === 'queued' && p.queued) alerts.push(h('div', { class: 'warn-box', style: { borderColor: 'var(--border-strong)', background: 'var(--surface-panel)' } }, h('b', { style: { color: 'var(--status-waiting-fg)' } }, 'Queued. '), p.queued.reason || '',
      p.queued.since ? h('span', { class: 'muted' }, ` · queued for ${fmtDur(Math.max(0, now() - Date.parse(p.queued.since)))}`) : null));
    if (p.maintenance) alerts.push(h('div', { class: 'warn-box' }, h('b', null, 'In maintenance. '),
      `The maintenance window of ${p.maintenance.pool ? 'pool ' + p.maintenance.pool : 'this pipeline'}${p.maintenance.reason ? ' (' + p.maintenance.reason + ')' : ''} holds it until ${fmtTime(p.maintenance.until, true)} (${fmtIn(p.maintenance.until)}). It starts no update by itself until then; a run you start still runs.`));
    if (p.retries_stopped) alerts.push(errorBox('Not tried again by itself', `${p.retries_stopped}. Run it, fully refresh it, resume it or change its settings to start it again.`));
    const late = worstFreshness(p.freshness);
    if (late && late.level !== 'ok') {
      alerts.push(h('div', { class: 'warn-box' },
        h('b', null, late.level === 'breach' ? `Table ${late.table} is past its freshness bound. ` : `Table ${late.table} is falling behind. `),
        `${late.measure} is ${fmtDur(late.age_seconds * 1000)}, ${fmtDur((late.error_after_seconds || 0) * 1000)} allowed`,
        late.cause ? h('div', { class: 'sub' }, late.cause) : null));
    }
    const failing = p.sources.filter((source) => source.error);
    if (failing.length) {
      alerts.push(h('div', { class: 'warn-box' }, h('b', null, `${plural(failing.length, 'source')} cannot be read. `),
        failing.map((source) => source.name).join(', '), ' ', h('a', { href: pipelineHref(name, 'sources') }, 'Sources')));
    }

    const tables = p.graph.nodes.filter(isTable);
    const kpis = h('div', { class: 'kpis' },
      kpi(cur ? 'Running for' : 'Last duration', cur ? fmtDur(now() - cur.started) : fmtDur(last?.duration_ms), { accent: cur ? 'running' : null, d: lu ? [updateLink(name, lu.id, 'Update #' + lu.id), ' · ', fmtAgo(lu.started)] : 'no updates yet' }),
      kpi('Rows changed', last ? fmtNum(last.rows_added + last.rows_removed) : '—', { d: last ? `+${fmtNum(last.rows_added)}  −${fmtNum(last.rows_removed)} in #${last.id}` : '' }),
      kpi('Tables', String(tables.length), { d: `${p.sources.length} source${p.sources.length === 1 ? '' : 's'}` }),
      kpi('Backlog', fmtNum(p.backlog), { d: p.backlog ? 'waiting to be read' : 'caught up', accent: p.backlog > 5 ? 'failed' : null }),
      last && last.exp_passed + last.exp_failed ? kpi('Expectations', fmtNum(last.exp_failed) + ' failed', { d: `${plural(last.exp_passed, 'row')} passed`, accent: last.exp_failed ? 'failed' : null }) : kpi('Expectations', '—', { d: 'none checked' }),
      kpi('Success rate', okRate == null ? '—' : (okRate * 100).toFixed(0) + '%', { accent: okRate === 1 ? 'ok' : null, d: done.length ? `last ${plural(done.length, 'finished update')}` : 'no finished updates' }),
      budgetKPI(p.budget));
    fill(top, head, alerts.length ? h('div', { class: 'stack', style: { marginBottom: 'var(--space-6)' } }, alerts) : null, kpis);
    strip.count('tables', tables.length);
    strip.count('sources', p.sources.length);
  }

  function paintPanel() {
    const { p } = latest;
    if (tab === 'graph') return fill(panel, graphTab(p));
    if (tab === 'updates') return fill(panel, updatesTab(p));
    if (tab === 'tables') return fill(panel, tablesTab(p));
    if (tab === 'sources') return fill(panel, sourcesTab(p));
    if (tab === 'definition') return fill(panel, definitionTab(p));
    if (tab === 'settings') return settingsTab();
    if (tab === 'backfills') return backfillsTab();
  }

  function graphTab(p) {
    const lu = p.current_update || p.last_update;
    const graph = graphOf(p, latest.links);
    const sig = JSON.stringify(graph);
    if (sig !== lastSig || !dagBox) {
      lastSig = sig;
      dagBox = renderDAG(graph, { nodeTip: nodeTipHTML, maxHeight: 560, ariaLabel: `Table graph of ${name}`, pipeline: name });
    }
    return h('div', { class: 'stack' },
      card(`Tables in ${name}`, dagBox, { hint: lu ? `Update #${lu.id} · select a table for details` : '', tools: lu ? h('a', { class: 'btn sm', href: updateHref(name, lu.id) }, 'Open update #' + lu.id) : null }),
      dataPanel && card('Data at a node', dataPanel.el, { flush: true, hint: 'Inspect rows without writing data.' }));
  }

  function updatesTab(p) {
    const known = new Set(latest.ups.map((u) => String(u.id)));
    const ups = latest.ups.concat(older.filter((u) => !known.has(String(u.id))));
    const chrono = ups.slice(0, UPDATES_SHOWN).reverse();
    const durChart = barChart({
      bars: chrono.map((u) => ({
        value: u.duration_ms ?? (u.started ? now() - u.started : 0), color: stateColor(u.state),
        tip: `<div class="tt-title">Update #${esc(u.id)}</div><div class="tt-kv"><span>State</span><b>${esc(u.state)}</b></div><div class="tt-kv"><span>Cause</span><b>${esc(u.cause)}</b></div><div class="tt-kv"><span>Duration</span><b>${esc(fmtDur(u.duration_ms))}</b></div>`,
        onClick: () => { location.hash = updateHref(name, u.id); },
      })),
      yFormat: (v) => fmtDur(v), height: 170, xLabel: (i) => '#' + chrono[i].id,
    });
    const rowsChart = barChart({
      bars: chrono.map((u) => ({
        stack: [{ value: u.rows_added, color: 'var(--status-ok-solid)' }, { neg: -u.rows_removed, color: 'var(--status-error-solid)' }],
        tip: `<div class="tt-title">Update #${esc(u.id)}</div><div class="tt-kv"><span>Added</span><b>+${esc(fmtNum(u.rows_added))}</b></div><div class="tt-kv"><span>Removed</span><b>−${esc(fmtNum(u.rows_removed))}</b></div>` + (u.recomputed.length ? `<div class="tt-note">Recomputed: ${esc(u.recomputed.join(', '))}</div>` : ''),
        onClick: () => { location.hash = updateHref(name, u.id); },
      })),
      height: 170, xLabel: (i) => '#' + chrono[i].id, legend: [{ name: 'Rows added', color: 'var(--status-ok-solid)' }, { name: 'Rows removed', color: 'var(--status-error-solid)' }],
    });
    const notes = (u) => [u.full_refresh ? 'full refresh' : u.recomputed.length ? 'recomputed ' + u.recomputed.join(', ') : '',
      u.schema_changes.length ? 'schema changed' : '', u.exp_failed ? `${fmtNum(u.exp_failed)} rows failed expectations` : '', u.error || ''].filter(Boolean).join(' · ');
    const list = table([
      { label: 'Update', render: (u) => h('b', null, updateLink(name, u.id)) },
      { label: 'State', render: (u) => stateBadge(u.state) },
      { label: 'Cause', render: (u) => h('div', null, causeText(u.cause), u.reason ? h('div', { class: 'sub' }, u.reason) : null) },
      { label: 'Started', render: (u) => (u.started ? h('span', { title: fmtTime(u.started, true) }, fmtAgo(u.started)) : '—') },
      { label: 'Duration', num: true, render: (u) => (u.state === 'running' ? h('span', { class: 'live-dur' }, fmtDur(now() - u.started) + '…') : fmtDur(u.duration_ms)) },
      { label: 'Rows', num: true, render: (u) => `+${fmtNum(u.rows_added)} −${fmtNum(u.rows_removed)}` },
      ups.some((u) => u.checks) && { label: 'Checks', render: (u) => checksBadge(u.checks) || h('span', { class: 'muted' }, '—') },
      { label: 'Notes', wide: true, render: (u) => notes(u) && h('span', { class: u.error && 'text-error' }, notes(u)) },
    ].filter(Boolean), ups, { records: true, compact: true, empty: 'No updates yet.', onRow: (u) => { location.hash = updateHref(name, u.id); } });
    const more = olderFrom ? h('div', { class: 'load-more' }, h('button', { class: 'btn', type: 'button', 'data-focus': 'older', disabled: olderBusy || null, onclick: loadOlder }, olderBusy ? 'Loading…' : 'Load older updates')) : null;
    return h('div', { class: 'stack' },
      h('div', { class: 'grid g2' }, card('Update duration', durChart, { hint: `last ${plural(chrono.length, 'update')}` }), card('Rows added and removed', rowsChart)),
      card('Updates', h('div', null, list, more), { flush: true, hint: plural(ups.length, 'update') + ' shown',
        tools: h('a', { href: '#/events?pipeline=' + encodeURIComponent(name) }, 'Event log') }),
      budgetCard(p.budget));
  }

  async function loadOlder() {
    if (!olderFrom || olderBusy) return;
    olderBusy = true;
    repaint(panel, paintPanel);
    try {
      const page = await api.updates(name, { before: olderFrom, limit: UPDATES_SHOWN });
      older = older.concat(page.updates);
      olderFrom = page.before;
    } catch (error) {
      console.warn('older updates', error);
    } finally {
      olderBusy = false;
      if (tab === 'updates') repaint(panel, paintPanel);
    }
  }

  function tablesTab(p) {
    const freshness = new Map((p.freshness || []).map((fresh) => [fresh.table, fresh]));
    const rows = p.graph.nodes.filter(isTable).map((node) => ({ node, stats: catalog?.get(node.name) || null, fresh: freshness.get(node.name) || null }));
    const measured = (entry, read) => (entry.stats ? read(entry.stats) : h('span', { class: 'muted', title: catalog ? 'not in the catalog' : 'reading the catalog' }, '—'));
    return card(`Tables in ${name}`, table([
      { label: 'Table', render: (entry) => h('div', null, h('div', { class: 'name' }, h('a', { href: tableHref(name, entry.node.name) }, entry.node.name))) },
      { label: 'Kind', render: (entry) => h('span', { class: 'row' }, kindChip(entry.node.kind), layerChip(entry.node.layer)) },
      { label: 'Rows', num: true, render: (entry) => (entry.node.rows != null ? fmtNum(entry.node.rows) : measured(entry, (stats) => fmtNum(stats.rows))) },
      { label: 'Size', num: true, render: (entry) => measured(entry, (stats) => fmtBytes(stats.bytes)) },
      { label: 'Last commit', render: (entry) => measured(entry, (stats) => (stats.last_commit ? whenCell(stats.last_commit) : h('span', { class: 'muted' }, 'never'))) },
      { label: 'Freshness', render: (entry) => (entry.fresh ? freshnessBadge(entry.fresh) : h('span', { class: 'muted', title: 'the table declares no freshness bound' }, 'no bound')) },
      { label: 'Last update', render: (entry) => (entry.node.decision ? decisionBadge(entry.node.decision) : h('span', { class: 'muted' }, '—')) },
    ], rows, { records: true, compact: true, empty: 'This pipeline has no tables.', onRow: (entry) => { location.hash = tableHref(name, entry.node.name); } }),
    { flush: true, hint: catalog ? 'rows, size and last commit from the catalog' : 'reading the catalog…' });
  }

  function sourcesTab(p) {
    const srcCols = [
      { label: 'Source', render: (s) => h('div', null, h('div', { class: 'name' }, s.kind === 'table' && s.name.includes('.') ? h('a', { href: tableHref(s.name.slice(0, s.name.indexOf('.')), s.name.slice(s.name.indexOf('.') + 1)) }, s.name) : s.name), h('div', { class: 'sub mono' }, s.path || ''), s.error ? h('div', { class: 'sub text-error pipeline-reason', title: s.error }, s.error) : null) },
      { label: 'Kind', render: (s) => h('span', { class: 'chip kind kind-' + (s.kind === 'table' ? 'external' : 'source') }, s.kind === 'table' ? 'upstream table' : s.kind === 'manual' ? 'Manual table' : s.kind === 'kafka' ? 'Kafka' : s.kind === 'delta' ? 'Delta Lake' : `files${s.format ? ' · ' + s.format : ''}`) },
      { label: 'Last check', render: (s) => whenCell(s.last_check) },
      { label: 'Last new input', render: (s) => whenCell(s.last_new_input) },
      { label: 'Position', render: (s) => h('span', { class: 'mono sub' }, s.offset || '—') },
      { label: 'Poll', num: true, render: (s) => fmtDur(s.poll_ms) },
      { label: 'Backlog', num: true, render: (s) => (s.backlog == null || s.backlog < 0 ? h('span', { class: 'muted', title: 'unknown: the source could not be read' }, '—') : s.backlog ? h('div', null, h('b', { style: { color: 'var(--status-warning-fg)' } }, countUnit(s.backlog, s.backlog_unit)), s.backlog_bytes > 0 ? h('div', { class: 'sub' }, fmtBytes(s.backlog_bytes)) : null) : h('span', { class: 'muted' }, countUnit(0, s.backlog_unit))) },
    ];
    const bytes = sum(p.sources, (s) => s.backlog_bytes || 0);
    return card('Sources', table(srcCols, p.sources, { records: true, empty: 'No sources.' }), { flush: true, hint: `total backlog ${fmtNum(sum(p.sources, (s) => Math.max(0, s.backlog || 0)))}${bytes ? ' · ' + fmtBytes(bytes) : ''}` });
  }

  function definitionTab(p) {
    const edit = latest.edit;
    const editor = api.FIXTURES ? h('p', { class: 'muted' }, 'The editor is not available with recorded data.')
      : edit?.editable ? h('div', { class: 'row' }, h('span', null, 'The editor can open this pipeline', edit.path ? [' from ', h('span', { class: 'mono' }, edit.path)] : null, '.'),
        h('a', { class: 'btn primary', href: '#/editor/' + encodeURIComponent(name) }, 'Open in editor'))
        : h('div', { class: 'note-box info' }, h('b', null, 'The editor cannot open this pipeline. '), edit?.reason || 'The editor did not list it.');
    const sql = p.origin !== 'sql' ? h('p', { class: 'muted' }, 'A Go pipeline: its definition is Go code, which the dashboard does not show.')
      : !definitions ? h('div', { class: 'loading' }, 'Reading the definition of each table…')
        : h('div', { class: 'stack' }, [...definitions].map(([table, text]) => h('div', null,
          h('h3', { class: 'definition-table mono' }, h('a', { href: tableHref(name, table, { tab: 'plan' }) }, table)),
          text ? codeBlock(text) : h('p', { class: 'muted' }, 'The server sent no SQL for this table.'))));
    return h('div', { class: 'stack' },
      card('Definition', h('div', { class: 'stack' },
        h('dl', { class: 'ov-facts' },
          h('div', null, h('dt', null, 'Written in'), h('dd', null, p.origin === 'sql' ? 'SQL' : 'Go')),
          p.path ? h('div', null, h('dt', null, 'Path'), h('dd', { class: 'mono' }, p.path)) : null,
          h('div', null, h('dt', null, 'Tables'), h('dd', null, String(p.graph.nodes.filter(isTable).length)))),
        editor), { hint: 'what the pipeline is, and whether the editor can change it' }),
      card(p.origin === 'sql' ? 'Definition of each table' : 'Code', sql, p.origin === 'sql' ? { hint: 'as the server compiled it' } : {}),
      p.config ? card('Configuration', h('pre', { class: 'code pipeline-config' }, JSON.stringify(p.config, null, 2)), { hint: 'as the server reads it' }) : null);
  }

  function settingsTab() {
    if (settings?.el) {
      if (!panel.contains(settings.el)) fill(panel, settings.el);
      return;
    }
    if (settings) return; // still mounting
    settings = {};
    fill(panel, h('div', { class: 'loading' }, 'Loading…'));
    settingsPage.mount({ args: { pipeline: name }, query: new URLSearchParams(), setCrumbs() {}, setQuery() {} })
      .then((mounted) => { settings = mounted; if (tab === 'settings') fill(panel, settings.el); },
        (error) => { settings = null; if (tab === 'settings') fill(panel, pageError(error, () => settingsTab())); });
  }

  // backfillsTab reads the backfills again each time the page does, so the
  // state of each value follows a running backfill.
  function backfillsTab() {
    if (!backfills) backfills = backfillsPanel(name);
    if (!panel.contains(backfills.el)) fill(panel, backfills.el);
    backfills.load();
  }

  // budgetKPI is the tightest of a pipeline's limits, beside the rest.
  function budgetKPI(b) {
    if (!b) return null;
    const worst = worstLimit(b);
    if (!worst) return kpi('Budget', '—', { d: 'no limits declared' });
    return kpi('Budget used', (Math.min(worst.ratio || 0, 9.99) * 100).toFixed(0) + '%',
      { d: `${worst.dimension}: ${budgetValue(worst.used, worst.unit)} of ${budgetValue(worst.limit, worst.unit)}`,
        accent: b.held ? 'failed' : worst.ratio >= 0.8 ? 'waiting' : null });
  }

  await load();
  open();
  const live = liveReloader(load, { host: el, tick: 5000, filter: (ev) => !ev.data || !ev.data.pipeline || ev.data.pipeline === name || ev.type === 'reconnected' });
  return {
    el, onLive: live.onLive,
    // navigate takes a new tab without mounting the page again.
    navigate({ args }) {
      const next = PIPELINE_TABS.includes(args.tab) ? args.tab : PIPELINE_TABS[0];
      if (next !== tab) { tab = next; open(); }
      return true;
    },
    destroy: () => { dataPanel?.destroy(); settings?.destroy?.(); live.destroy(); },
  };
}

// reconcile makes the header, the KPIs and the updates rail agree. The
// pipeline and its update list are two requests, and an update can finish
// between them, so the same update can arrive as running in one and finished
// in the other. An update only moves forward, so the finished copy wins, and
// the pipeline state follows the update it shows.
const BUSY = new Set(['running', 'recomputing']);
const idNum = (u) => (u && u.id != null && !isNaN(+u.id) ? +u.id : -Infinity);
export function reconcile(p, ups) {
  const best = new Map();
  const put = (u) => {
    if (!u || u.id == null) return;
    const k = String(u.id), o = best.get(k);
    if (!o || (OPEN.has(o.state) && !OPEN.has(u.state))) best.set(k, u);
  };
  ups.forEach(put); put(p.current_update); put(p.last_update);
  const pick = (u) => (u ? best.get(String(u.id)) : null);
  let list = ups.map(pick);
  if (p.current_update && !list.some((u) => String(u.id) === String(p.current_update.id))) list = [pick(p.current_update), ...list].sort((a, b) => idNum(b) - idNum(a));
  let cur = pick(p.current_update), last = pick(p.last_update);
  if (cur && !OPEN.has(cur.state)) { if (idNum(cur) >= idNum(last)) last = cur; cur = null; }
  const newest = list[0];
  if (!cur && newest && BUSY.has(newest.state) && idNum(newest) > idNum(last)) cur = newest;
  if (newest && !OPEN.has(newest.state) && idNum(newest) > idNum(last)) last = newest;
  let state = p.state;
  if (state !== 'paused') {
    if (cur && BUSY.has(cur.state)) state = cur.state;
    else if (!cur && BUSY.has(state)) state = last?.state === 'failed' ? 'failed' : 'idle';
  }
  return { p: { ...p, state, current_update: cur, last_update: last }, ups: list };
}

// editButton is always on the pipeline page: a link to the editor, or a
// disabled button whose title says why the editor cannot open it.
function editButton(name, edit) {
  if (api.FIXTURES) return null;
  if (edit?.editable) return h('a', { class: 'btn', id: 'pl-edit', href: '#/editor/' + encodeURIComponent(name) }, 'Edit pipeline');
  const reason = edit?.reason || 'The editor cannot open this pipeline.';
  return h('button', { class: 'btn', id: 'pl-edit', type: 'button', disabled: true, title: reason }, 'Edit pipeline');
}
