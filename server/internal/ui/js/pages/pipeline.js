// #/pipeline/NAME — one pipeline: its table graph, updates, sources, trends.

import { h, fill, fmtNum, fmtBytes, fmtDur, fmtAgo, fmtIn, fmtTime, triggerText, stateClass, stateColor, esc, now, clear, sum, plural, OPEN, countUnit } from '../util.js';
import * as api from '../api.js';
import { barChart } from '../charts.js';
import { renderDAG, nodeTipHTML } from '../dag.js';
import { kpi, card, sectionMenu, table, stateBadge, causeText, controls, errorBox, pipelineLink, whenCell, budgetCard, budgetBadge, budgetValue, worstLimit, freshnessBadge, worstFreshness } from '../components.js';
import { liveReloader, repaint } from './live.js';
import { inspector } from '../inspect.js';
import { runWithDialog } from './settings.js';

export async function mount(ctx) {
  const name = ctx.args.pipeline;
  ctx.setCrumbs([{ label: 'Pipelines', href: '#/pipelines' }, { label: name }]);
  const el = h('div', { class: 'detail-page' });
  const jumps = sectionMenu();
  let lastSig = '', dagBox = null;
  // The data panel keeps its own live stream and its own state, so it is
  // built once and moved, never rebuilt by a repaint.
  const panel = api.FIXTURES ? null : inspector({ pipeline: name });
  // Whether the editor can open this pipeline, asked once per visit.
  const editing = api.FIXTURES ? Promise.resolve(null) : api.get('/api/editor/pipelines')
    .then((found) => (found.pipelines || []).find((item) => item.name === name) || null, () => null);

  async function load() {
    const [p, ups, all, edit] = await Promise.all([api.pipeline(name), api.updates(name, { limit: 50 }), api.pipelines().catch(() => ({ links: [] })), editing]);
    const r = reconcile(p, ups.updates);
    repaint(el, () => paint(r.p, r.ups, all.links || [], edit));
  }

  function graphOf(p, links) {
    const nodes = p.graph.nodes.map((n) => {
      const isTable = !['source', 'external'].includes(n.kind);
      return {
        ...n,
        href: isTable ? `#/table/${encodeURIComponent(name)}/${encodeURIComponent(n.name)}` : n.kind === 'external' && n.pipeline ? `#/table/${encodeURIComponent(n.pipeline)}/${encodeURIComponent(n.name)}` : null,
      };
    });
    const edges = p.graph.edges.map((e) => ({ ...e, cross: nodes.find((n) => n.id === e.from)?.kind === 'external' }));
    // downstream pipelines that read this pipeline's tables
    for (const l of links) {
      if (l.from.pipeline !== name || l.to.pipeline === name) continue;
      const id = `${l.to.pipeline}.${l.to.table}`;
      if (!nodes.some((n) => n.id === id)) nodes.push({ id, name: l.to.table, kind: 'external', direction: 'down', pipeline: l.to.pipeline, status: 'idle', href: `#/pipeline/${encodeURIComponent(l.to.pipeline)}` });
      edges.push({ from: l.from.table, to: id, rows: l.rows, cross: true });
    }
    return { nodes, edges };
  }

  function paint(p, ups, links, edit) {
    const cur = p.current_update;
    const last = p.last_update;
    const lu = cur || last;
    // success counts completed against failed; waiting, canceled and open updates count as neither
    const done = ups.filter((u) => u.state === 'completed' || u.state === 'failed');
    const okRate = done.length ? done.filter((u) => u.state === 'completed').length / done.length : null;
    const head = h('div', { class: 'page-head' },
      h('div', null,
        h('h1', null, name, stateBadge(p.state, { lg: true }), p.budget ? budgetBadge(p.budget, { lg: true }) : null),
        h('div', { class: 'sub' },
          h('span', null, triggerText(p.trigger)),
          p.compute ? h('span', null, 'compute ', h('b', null, p.compute)) : null,
          h('span', null, cur ? `update #${cur.id} running` : p.next_check ? 'next check ' + fmtIn(p.next_check) : 'no check scheduled'),
          h('span', null, p.origin === 'sql' ? p.path || 'SQL pipeline' : 'Go pipeline'),
          p.upstreams.length ? h('span', null, 'reads from ', p.upstreams.flatMap((u, i) => [i ? ', ' : '', pipelineLink(u)])) : null)),
      h('div', { class: 'actions' },
        api.FIXTURES ? null : h('a', { class: 'btn', href: '#/pipeline/' + encodeURIComponent(name) + '/settings' }, 'Settings'),
        api.FIXTURES || api.INFO.read_only ? null : h('button', { class: 'btn', type: 'button', onclick: () => runWithDialog(name, null, () => live.now()) }, 'Run with…'),
        editButton(name, edit),
        controls(p, () => live.now())));

    const alerts = [];
    if (p.state === 'failed' && (p.error || last?.error)) alerts.push(errorBox(`Update #${last?.id ?? ''} failed`, p.error || last.error));
    if (p.run_override) alerts.push(h('div', { class: 'warn-box' }, h('b', null, 'Running with its own settings. '),
      `Update #${p.run_override.update_id} runs with ${p.run_override.reason.replace(/^run with /, '')}. The saved settings come back when it ends.`,
      ' ', h('a', { href: '#/pipeline/' + encodeURIComponent(name) + '/settings' }, 'Settings')));
    if (p.state === 'waiting' && p.waiting) alerts.push(h('div', { class: 'warn-box' }, h('b', null, 'Waiting for input. '), p.waiting));
    if (p.budget && p.budget.held) {
      const limit = (p.budget.limits || []).find((l) => l.dimension === p.budget.held_by);
      alerts.push(errorBox('Held by its cost budget',
        limit ? `${limit.dimension} used ${budgetValue(limit.used, limit.unit)} of ${budgetValue(limit.limit, limit.unit)} ${limit.window === 'epoch' ? 'in one epoch' : 'in the current ' + limit.window}.` : ''));
    }
    if (p.state === 'queued' && p.queued) alerts.push(h('div', { class: 'warn-box', style: { borderColor: 'var(--border-strong)', background: 'var(--surface-panel)' } }, h('b', { style: { color: 'var(--status-waiting-fg)' } }, 'Queued. '), p.queued.reason || ''));
    const late = worstFreshness(p.freshness);
    if (late && late.level !== 'ok') {
      alerts.push(h('div', { class: 'warn-box' },
        h('b', null, late.level === 'breach' ? `Table ${late.table} is past its freshness bound. ` : `Table ${late.table} is falling behind. `),
        `${late.measure} is ${fmtDur(late.age_seconds * 1000)}, ${fmtDur((late.error_after_seconds || 0) * 1000)} allowed`,
        late.cause ? h('div', { class: 'sub' }, late.cause) : null));
    }

    const kpis = h('div', { class: 'kpis' },
      kpi(cur ? 'Running for' : 'Last duration', cur ? fmtDur(now() - cur.started) : fmtDur(last?.duration_ms), { accent: cur ? 'running' : null, d: lu ? `update #${lu.id} · ${fmtAgo(lu.started)}` : 'no updates yet' }),
      kpi('Rows changed', last ? fmtNum(last.rows_added + last.rows_removed) : '—', { d: last ? `+${fmtNum(last.rows_added)}  −${fmtNum(last.rows_removed)} in #${last.id}` : '' }),
      kpi('Tables', String(p.graph.nodes.filter((n) => !['source', 'external'].includes(n.kind)).length), { d: `${p.sources.length} source${p.sources.length === 1 ? '' : 's'}` }),
      kpi('Backlog', fmtNum(p.backlog), { d: p.backlog ? 'waiting to be read' : 'caught up', accent: p.backlog > 5 ? 'failed' : null }),
      last && last.exp_passed + last.exp_failed ? kpi('Expectations', fmtNum(last.exp_failed) + ' failed', { d: `${plural(last.exp_passed, 'row')} passed`, accent: last.exp_failed ? 'failed' : null }) : kpi('Expectations', '—', { d: 'none checked' }),
      kpi('Success rate', okRate == null ? '—' : (okRate * 100).toFixed(0) + '%', { d: done.length ? `last ${plural(done.length, 'finished update')}` : 'no finished updates' }),
      budgetKPI(p.budget));

    const graph = graphOf(p, links);
    const sig = JSON.stringify(graph);
    if (sig !== lastSig || !dagBox) {
      lastSig = sig;
      dagBox = renderDAG(graph, { nodeTip: nodeTipHTML, maxHeight: 560, ariaLabel: `Table graph of ${name}` });
    }

    // updates rail
    const historyScroll = el.querySelector('.update-list')?.scrollTop || 0;
    const rail = h('div', { class: 'update-list' }, ups.length ? ups.map((u) => h('a', { class: 'uitem', href: `#/update/${encodeURIComponent(name)}/${encodeURIComponent(u.id)}` },
      stateBadge(u.state),
      h('span', { class: 't' }, `#${u.id}`, h('span', { class: 'muted', style: { fontWeight: 'var(--weight-regular)', marginLeft: 'var(--space-4)' }, title: u.reason || '' }, causeText(u.cause))),
      h('span', { class: 'r' }, u.state === 'running' ? h('span', { class: 'live-dur' }, fmtDur(now() - u.started) + '…') : fmtDur(u.duration_ms)),
      h('span', { class: 'm' }, h('span', { title: fmtTime(u.started, true) }, fmtAgo(u.started)), h('span', null, `+${fmtNum(u.rows_added)} −${fmtNum(u.rows_removed)}`),
        u.full_refresh ? h('span', { class: 'dec dec-full_refresh' }, 'full refresh') : u.recomputed.length ? h('span', { class: 'dec dec-recompute' }, 'recompute') : null,
        u.schema_changes.length ? h('span', { class: 'schema-change' }, 'schema') : null,
        u.exp_failed ? h('span', { class: 'dec dec-waiting' }, `${fmtNum(u.exp_failed)} failed`) : null))) : h('div', { class: 'empty-state small' }, 'No updates yet'));

    const chrono = ups.slice().reverse();
    const durChart = barChart({
      bars: chrono.map((u) => ({
        value: u.duration_ms ?? (u.started ? now() - u.started : 0), color: stateColor(u.state),
        tip: `<div class="tt-title">Update #${esc(u.id)}</div><div class="tt-kv"><span>State</span><b>${esc(u.state)}</b></div><div class="tt-kv"><span>Cause</span><b>${esc(u.cause)}</b></div><div class="tt-kv"><span>Duration</span><b>${esc(fmtDur(u.duration_ms))}</b></div>`,
        onClick: () => { location.hash = `#/update/${encodeURIComponent(name)}/${encodeURIComponent(u.id)}`; },
      })),
      yFormat: (v) => fmtDur(v), height: 170, xLabel: (i) => '#' + chrono[i].id,
    });
    const rowsChart = barChart({
      bars: chrono.map((u) => ({
        stack: [{ value: u.rows_added, color: 'var(--status-ok-solid)' }, { neg: -u.rows_removed, color: 'var(--status-error-solid)' }],
        tip: `<div class="tt-title">Update #${esc(u.id)}</div><div class="tt-kv"><span>Added</span><b>+${esc(fmtNum(u.rows_added))}</b></div><div class="tt-kv"><span>Removed</span><b>−${esc(fmtNum(u.rows_removed))}</b></div>` + (u.recomputed.length ? `<div class="tt-note">Recomputed: ${esc(u.recomputed.join(', '))}</div>` : ''),
        onClick: () => { location.hash = `#/update/${encodeURIComponent(name)}/${encodeURIComponent(u.id)}`; },
      })),
      height: 170, xLabel: (i) => '#' + chrono[i].id, legend: [{ name: 'Rows added', color: 'var(--status-ok-solid)' }, { name: 'Rows removed', color: 'var(--status-error-solid)' }],
    });

    const freshCols = [
      { label: 'Table', render: (f) => h('div', null, h('div', { class: 'name' }, h('a', { href: `#/table/${encodeURIComponent(name)}/${encodeURIComponent(f.table)}` }, f.table)), h('div', { class: 'sub' }, f.measure + (f.mode ? ' · ' + f.mode : ''))) },
      { label: 'Level', render: (f) => freshnessBadge(f) },
      { label: 'Measured', num: true, render: (f) => fmtDur(f.age_seconds * 1000) },
      { label: 'Warn after', num: true, render: (f) => (f.warn_after_seconds ? fmtDur(f.warn_after_seconds * 1000) : h('span', { class: 'muted' }, '—')) },
      { label: 'Breach after', num: true, render: (f) => (f.error_after_seconds ? fmtDur(f.error_after_seconds * 1000) : h('span', { class: 'muted' }, '—')) },
      { label: 'Since', render: (f) => whenCell(f.since) },
      { label: 'Cause', render: (f) => (f.cause ? h('span', { class: 'sub mono', title: f.cause }, f.cause) : h('span', { class: 'muted' }, 'nothing late')) },
    ];

    const srcCols = [
      { label: 'Source', render: (s) => h('div', null, h('div', { class: 'name' }, s.kind === 'table' && s.name.includes('.') ? h('a', { href: `#/table/${s.name.split('.').map(encodeURIComponent).join('/')}` }, s.name) : s.name), h('div', { class: 'sub mono' }, s.path || ''), s.error ? h('div', { class: 'sub text-error pipeline-reason', title: s.error }, s.error) : null) },
      { label: 'Kind', render: (s) => h('span', { class: 'chip kind kind-' + (s.kind === 'table' ? 'external' : 'source') }, s.kind === 'table' ? 'upstream table' : s.kind === "manual" ? "Manual table" : s.kind === "kafka" ? "Kafka" : s.kind === "delta" ? "Delta Lake" : `files${s.format ? ' · ' + s.format : ''}`) },
      { label: 'Last check', render: (s) => whenCell(s.last_check) },
      { label: 'Last new input', render: (s) => whenCell(s.last_new_input) },
      { label: 'Position', render: (s) => h('span', { class: 'mono sub' }, s.offset || '—') },
      { label: 'Poll', num: true, render: (s) => fmtDur(s.poll_ms) },
      { label: 'Backlog', num: true, render: (s) => (s.backlog == null || s.backlog < 0 ? h('span', { class: 'muted', title: 'unknown: the source could not be read' }, '—') : s.backlog ? h('div', null, h('b', { style: { color: 'var(--status-warning-fg)' } }, countUnit(s.backlog, s.backlog_unit)), s.backlog_bytes > 0 ? h('div', { class: 'sub' }, fmtBytes(s.backlog_bytes)) : null) : h('span', { class: 'muted' }, countUnit(0, s.backlog_unit))) },
    ];

    const graphCard = card('Pipeline graph', dagBox, { hint: lu ? `Update #${lu.id} · select a table for details` : '', tools: lu ? h('a', { class: 'btn sm', href: `#/update/${encodeURIComponent(name)}/${encodeURIComponent(lu.id)}` }, 'Open update #' + lu.id) : null });
    const inspectorCard = panel && card('Data at a node', panel.el, { flush: true,
      hint: 'Inspect rows without writing data.' });
    const history = card('Run history', rail, { flush: true, hint: `${ups.length} shown`,
      tools: h('a', { href: '#/events?pipeline=' + encodeURIComponent(name) }, 'Event log') });
    const sources = card('Sources', table(srcCols, p.sources, { records: true, empty: 'No sources.' }), { flush: true, hint: `total backlog ${fmtNum(sum(p.sources, (s) => Math.max(0, s.backlog || 0)))}${sum(p.sources, (s) => s.backlog_bytes || 0) ? ' · ' + fmtBytes(sum(p.sources, (s) => s.backlog_bytes || 0)) : ''}` });
    const budget = budgetCard(p.budget);
    const freshness = p.freshness && p.freshness.length ? card('Freshness', table(freshCols, p.freshness, { records: true, empty: 'No table declares a bound.' }), { flush: true, hint: 'declared bounds and what each table measures' }) : null;
    const config = p.config ? card('Configuration', h('pre', { class: 'code pipeline-config' }, JSON.stringify(p.config, null, 2))) : null;
    fill(el, head,
      alerts.length ? h('div', { class: 'stack', style: { marginBottom: 'var(--space-6)' } }, alerts) : null,
      kpis,
      jumps({ Summary: head, Graph: graphCard, Data: inspectorCard, Runs: history, Sources: sources, Budget: budget, Freshness: freshness, Configuration: config }),
      h('div', { class: 'stack' },
        graphCard, inspectorCard,
        h('div', { class: 'grid g-side run-trends' },
          h('div', { class: 'stack' }, card('Update duration', durChart), card('Rows added and removed', rowsChart)),
          history),
        sources, budget, freshness, config));
    rail.scrollTop = historyScroll;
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
  const live = liveReloader(load, { host: el, tick: 5000, filter: (ev) => !ev.data || !ev.data.pipeline || ev.data.pipeline === name || ev.type === 'reconnected' });
  return { el, onLive: live.onLive, destroy: () => { panel?.destroy(); live.destroy(); } };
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
