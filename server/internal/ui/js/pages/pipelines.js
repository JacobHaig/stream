// #/pipelines — every pipeline, the all-pipelines graph and headline numbers.

import { h, fill, fmtNum, fmtDur, fmtAgo, fmtIn, triggerText, stateClass, stateColor, sum, now, clear, esc, plural, OPEN } from '../util.js';
import * as api from '../api.js';
import { sparkline } from '../charts.js';
import { renderDAG } from '../dag.js';
import { kpi, icon, card, emptyState, table, stateBadge, causeText, updateLink, whenCell, budgetBadge, budgetValue, worstLimit, freshnessBadge, worstFreshness } from '../components.js';
import { liveReloader, repaint } from './live.js';

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Pipelines' }]);
  const el = h('div');
  let lastSig = '';
  el.className = 'stack';
  const overview = h('div');
  const directory = h('div');
  const search = h('input', {
    type: 'search', class: 'search', placeholder: 'Filter pipelines…', 'aria-label': 'Filter pipelines by name',
    value: ctx.query.get('q') || '',
  });
  search.addEventListener('input', () => {
    const query = new URLSearchParams();
    if (search.value) query.set('q', search.value);
    ctx.setQuery(query);
    showMatches?.();
  });
  let dagBox = h('div');
  let showMatches;
  const listing = card('All pipelines', directory, { flush: true, tools: search });
  el.append(overview, listing);

  async function load() {
    const data = await api.pipelines();
    repaint(el, () => paint(data));
  }

  function paint({ pipelines: ps, links }) {
    const running = ps.filter((p) => p.current_update || p.state === 'running');
    const failed = ps.filter((p) => p.state === 'failed');
    const hourAgo = now() - 3600e3;
    const recent = ps.flatMap((p) => p.history).filter((u) => u.started >= hourAgo);
    const rowsHour = sum(recent, (u) => u.rows ?? (u.rows_added + u.rows_removed));
    const tables = sum(ps, (p) => (typeof p.tables === 'number' ? p.tables : (p.tables || []).length));
    const backlog = sum(ps, (p) => p.backlog);
    const expFailed = sum(ps, (p) => p.last_update?.exp_failed);
    const budgeted = ps.filter((p) => p.budget);
    const heldByBudget = budgeted.filter((p) => p.budget.held);
    const okRate = (() => { const done = ps.flatMap((p) => p.history).filter((u) => u.state === 'completed' || u.state === 'failed'); return done.length ? done.filter((u) => u.state === 'completed').length / done.length : null; })();

    const head = h('div', { class: 'page-head' },
      h('div', null, h('h1', null, 'Pipelines'),
        h('div', { class: 'sub' }, h('span', null, plural(ps.length, 'pipeline')), h('span', null, plural(tables, 'table')), h('span', null, plural(links.length, 'dependency', 'dependencies')))),
      h('div', { class: 'actions' }, h('a', { class: 'btn', href: '#/workloads' }, icon('activity'), 'Workloads'),
        api.FIXTURES ? h('a', { class: 'btn', href: '#/metrics' }, icon('chart'), 'Metrics')
          : h('a', { class: 'btn primary', href: '#/editor' }, icon('arrow'), 'Open editor')));

    listing.hidden = !ps.length;
    if (!ps.length) {
      showMatches = null;
      clear(directory);
      fill(overview, head, card(null, emptyState('No pipelines registered',
        'Open the editor to create a pipeline or check which project this server is serving.')));
      return;
    }
    const kpis = h('div', { class: 'kpis' },
      kpi('Running now', String(running.length), { accent: running.length ? 'running' : null, d: running.map((p) => p.name).join(', ') || 'nothing running' }),
      kpi('Failed', String(failed.length), { accent: failed.length ? 'failed' : 'ok', d: failed.map((p) => p.name).join(', ') || 'no failed pipelines' }),
      kpi('Rows changed', fmtNum(rowsHour), { d: `${plural(recent.length, 'update')} in 1h` }),
      kpi('Update success', okRate == null ? '—' : (okRate * 100).toFixed(1) + '%', { d: 'recent updates', accent: okRate != null && okRate < 0.9 ? 'failed' : null }),
      kpi('Source backlog', fmtNum(backlog), { d: backlog ? 'pending inputs' : 'all caught up', accent: backlog > 5 ? 'waiting' : null }),
      kpi('Expectation failures', fmtNum(expFailed), { d: 'latest updates', accent: expFailed ? 'failed' : null }),
      budgeted.length ? kpi('Held by budget', String(heldByBudget.length), { accent: heldByBudget.length ? 'failed' : 'ok', d: heldByBudget.map((p) => p.name).join(', ') || `${plural(budgeted.length, 'pipeline')} within budget` }) : null);

    // all-pipelines graph: one node per pipeline, edges from cross-pipeline links
    const sig = JSON.stringify([links, ps.map((p) => [p.name, p.state, p.last_update?.id, p.current_update?.id, p.upstreams, p.table_kinds])]);
    if (sig !== lastSig) {
      lastSig = sig;
      const pairs = new Map();
      for (const l of links) {
        const k = l.from.pipeline + '→' + l.to.pipeline;
        const e = pairs.get(k) || { from: l.from.pipeline, to: l.to.pipeline, rows: 0, tables: [] };
        e.rows += l.rows || 0;
        if (!e.tables.includes(l.from.table)) e.tables.push(l.from.table);
        pairs.set(k, e);
      }
      for (const pipeline of ps) for (const upstream of pipeline.upstreams) {
        const key = upstream + '→' + pipeline.name;
        if (!pairs.has(key)) pairs.set(key, { from: upstream, to: pipeline.name, tables: [] });
      }
      const nodes = ps.map((p) => {
        const lu = p.current_update || p.last_update;
        const nt = typeof p.tables === 'number' ? p.tables : (p.tables || []).length;
        return {
          id: p.name, name: p.name, status: p.state, href: '#/pipeline/' + encodeURIComponent(p.name),
          table_kinds: p.table_kinds, trigger: triggerText(p.trigger),
          sub: `${plural(nt, 'table')} · ${triggerText(p.trigger)}`,
          meta: p.current_update ? `update #${p.current_update.id} running · ${fmtDur(now() - p.current_update.started)}`
            : lu ? `#${lu.id} ${lu.state} · ${fmtDur(lu.duration_ms)} · ${fmtAgo(lu.started)}` : 'no updates yet',
        };
      });
      dagBox = renderDAG({ nodes, edges: [...pairs.values()] }, {
        style: 'pipelines', maxHeight: 380,
        // an edge names the tables that cross from one pipeline to the other
        edgeLabel: (edge) => tableNames(edge.tables),
        nodeTip: (n) => {
          const p = ps.find((x) => x.name === n.id);
          return `<div class="tt-title">${esc(n.name)}</div><div class="tt-kv"><span>State</span><b>${esc(p.state)}</b></div><div class="tt-kv"><span>Trigger</span><b>${esc(triggerText(p.trigger))}</b></div>`
            + (p.upstreams.length ? `<div class="tt-kv"><span>Reads from</span><b>${esc(p.upstreams.join(', '))}</b></div>` : '')
            + (p.error ? `<div class="tt-note" style="color:var(--status-error-fg)">${esc(p.error)}</div>` : '') + (p.waiting ? `<div class="tt-note">${esc(p.waiting)}</div>` : '');
        },
        empty: 'No registered pipelines.', ariaLabel: 'Graph of pipelines and the tables they share',
      });
    }

    const cols = [
      { label: 'Pipeline', render: (p) => h('div', null, h('div', { class: 'name' }, h('a', { href: '#/pipeline/' + encodeURIComponent(p.name) }, p.name)), h('div', { class: 'sub' }, p.origin === 'sql' ? p.path || 'SQL pipeline' : 'Go pipeline', p.upstreams.length ? ` · reads ${p.upstreams.join(', ')}` : '')) },
      { label: 'State', render: (p) => h('div', null, stateBadge(p.state), p.error ? h('div', { class: 'sub text-error pipeline-reason', title: p.error }, p.error) : p.waiting ? h('div', { class: 'sub pipeline-reason', title: p.waiting }, p.waiting) : p.queued ? h('div', { class: 'sub', title: p.queued.reason }, 'queued ' + fmtAgo(p.queued.since)) : null) },
      { label: 'Trigger', render: (p) => h('div', null, h('div', null, triggerText(p.trigger)), h('div', { class: 'sub' }, p.current_update ? 'running now' : p.next_check ? 'next check ' + fmtIn(p.next_check) : p.trigger?.kind === 'manual' ? 'runs on demand' : '—')) },
      { label: 'Last update', render: (p) => { const u = p.current_update || p.last_update; return u ? h('div', null, h('div', { class: 'row' }, updateLink(p.name, u.id), stateBadge(u.state)), h('div', { class: 'sub' }, causeText(u.cause), ' · ', whenCell(u.started))) : h('span', { class: 'muted' }, 'never'); } },
      { label: 'Duration', num: true, render: (p) => { const u = p.current_update || p.last_update; return u ? (u.duration_ms == null && u.started ? h('span', { class: 'live-dur' }, fmtDur(now() - u.started) + '…') : fmtDur(u.duration_ms)) : '—'; } },
      { label: 'Rows per update', render: (p) => sparkline(p.history.map((u) => ({ v: u.rows ?? u.rows_added + u.rows_removed, color: stateColor(u.state), tip: `#${u.id} · ${u.state} · ${fmtNum(u.rows ?? 0)} rows · ${fmtDur(u.duration_ms)}` })), { kind: 'bar', width: 140, height: 26, slots: 20 }) },
      { label: 'Backlog', num: true, render: (p) => (p.backlog ? h('b', { style: { color: p.backlog > 5 ? 'var(--status-warning-fg)' : null } }, fmtNum(p.backlog)) : h('span', { class: 'muted' }, '0')) },
      ps.some(p => p.freshness?.length) && { label: 'Freshness', render: (p) => freshnessBadge(worstFreshness(p.freshness)) || h('span', { class: 'muted', title: 'this pipeline declares no freshness bound' }, '—') },
      { label: 'Tables', num: true, render: (p) => (typeof p.tables === 'number' ? p.tables : (p.tables || []).length) },
    ].filter(Boolean);
    // The budget column is only there when a pipeline declares one: a
    // project with no budgets sees the dashboard it saw before.
    if (ps.some((p) => p.budget)) {
      cols.push({
        label: 'Budget', render: (p) => {
          if (!p.budget) return h('span', { class: 'muted', title: 'no budget declared' }, '—');
          const worst = worstLimit(p.budget);
          return h('div', null, budgetBadge(p.budget),
            worst ? h('div', { class: 'sub', title: `${worst.dimension}: ${budgetValue(worst.used, worst.unit)} of ${budgetValue(worst.limit, worst.unit)} ${worst.window}` },
              `${worst.dimension} ${(Math.min(worst.ratio || 0, 9.99) * 100).toFixed(0)}%`) : null);
        },
      });
    }
    fill(overview, head, kpis,
      card('Pipeline graph', dagBox, { hint: 'Follow the arrows from upstream pipelines to their consumers.' }));
    // Keep the rendered rows (including sparklines) while typing. A page
    // opened with a filter only builds the matching rows until it widens.
    const empty = emptyState('No matching pipelines', 'Try another name or show all pipelines.',
      h('button', { class: 'btn sm', onclick: () => {
        search.value = '';
        search.dispatchEvent(new Event('input'));
        search.focus();
      } }, 'Clear filter'));
    let builtFor, rows;
    showMatches = () => {
      const filter = search.value.trim().toLowerCase();
      if (!rows || !filter.includes(builtFor)) {
        builtFor = filter;
        const matches = ps.filter(pipeline => pipeline.name.toLowerCase().includes(filter));
        const scroll = directory.firstElementChild?.scrollLeft || 0;
        const grid = table(cols, matches, {
          records: true,
          onRow: pipeline => { location.hash = '#/pipeline/' + encodeURIComponent(pipeline.name); },
        });
        rows = Array.from(grid.querySelectorAll('tbody tr'), (row, index) => ({
          row, name: matches[index].name.toLowerCase(),
        }));
        fill(directory, grid, empty);
        grid.scrollLeft = scroll;
      }
      let any = false;
      for (const { row, name } of rows) {
        const match = name.includes(filter);
        if (row.hidden === match) row.hidden = !match;
        if (match) any = true;
      }
      directory.firstElementChild.hidden = !any;
      empty.hidden = any;
    };
    showMatches();
  }

  await load();
  const live = liveReloader(load, { host: el, tick: 5000 });
  return { el, onLive: live.onLive, destroy: live.destroy };
}

// tableNames is the label of an edge between two pipelines: the tables
// that cross it, at most two by name.
function tableNames(tables) {
  if (!tables.length) return 'depends';
  if (tables.length <= 2) return tables.join(', ');
  return `${tables.slice(0, 2).join(', ')} +${tables.length - 2}`;
}
