// #/metrics — resource use, state size, table growth, sources, updates.

import { h, fill, fmtNum, fmtBytes, fmtDur, toMs, now, clear, esc, stateClass, plural, countUnit } from '../util.js';
import * as api from '../api.js';
import { lineChart, barChart, color } from '../charts.js';
import { kpi, card, sectionMenu, segmented, table, eyebrow } from '../components.js';
import { liveReloader, repaint } from './live.js';

const RANGES = [['15m', 15 * 60e3, 'the last 15 minutes'], ['1h', 3600e3, 'the last hour'], ['6h', 6 * 3600e3, 'the last 6 hours'], ['24h', 24 * 3600e3, 'the last 24 hours']];

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Metrics' }]);
  const el = h('div', { class: 'detail-page' });
  const jumps = sectionMenu();
  let range = RANGES.find(([name]) => name === ctx.query.get('range'))?.[0] || '1h';
  let requested = range;
  let data = null, ups = [], missing = [];
  const livePts = []; // runtime points that arrived over SSE since the last load

  async function load() {
    const requestedRange = requested;
    const span = RANGES.find((r) => r[0] === requestedRange)[1];
    const [m, ps] = await Promise.all([api.metrics(now() - span), api.pipelines()]);
    const lists = await Promise.all(ps.pipelines.map((p) => api.updates(p.name, { limit: 50 }).then((x) => x.updates.map((u) => ({ ...u, pipeline: p.name }))).catch(() => null)));
    // Older recordings may lack version counts.
    const stats = await Promise.all((m.tables || []).map((t) => (t.points.at(-1)?.version != null ? null : api.tableStats(t.pipeline, t.table).catch(() => null))));
    (m.tables || []).forEach((t, i) => { t.versions = t.points.at(-1)?.version ?? stats[i]?.versions ?? null; });
    if (requested !== requestedRange) return;
    range = requestedRange;
    missing = ps.pipelines.filter((pipeline, index) => !lists[index]).map(pipeline => pipeline.name);
    data = m; ups = lists.filter(Boolean).flat();
    livePts.length = 0;
    repaint(el, paint);
  }

  function paint() {
    const span = RANGES.find((r) => r[0] === range)[1];
    const t1 = now(), t0 = t1 - span;
    const inRange = (t) => t >= t0 - 1;
    const rt = [...(data.runtime || []), ...livePts].map((p) => ({ ...p, t: toMs(p.t) })).filter((p) => inRange(p.t)).sort((a, b) => a.t - b.t);
    const last = rt.at(-1) || {};
    const ser = (key, name, c, o = {}) => ({ name, color: c, points: rt.map((p) => [p.t, o.f ? o.f(p[key]) : p[key]]), ...o });
    // with less data than the range (a server that just started), fit the
    // axis to the data so it is not squeezed against the right edge
    const firstT = Math.min(...[rt[0]?.t, ...(data.tables || []).map((t) => toMs(t.points[0]?.t)), ...(data.sources || []).map((x) => toMs(x.points[0]?.t)), ...ups.filter((u) => u.started && inRange(u.started)).map((u) => u.started)].filter((v) => v > 0));
    const xDomain = [Number.isFinite(firstT) && firstT > t0 ? Math.max(t0, Math.min(firstT, t1 - 60e3)) : t0, t1];

    const head = h('div', { class: 'page-head' },
      h('div', null, eyebrow('workspace'), h('h1', null, 'Metrics'), h('div', { class: 'sub' }, h('span', null, 'Process and pipeline activity'), api.FIXTURES ? null : h('a', { href: '/metrics', target: '_blank' }, 'Prometheus metrics ↗'))),
      h('div', { class: 'actions' }, segmented(RANGES.map(([id, , span]) => ({ id, label: id, title: 'Show ' + span })), range, (r) => { requested = r; const q = new URLSearchParams(ctx.query); q.set('range', r); ctx.setQuery(q); live.now(); })));

    const kpis = h('div', { class: 'kpis' },
      kpi('CPU', last.cpu_pct != null ? last.cpu_pct.toFixed(last.cpu_pct < 1 ? 2 : 1) : '—', { unit: '%', d: '100% = one core' }),
      kpi('Heap', fmtBytes(last.heap_bytes), { d: 'live Go heap' }),
      kpi('RSS', fmtBytes(last.rss_bytes), { d: 'resident memory' }),
      kpi('Goroutines', fmtNum(last.goroutines)),
      kpi('GC pause', last.gc_pause_ns != null ? fmtDur(last.gc_pause_ns / 1e6, { precise: true }) : '—', { d: 'latest cycle' }),
      kpi('Throughput', fmtNum(last.rows_per_sec), { unit: 'rows/s', d: 'all pipelines' }));

    const chart = (title, c, hint) => card(title, c, { hint });
    const resource = h('div', { class: 'grid g2' },
      chart('CPU', lineChart({ series: [ser('cpu_pct', 'CPU %', 'var(--series-1)', { area: true })], yFormat: (v) => Number(v.toFixed(2)) + '%', xDomain, yMin: 0 }), 'Process CPU · 100% per core'),
      chart('Memory', lineChart({ series: [ser('rss_bytes', 'RSS', 'var(--series-5)'), ser('heap_bytes', 'Heap', 'var(--series-2)', { area: true })], yFormat: fmtBytes, xDomain, yMin: 0 })),
      chart('Goroutines', lineChart({ series: [ser('goroutines', 'Goroutines', 'var(--series-3)')], xDomain })),
      chart('GC pause', lineChart({ series: [ser('gc_pause_ns', 'Pause', 'var(--series-4)', { f: (v) => (v == null ? null : v / 1e6) })], yFormat: (v) => fmtDur(v, { precise: true }), xDomain, yMin: 0 })));

    // state size per pipeline (sum of nodes) and the top nodes
    const stateSeries = data.state || [];
    // a pipeline's node "" series is its whole state; per-node series are its
    // parts, so they are summed only when the whole is missing
    const whole = new Set(stateSeries.filter((sr) => !sr.node).map((sr) => sr.pipeline));
    const byPipe = new Map();
    for (const sr of stateSeries) {
      if (sr.node && whole.has(sr.pipeline)) continue;
      const m = byPipe.get(sr.pipeline) || new Map();
      for (const p of sr.points) { const t = toMs(p.t); if (inRange(t)) m.set(t, (m.get(t) || 0) + p.bytes); }
      byPipe.set(sr.pipeline, m);
    }
    const pipeSeries = [...byPipe.entries()].map(([p, m], i) => ({ name: p, color: color(i), points: [...m.entries()].sort((a, b) => a[0] - b[0]) }));
    const topNodes = stateSeries.map((sr) => ({ ...sr, last: sr.points.at(-1)?.bytes || 0, first: sr.points.find((p) => inRange(toMs(p.t)))?.bytes || 0 })).sort((a, b) => b.last - a.last).slice(0, 8);

    // tables: size now and growth
    const tables = (data.tables || []).map((t) => {
      const pts = t.points.map((p) => ({ ...p, t: toMs(p.t) }));
      const lastP = pts.at(-1) || {};
      const before = [...pts].reverse().find((p) => p.t <= t0) || pts[0] || {};
      return { ...t, rows: lastP.rows, bytes: lastP.bytes, files: lastP.files, growth: (lastP.rows || 0) - (before.rows || 0), last: lastP.t };
    }).sort((a, b) => (b.bytes || 0) - (a.bytes || 0));
    const topTables = tables.slice(0, 6);

    // sources: backlog over time
    const srcSeries = (data.sources || []).map((s, i) => ({ name: `${s.pipeline}.${s.source}`, color: color(i), points: s.points.map((p) => [toMs(p.t), p.backlog]).filter((p) => inRange(p[0])) }));
    const srcRows = (data.sources || []).map((s) => { const l = s.points.at(-1) || {}; return { ...s, backlog: l.backlog, poll_ms: l.poll_ms, since_new_ms: l.since_new_ms }; });

    // updates: duration and throughput, recompute counts
    const upd = ups.filter((u) => u.started && inRange(u.started)).sort((a, b) => a.started - b.started);
    const pipes = [...new Set(ups.map((u) => u.pipeline))];
    const durSeries = pipes.map((p, i) => ({ name: p, color: color(i), points: upd.filter((u) => u.pipeline === p && u.duration_ms != null).map((u) => [u.started, u.duration_ms]) }));
    const rpsSeries = pipes.map((p, i) => ({ name: p, color: color(i), points: upd.filter((u) => u.pipeline === p && u.duration_ms).map((u) => [u.started, ((u.rows_added + u.rows_removed) / u.duration_ms) * 1000]) }));
    const recomputes = upd.filter((u) => u.recomputed.length);
    const expTot = upd.reduce((a, u) => ({ p: a.p + (u.exp_passed || 0), f: a.f + (u.exp_failed || 0) }), { p: 0, f: 0 });

    const heading = (text) => h('h2', { class: 'section-title' }, text);
    const sections = { Process: heading('Process resources'), State: heading('Operator state'), Updates: heading('Updates'), Tables: heading('Tables'), Sources: heading('Sources') };
    fill(el, head, kpis, jumps({ Summary: head, ...sections }),
      sections.Process, resource,
      sections.State,
      h('div', { class: 'grid g2' },
        chart('State size per pipeline', lineChart({ series: pipeSeries, stacked: true, yFormat: fmtBytes, xDomain, empty: 'No stateful operators' }), 'joins, aggregates and CDC keep state'),
        card('Largest state, by node', table([
          { label: 'Node', render: (n) => h('div', null, h('div', { class: 'name' }, n.node || 'whole pipeline'), h('div', { class: 'sub' }, n.table ? `${n.pipeline}.${n.table}` : n.pipeline)) },
          { label: 'Size', num: true, render: (n) => fmtBytes(n.last) },
          { label: 'Change', num: true, render: (n) => { const d = n.last - n.first; return h('span', { style: { color: d > 0 ? 'var(--status-warning-fg)' : 'var(--status-ok-fg)' } }, (d >= 0 ? '+' : '−') + fmtBytes(Math.abs(d))); } },
        ], topNodes, { compact: true, empty: 'No stateful operators.' }), { flush: true })),
      sections.Updates,
      missing.length ? h('div', { class: 'warn-box refresh-warning', role: 'status' },
        h('span', null, 'Update history unavailable for ' + missing.join(', ') + '. Totals may be incomplete.'),
        h('button', { class: 'btn sm', onclick: () => live.now() }, 'Retry')) : null,
      h('div', { class: 'grid g2' },
        chart('Update duration', lineChart({ series: durSeries, yFormat: (v) => fmtDur(v), xDomain, yMin: 0 }), 'per update, by pipeline'),
        chart('Rows per second', lineChart({ series: rpsSeries, yFormat: fmtNum, xDomain, yMin: 0 }), 'rows written ÷ update duration')),
      h('div', { style: { height: '16px' } }),
      h('div', { class: 'grid g3' },
        card('Update outcomes', barChart({
          bars: pipes.map((p) => { const us = upd.filter((u) => u.pipeline === p); const c = (st) => us.filter((u) => stateClass(u.state) === st).length; return { stack: [{ value: c('ok'), color: 'var(--status-ok-solid)' }, { value: c('failed'), color: 'var(--status-error-solid)' }, { value: c('canceled'), color: 'var(--status-blocked-solid)' }, { value: c('running'), color: 'var(--status-running-solid)' }], tip: `<div class="tt-title">${esc(p)}</div><div class="tt-kv"><span>Completed</span><b>${c('ok')}</b></div><div class="tt-kv"><span>Failed</span><b>${c('failed')}</b></div><div class="tt-kv"><span>Canceled</span><b>${c('canceled')}</b></div>` }; }),
          xLabel: (i) => pipes[i], height: 170, legend: [{ name: 'Completed', color: 'var(--status-ok-solid)' }, { name: 'Failed', color: 'var(--status-error-solid)' }, { name: 'Canceled', color: 'var(--status-blocked-solid)' }],
        }), { hint: 'in range' }),
        card('Recomputes and schema changes', table([
          { label: 'Update', render: (u) => h('a', { href: `#/update/${encodeURIComponent(u.pipeline)}/${encodeURIComponent(u.id)}` }, `${u.pipeline} #${u.id}`) },
          { label: 'What', render: (u) => h('div', null, u.recomputed.length ? h('div', { style: { color: u.full_refresh ? 'var(--kind-sink)' : 'var(--status-recompute-fg)' } }, (u.full_refresh ? 'full refresh of ' : 'recomputed ') + u.recomputed.join(', ')) : null, u.schema_changes.map((c) => h('div', { class: 'schema-change' }, c))) },
        ], upd.filter((u) => u.recomputed.length || u.schema_changes.length).reverse(), { compact: true, empty: 'None in this range.' }), { flush: true, hint: plural(recomputes.length, 'recompute') }),
        card('Expectations', expTot.p + expTot.f === 0
          ? h('div', { class: 'empty-state small' }, 'No rows were checked in this range.')
          : h('div', { class: 'stack' },
          h('div', { class: 'stats-row' },
            h('div', { class: 'mini-stat' }, h('span', { class: 'k' }, 'Rows passed'), h('span', { class: 'v' }, fmtNum(expTot.p))),
            h('div', { class: 'mini-stat' }, h('span', { class: 'k' }, 'Rows failed'), h('span', { class: 'v', style: { color: expTot.f ? 'var(--status-error-fg)' : null } }, fmtNum(expTot.f))),
            h('div', { class: 'mini-stat' }, h('span', { class: 'k' }, 'Fail rate'), h('span', { class: 'v' }, expTot.p + expTot.f ? ((expTot.f / (expTot.p + expTot.f)) * 100).toFixed(2) + '%' : '—'))),
          barChart({ bars: upd.filter((u) => u.exp_passed + u.exp_failed).slice(-30).map((u) => ({ value: u.exp_failed, color: 'var(--status-error-solid)', tip: `<div class="tt-title">${esc(u.pipeline)} #${esc(u.id)}</div><div class="tt-kv"><span>Failed</span><b>${esc(fmtNum(u.exp_failed))}</b></div><div class="tt-kv"><span>Passed</span><b>${esc(fmtNum(u.exp_passed))}</b></div>` })), height: 110, empty: 'No expectations in range' })), { hint: 'failed rows per update' })),
      sections.Tables,
      h('div', { class: 'grid g2' },
        chart('Table size over time', lineChart({ series: topTables.map((t, i) => ({ name: `${t.pipeline}.${t.table}`, color: color(i), points: t.points.map((p) => [toMs(p.t), p.bytes]) })), yFormat: fmtBytes, xDomain }), 'largest tables'),
        card('All tables', table([
          { label: 'Table', render: (t) => h('a', { class: 'name', href: `#/table/${encodeURIComponent(t.pipeline)}/${encodeURIComponent(t.table)}` }, `${t.pipeline}.${t.table}`) },
          { label: 'Rows', num: true, render: (t) => fmtNum(t.rows) },
          { label: 'Size', num: true, render: (t) => fmtBytes(t.bytes) },
          { label: 'Files', num: true, render: (t) => fmtNum(t.files) },
          { label: 'Versions', num: true, render: (t) => (t.versions == null ? h('span', { class: 'muted' }, '—') : fmtNum(t.versions)) },
          { label: 'Growth', num: true, render: (t) => h('span', { style: { color: t.growth > 0 ? 'var(--status-ok-fg)' : t.growth < 0 ? 'var(--status-error-fg)' : null } }, (t.growth >= 0 ? '+' : '') + fmtNum(t.growth)) },
        ], tables, { records: true, compact: true, empty: 'No tables yet.' }), { flush: true, hint: 'growth over the selected range' })),
      sections.Sources,
      h('div', { class: 'grid g2' },
        chart('Backlog', lineChart({ series: srcSeries, xDomain, yMin: 0 }), 'files or versions waiting to be read'),
        card('Source status', table([
          { label: 'Source', render: (s) => h('div', null, h('div', { class: 'name' }, s.source), h('div', { class: 'sub' }, s.pipeline)) },
          { label: 'Backlog', num: true, render: (s) => (s.backlog == null || s.backlog < 0 ? h('span', { class: 'muted', title: 'unknown: the source could not be read' }, '—') : s.backlog ? h('b', { style: { color: 'var(--status-warning-fg)' } }, countUnit(s.backlog, s.unit)) : h('span', { class: 'muted' }, countUnit(0, s.unit))) },
          { label: 'Since new input', num: true, render: (s) => (s.since_new_ms == null || s.since_new_ms < 0 ? h('span', { class: 'muted' }, 'none yet') : fmtDur(s.since_new_ms)) },
          { label: 'Poll latency', num: true, render: (s) => fmtDur(s.poll_ms) },
        ], srcRows, { records: true, compact: true, empty: 'No sources.' }), { flush: true })));
  }

  await load();
  const live = liveReloader(load, { host: el, tick: 30000 });
  let timer;
  return {
    el,
    onLive(ev) {
      if (ev.type === 'metrics' && ev.data) {
        livePts.push(ev.data);
        if (livePts.length > 2000) livePts.shift();
        clearTimeout(timer);
        timer = setTimeout(() => repaint(el, paint), 300);
        return;
      }
      // Scheduled checks advance next_check even when no update ran.
      // The timer covers idle samples. Update events still refresh immediately.
      if (ev.type === 'pipeline' && ev.data?.state === 'idle') return;
      live.onLive(ev);
    },
    destroy() { clearTimeout(timer); live.destroy(); },
  };
}
