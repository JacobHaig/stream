// #/updates — every run of every pipeline: what runs now, what is queued or
// waits for input, what is scheduled next and what finished. The pipeline
// and state filters live in the address, so a filtered view can be shared.

import { h, fill, fmtNum, fmtDur, fmtAgo, fmtIn, toMs, triggerText, now, clear, sum, plural } from '../util.js';
import * as api from '../api.js';
import { progress } from '../charts.js';
import { kpi, card, table, eyebrow, stateBadge, causeText, pipelineLink, updateLink, tableLink, segmented } from '../components.js';
import { liveReloader, repaint } from './live.js';

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Updates' }]);
  const el = h('div');
  const filter = { pipeline: ctx.query.get('pipeline') || '', state: ctx.query.get('state') || '' };
  let latest = null;
  const sync = () => {
    const query = new URLSearchParams();
    for (const [key, value] of Object.entries(filter)) if (value) query.set(key, value);
    ctx.setQuery(query);
    if (latest) repaint(el, () => paint(latest));
  };
  const pipelineSelect = h('select', { class: 'sel', 'aria-label': 'Pipeline', onchange: (event) => { filter.pipeline = event.target.value; sync(); } });
  let clocks = [];
  function clock(read) {
    const label = h('span', null, read());
    clocks.push(() => { label.textContent = read(); });
    return label;
  }

  async function load() {
    latest = await api.workloads();
    repaint(el, () => paint(latest));
  }

  function paint(d) {
    clocks = [];
    const names = [...new Set(['running', 'queued', 'waiting', 'scheduled', 'recent'].flatMap((key) => (d[key] || []).map((entry) => entry.pipeline)))].sort();
    if (filter.pipeline && !names.includes(filter.pipeline)) names.push(filter.pipeline);
    pipelineSelect.replaceChildren(h('option', { value: '' }, 'All pipelines'),
      ...names.map((name) => h('option', { value: name, selected: name === filter.pipeline || null }, name)));
    const mine = (list) => (filter.pipeline ? (list || []).filter((entry) => entry.pipeline === filter.pipeline) : list || []);
    // The state filter picks which sections show: open work, or finished
    // updates in one state.
    const open = !filter.state || filter.state === 'open';
    const finishedOnly = filter.state && filter.state !== 'open';
    const running = open ? mine(d.running) : [], queued = open ? mine(d.queued) : [], waiting = open ? mine(d.waiting) : [];
    const sched = open ? mine(d.scheduled).slice().sort((a, b) => toMs(a.next_check) - toMs(b.next_check)) : [];
    const recent = mine(d.recent).filter((update) => !finishedOnly || update.state === filter.state);
    const runFlows = sum(running, (r) => (r.flows || []).filter((f) => f.state === 'running').length);
    const next = sched[0];
    const head = h('div', { class: 'page-head' }, h('div', null, eyebrow('workspace', 'every run of every pipeline'), h('h1', null, 'Updates'), h('div', { class: 'sub' }, h('span', null, running.length || queued.length || waiting.length ? 'Current activity and upcoming checks' : open ? 'No updates running, queued or waiting for input.' : 'Finished updates only.'))));
    const filters = h('div', { class: 'filters updates-filters' }, pipelineSelect,
      segmented([
        { id: '', label: 'All', title: 'Show running, queued and finished updates' },
        { id: 'open', label: 'Open', title: 'Show only running, queued, waiting and scheduled work' },
        { id: 'completed', label: 'Completed', title: 'Show only finished updates that completed' },
        { id: 'failed', label: 'Failed', title: 'Show only finished updates that failed' },
        { id: 'canceled', label: 'Canceled', title: 'Show only finished updates that were canceled' },
      ], filter.state, (state) => { filter.state = state; sync(); }));
    const kpis = running.length || queued.length || waiting.length ? h('div', { class: 'kpis' },
      kpi('Running updates', String(running.length), { accent: running.length ? 'running' : null, d: running.map((r) => r.pipeline).join(', ') || 'idle' }),
      kpi('Running flows', String(runFlows), { d: `${plural(sum(running, (r) => (r.flows || []).filter((f) => f.state === 'queued').length), 'flow')} queued inside updates` }),
      kpi('Queued pipelines', String(queued.length), { d: queued.map((q) => q.pipeline).join(', ') || 'none' }),
      kpi('Waiting for input', String(waiting.length), { d: waiting.map((q) => q.pipeline).join(', ') || 'none' }),
      kpi('Next check', next ? clock(() => fmtIn(next.next_check)) : '—', { d: next ? next.pipeline : 'nothing scheduled' })) : null;

    const runCards = running.map((r) => {
      const u = api.normUpdate(r.update);
      const total = u.flows_total || (r.flows || []).length;
      const frac = u.progress != null ? Math.min(1, u.progress) : total ? (u.flows_done || 0) / total : null;
      return h('div', { class: 'wl-card' },
        h('div', { class: 'wl-top' },
          h('span', { class: 'name' }, pipelineLink(r.pipeline)),
          updateLink(r.pipeline, u.id, `update #${u.id}`),
          stateBadge(u.state || 'running'), causeText(u.cause),
          h('span', { class: 'grow' }),
          h('span', { class: 'muted' }, `${u.flows_done ?? 0}/${total} flows`),
          h('b', { class: 'live-dur', style: { minWidth: '64px', textAlign: 'right' } }, u.started ? clock(() => fmtDur(now() - u.started)) : 'starting')),
        progress(frac),
        (r.flows || []).length ? h('div', { class: 'wl-flows' }, r.flows.map((f) => h('div', { class: 'wl-flow' },
          h('div', { class: 'row' }, h('span', { class: 'row' }, h('span', { class: 'dot st-' + (f.state === 'running' ? 'running' : 'queued') }), h('b', null, tableLink(r.pipeline, f.table))), h('span', { class: 'muted' }, f.state === 'running' ? (f.stage || 'running') : 'queued')),
          progress(f.state === 'running' ? (f.progress ?? null) : 0),
          h('div', { class: 'row muted', style: { justifyContent: 'space-between', fontSize: '11.5px' } }, h('span', null, f.rows_read ? plural(f.rows_read, 'row') + ' read' : ''), h('span', null, f.state === 'running' ? fmtDur(f.elapsed_ms) : ''))))) : null);
    });

    const finished = recent.map(api.normUpdate);
    const notes = update => [update.recomputed?.length ? (update.full_refresh ? 'full refresh of ' : 'recomputed ') + update.recomputed.join(', ') : '',
      update.schema_changes?.length ? 'schema changed' : '', update.error || ''].filter(Boolean).join(' · ');
    const activity = h('div', { class: 'stack' },
      running.length ? card('Running now', runCards, { flush: true, hint: plural(running.length, 'update') }) : null,
      !open ? null : h('div', { class: 'grid workload-queues' },
        queued.length ? card('Queued', table([
          { label: 'Pipeline', render: (q) => h('span', { class: 'name' }, pipelineLink(q.pipeline)) },
          { label: 'Why', render: (q) => h('span', { class: 'muted' }, q.reason || '') },
          { label: 'Since', render: (q) => (q.since ? clock(() => fmtAgo(q.since)) : '') },
        ], queued, { records: true, compact: true }), { flush: true }) : null,
        waiting.length ? card('Waiting for input', table([
          { label: 'Pipeline', render: (q) => h('span', { class: 'name' }, pipelineLink(q.pipeline)) },
          { label: 'Reason', render: (q) => h('span', { class: 'muted' }, q.reason || '') },
        ], waiting, { records: true, compact: true }), { flush: true }) : null,
        card('Scheduled next', table([
          { label: 'Pipeline', render: (q) => h('span', { class: 'name' }, pipelineLink(q.pipeline)) },
          { label: 'Trigger', render: (q) => triggerText(q.trigger) },
          { label: 'Next check', num: true, render: (q) => h('b', null, clock(() => fmtIn(q.next_check))) },
        ], sched, { compact: true, empty: 'No checks are scheduled. See Pipelines for each trigger.' }), { flush: true })),
      filter.state === 'open' ? null : card('Recently finished', table([
        { label: 'Pipeline', render: (u) => h('span', { class: 'name' }, pipelineLink(u.pipeline)) },
        { label: 'Update', render: (u) => updateLink(u.pipeline, u.id) },
        { label: 'State', render: (u) => stateBadge(u.state) },
        { label: 'Cause', render: (u) => h('div', null, causeText(u.cause), u.reason ? h('div', { class: 'sub' }, u.reason) : null) },
        { label: 'Started', render: (u) => clock(() => fmtAgo(u.started)) },
        { label: 'Duration', num: true, render: (u) => fmtDur(u.duration_ms) },
        { label: 'Rows', num: true, render: (u) => `+${fmtNum(u.rows_added)} −${fmtNum(u.rows_removed)}` },
        finished.some(notes) && { label: 'Notes', wide: true, render: update => notes(update) && h('span', { class: update.error && 'text-error' }, notes(update)) },
      ].filter(Boolean), finished, { records: true, compact: true, empty: filter.pipeline || filter.state ? 'No finished updates match these filters.' : 'No finished updates yet.', onRow: (u) => { location.hash = `#/update/${encodeURIComponent(u.pipeline)}/${encodeURIComponent(u.id)}`; } }), { flush: true, tools: h('a', { href: '#/events' }, 'Event log') }));
    fill(el, head, filters, kpis, activity);
  }

  await load();
  const live = liveReloader(load, { host: el, tick: 5000 });
  const t = setInterval(() => { if (!document.hidden) clocks.forEach(tick => tick()); }, 1000); // countdowns and elapsed times
  return { el, onLive: live.onLive, destroy: () => { live.destroy(); clearInterval(t); } };
}
