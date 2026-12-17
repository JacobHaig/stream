// #/workloads — everything running now, queued, waiting and scheduled next.

import { h, fill, fmtNum, fmtDur, fmtAgo, fmtIn, toMs, triggerText, now, clear, sum, plural } from '../util.js';
import * as api from '../api.js';
import { progress } from '../charts.js';
import { kpi, card, table, stateBadge, causeText, pipelineLink, updateLink, tableLink } from '../components.js';
import { liveReloader } from './live.js';

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Workloads' }]);
  const el = h('div');
  let data = null;

  async function load() { data = await api.workloads(); paint(); }

  function paint() {
    const d = data;
    const running = d.running || [], queued = d.queued || [], waiting = d.waiting || [], sched = (d.scheduled || []).slice().sort((a, b) => toMs(a.next_check) - toMs(b.next_check)), recent = d.recent || [];
    const runFlows = sum(running, (r) => (r.flows || []).filter((f) => f.state === 'running').length);
    const next = sched[0];
    const head = h('div', { class: 'page-head' }, h('div', null, h('h1', null, 'Workloads'), h('div', { class: 'sub' }, h('span', null, 'Everything running now, what is queued, and what runs next.'))));
    const kpis = h('div', { class: 'kpis' },
      kpi('Running updates', String(running.length), { accent: running.length ? 'running' : null, d: running.map((r) => r.pipeline).join(', ') || 'idle' }),
      kpi('Running flows', String(runFlows), { d: `${plural(sum(running, (r) => (r.flows || []).filter((f) => f.state === 'queued').length), 'flow')} queued inside updates` }),
      kpi('Queued pipelines', String(queued.length), { d: queued.map((q) => q.pipeline).join(', ') || 'none' }),
      kpi('Waiting for input', String(waiting.length), { d: waiting.map((q) => q.pipeline).join(', ') || 'none', accent: waiting.length ? null : null }),
      kpi('Next check', next ? fmtIn(next.next_check) : '—', { d: next ? next.pipeline : 'nothing scheduled' }));

    const runCards = running.length ? running.map((r) => {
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
          h('b', { class: 'live-dur', style: { minWidth: '64px', textAlign: 'right' } }, u.started ? fmtDur(now() - u.started) : 'starting')),
        progress(frac),
        (r.flows || []).length ? h('div', { class: 'wl-flows' }, r.flows.map((f) => h('div', { class: 'wl-flow' },
          h('div', { class: 'row' }, h('span', { class: 'row' }, h('span', { class: 'dot st-' + (f.state === 'running' ? 'running' : 'queued') }), h('b', null, tableLink(r.pipeline, f.table))), h('span', { class: 'muted' }, f.state === 'running' ? (f.stage || 'running') : 'queued')),
          progress(f.state === 'running' ? (f.progress ?? null) : 0),
          h('div', { class: 'row muted', style: { justifyContent: 'space-between', fontSize: '11.5px' } }, h('span', null, f.rows_read ? plural(f.rows_read, 'row') + ' read' : ''), h('span', null, f.state === 'running' ? fmtDur(f.elapsed_ms) : ''))))) : null);
    }) : h('div', { class: 'empty-state small' }, 'Nothing is running right now.');

    fill(el, head, kpis,
      card('Running now', runCards, { flush: true, hint: running.length ? `${running.length} update${running.length > 1 ? 's' : ''}` : '' }),
      h('div', { style: { height: '16px' } }),
      h('div', { class: 'grid g3' },
        card('Queued', table([
          { label: 'Pipeline', render: (q) => h('span', { class: 'name' }, pipelineLink(q.pipeline)) },
          { label: 'Why', render: (q) => h('span', { class: 'muted' }, q.reason || '') },
          { label: 'Since', render: (q) => (q.since ? fmtAgo(q.since) : '') },
        ], queued, { records: true, compact: true, empty: 'Nothing queued.' }), { flush: true }),
        card('Waiting for input', table([
          { label: 'Pipeline', render: (q) => h('span', { class: 'name' }, pipelineLink(q.pipeline)) },
          { label: 'Reason', render: (q) => h('span', { class: 'muted' }, q.reason || '') },
        ], waiting, { records: true, compact: true, empty: 'No pipeline is waiting.' }), { flush: true }),
        card('Scheduled next', table([
          { label: 'Pipeline', render: (q) => h('span', { class: 'name' }, pipelineLink(q.pipeline)) },
          { label: 'Trigger', render: (q) => triggerText(q.trigger) },
          { label: 'Next check', num: true, render: (q) => h('b', null, fmtIn(q.next_check)) },
        ], sched, { compact: true, empty: 'No schedules.' }), { flush: true })),
      h('div', { style: { height: '16px' } }),
      card('Recently finished', table([
        { label: 'Pipeline', render: (u) => h('span', { class: 'name' }, pipelineLink(u.pipeline)) },
        { label: 'Update', render: (u) => updateLink(u.pipeline, u.id) },
        { label: 'State', render: (u) => stateBadge(u.state) },
        { label: 'Cause', render: (u) => h('div', null, causeText(u.cause), u.reason ? h('div', { class: 'sub' }, u.reason) : null) },
        { label: 'Started', render: (u) => fmtAgo(u.started) },
        { label: 'Duration', num: true, render: (u) => fmtDur(u.duration_ms) },
        { label: 'Rows', num: true, render: (u) => `+${fmtNum(u.rows_added)} −${fmtNum(u.rows_removed)}` },
        { label: 'Notes', wide: true, render: (u) => [u.recomputed?.length ? (u.full_refresh ? 'full refresh of ' : 'recomputed ') + u.recomputed.join(', ') : '', u.schema_changes?.length ? 'schema changed' : '', u.error || ''].filter(Boolean).join(' · ') },
      ], recent.map(api.normUpdate), { records: true, compact: true, empty: 'No finished updates yet.', onRow: (u) => { location.hash = `#/update/${encodeURIComponent(u.pipeline)}/${encodeURIComponent(u.id)}`; } }), { flush: true }));
  }

  await load();
  const live = liveReloader(load, { tick: 5000 });
  const t = setInterval(() => { if (!document.hidden && data) paint(); }, 1000); // countdowns and elapsed times
  return { el, onLive: live.onLive, destroy: () => { live.destroy(); clearInterval(t); } };
}
