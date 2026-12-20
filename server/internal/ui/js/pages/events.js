// #/events — the event log of every pipeline, filterable, with live entries.

import { h, fill, fmtTime, fmtAgo, fmtDur, clear, debounce } from '../util.js';
import * as api from '../api.js';
import { card, toolbar, table, emptyState, pipelineLink, updateLink, tableLink, eyebrow } from '../components.js';
import { liveReloader } from './live.js';

const LEVEL_OF = { epoch_failed: 'error', run_failed: 'error', epoch_retry: 'warn', waiting: 'warn', epoch_skipped: 'debug', epoch_started: 'debug', epoch_planned: 'debug' };
const levelOf = (e) => e.level || (e.error ? 'error' : LEVEL_OF[e.type] || 'info');

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Event log' }]);
  const el = h('div', { class: 'event-log' });
  const f = { pipeline: ctx.query.get('pipeline') || '', type: ctx.query.get('type') || '', level: ctx.query.get('level') || '', q: ctx.query.get('q') || '' };
  let events = [], known = new Set(), paused = false;
  const body = h('div');

  async function load() {
    const list = await api.eventLog({ limit: 500 });
    if (paused) return;
    const fresh = new Set();
    for (const e of list) { const k = key(e); if (known.size && !known.has(k)) fresh.add(k); }
    known = new Set(list.map(key));
    events = list;
    paintRows(fresh, true);
  }
  const key = (e) => e.seq != null ? String(e.seq) : `${e.time}|${e.pipeline}|${e.type}|${e.table || ''}|${e.message || ''}`;

  const sync = () => { const q = new URLSearchParams(); for (const [k, v] of Object.entries(f)) if (v) q.set(k, v); ctx.setQuery(q); };
  const pipeSel = h('select', { class: 'sel', 'aria-label': 'Pipeline', onchange: (e) => { f.pipeline = e.target.value; sync(); paintRows(); } });
  const typeSel = h('select', { class: 'sel', 'aria-label': 'Event type', onchange: (e) => { f.type = e.target.value; sync(); paintRows(); } });
  const lvlSel = h('select', { class: 'sel', 'aria-label': 'Level', onchange: (e) => { f.level = e.target.value; sync(); paintRows(); } },
    [['', 'All levels'], ['error', 'Errors'], ['warn', 'Warnings and errors'], ['info', 'Info and above']].map(([v, l]) => h('option', { value: v, selected: f.level === v || null }, l)));
  const search = h('input', { class: 'search', type: 'search', placeholder: 'Search events…', value: f.q, 'aria-label': 'Search events', oninput: debounce((e) => { f.q = e.target.value; sync(); paintRows(); }, 200) });
  const pauseBtn = h('button', { class: 'btn sm', onclick: () => {
    paused = !paused;
    pauseBtn.textContent = paused ? 'Resume live' : 'Pause live';
    if (paused) paintRows(new Set(), true);
    else live.now();
  } }, 'Pause live');

  const reset = h('button', { class: 'btn sm', onclick: () => {
    f.pipeline = f.type = f.level = f.q = search.value = lvlSel.value = '';
    sync();
    paintRows();
    search.focus();
  } }, 'Clear filters');

  function fillSelect(sel, values, cur, all) {
    // A deep link can name a pipeline outside the most recent events.
    if (cur && !values.includes(cur)) values.push(cur);
    clear(sel).append(h('option', { value: '' }, all), ...values.map((v) => h('option', { value: v, selected: v === cur || null }, v)));
  }

  let displayed = [];
  function paintRows(fresh = new Set(), refresh = false) {
    fillSelect(pipeSel, [...new Set(events.map((e) => e.pipeline))].sort(), f.pipeline, 'All pipelines');
    fillSelect(typeSel, [...new Set(events.map((e) => e.type))].sort(), f.type, 'All event types');
    const rank = { error: 3, warn: 2, info: 1, debug: 0 };
    const q = f.q.trim().toLowerCase();
    const shown = events.filter((e) => (!f.pipeline || e.pipeline === f.pipeline) && (!f.type || e.type === f.type)
      && (!f.level || rank[levelOf(e)] >= rank[f.level])
      && (!q || [e.message, e.error?.message || e.error, e.table, e.source, e.type, e.pipeline, e.actor, e.run_as, (e.changes || []).join(' ')].some((x) => x && String(x).toLowerCase().includes(q))));
    const filtered = Object.values(f).some(Boolean);
    reset.hidden = !filtered;
    const previous = body.querySelector('.tbl-wrap');
    const focused = body.contains(document.activeElement) ? document.activeElement : null;
    const anchor = focused?.closest('tr') || (refresh && previous?.scrollTop
      ? [...previous.querySelectorAll('tbody tr')].find(row => row.offsetTop >= previous.scrollTop) : null);
    const offset = anchor ? anchor.offsetTop - previous.scrollTop : 0;
    // New events normally arrive at the front and push old ones off the
    // end. Verify the entire overlap since sequence numbers can be reused
    // after a restart. Filters, gaps and corrections fall back to a full draw.
    const added = refresh && displayed.length ? shown.findIndex(event => key(event) === key(displayed[0])) : -1;
    const reuse = added >= 0 && shown.length - added <= displayed.length &&
      shown.slice(added).every((event, index) => JSON.stringify(event) === JSON.stringify(displayed[index]));
    const incoming = reuse ? shown.slice(0, added) : shown;
    const list = table([
      { label: 'Time', render: e => h('div', { title: fmtTime(e.time, true) },
        fmtTime(e.time), h('div', { class: 'sub event-age' }, fmtAgo(e.time))) },
      { label: 'Level', render: e => h('span', { class: 'lvl lvl-' + levelOf(e) }, levelOf(e)) },
      { label: 'Pipeline', render: e => h('div', { class: 'row' },
        h('span', { class: 'name' }, pipelineLink(e.pipeline)),
        e.update_id ? updateLink(e.pipeline, e.update_id) : e.epoch ? 'epoch ' + e.epoch : null) },
      { label: 'Event', render: e => h('div', null, h('span', { class: 'mono' }, e.type),
        e.table || e.source ? h('div', { class: 'sub' }, e.table ? tableLink(e.pipeline, e.table) : e.source) : null) },
      { label: 'Message', wide: true, render: e => h('div', null,
        e.message, e.error && e.error !== e.message ? h('div', { class: 'text-error' }, e.error.message || e.error) : null,
        e.decision ? h('div', { class: 'sub' }, 'Decision · ' + e.decision) : null,
        e.actor ? h('div', { class: 'sub event-actor', title: 'The name of the token used' }, 'By ' + e.actor) : null,
        e.run_as ? h('div', { class: 'sub event-run-as', title: 'The identity the update runs as' }, 'As ' + e.run_as) : null,
        e.duration_ms != null ? h('div', { class: 'sub' }, fmtDur(e.duration_ms)) : null) },
    ], incoming, { compact: true, records: true, rowClass: e => fresh.has(key(e)) && 'flash' });
    const incomingRows = list.querySelectorAll('tbody tr');
    incomingRows.forEach((row, index) => { row.dataset.event = key(incoming[index]); });
    const footer = h('div', { class: 'panel-foot' }, h('span', { role: 'status' }, shown.length + ' of ' + events.length + ' events'),
      h('span', { class: 'grow' }), paused ? 'Live updates paused' : 'Newest first');
    if (reuse) {
      const group = previous.querySelector('tbody');
      const retained = shown.length - added;
      while (group.childElementCount > retained) group.lastElementChild.remove();
      group.querySelectorAll('.event-age').forEach((label, index) => {
        const age = fmtAgo(shown[added + index].time);
        if (label.textContent !== age) label.textContent = age;
      });
      group.querySelectorAll('.flash').forEach(row => row.classList.remove('flash'));
      group.prepend(...incomingRows);
      body.lastElementChild.replaceWith(footer);
    } else {
      fill(body, shown.length ? list : filtered
        ? emptyState('No matching events', 'Change a filter or clear all filters to see the latest activity.')
        : emptyState('No events yet', 'Pipeline activity will appear here when an update starts.',
          h('a', { class: 'btn', href: '#/pipelines' }, 'View pipelines')), footer);
    }
    displayed = shown;
    if (anchor) {
      const rows = body.querySelectorAll('tbody tr');
      const current = [...rows].find(row => row.dataset.event === anchor.dataset.event);
      if (current) {
        (reuse ? previous : list).scrollTop = current.offsetTop - offset;
        if (focused) [...current.querySelectorAll('a')].find(link => link.href === focused.href)?.focus({ preventScroll: true });
      }
    }
  }

  el.append(
    h('div', { class: 'page-head' }, h('div', null, eyebrow('workspace'), h('h1', null, 'Event log'),
      h('div', { class: 'sub' }, 'Latest activity across pipelines')),
      h('div', { class: 'actions' }, reset, pauseBtn)),
    card(null, h('div', null, toolbar(search, pipeSel, typeSel, lvlSel), body), { flush: true }));
  await load();
  const live = liveReloader(async () => { if (!paused) await load(); }, { host: el, minGap: 800 });
  return { el, onLive: live.onLive, destroy: live.destroy };
}
