// #/events — the event log of every pipeline, filterable, with live entries.

import { h, fill, fmtTime, fmtAgo, fmtDur, clear, debounce } from '../util.js';
import * as api from '../api.js';
import { card, toolbar, pipelineLink, updateLink, tableLink } from '../components.js';
import { liveReloader } from './live.js';

const LEVEL_OF = { epoch_failed: 'error', run_failed: 'error', epoch_retry: 'warn', waiting: 'warn', epoch_skipped: 'debug', epoch_started: 'debug', epoch_planned: 'debug' };
const levelOf = (e) => e.level || (e.error ? 'error' : LEVEL_OF[e.type] || 'info');

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Event log' }]);
  const el = h('div');
  const f = { pipeline: ctx.query.get('pipeline') || '', type: ctx.query.get('type') || '', level: ctx.query.get('level') || '', q: ctx.query.get('q') || '' };
  let events = [], known = new Set(), paused = false;
  const body = h('div');

  async function load() {
    const list = await api.eventLog({ limit: 500 });
    const fresh = new Set();
    for (const e of list) { const k = key(e); if (known.size && !known.has(k)) fresh.add(k); }
    known = new Set(list.map(key));
    events = list;
    paintRows(fresh);
  }
  const key = (e) => `${e.time}|${e.pipeline}|${e.type}|${e.table || ''}|${e.message || ''}`;

  const sync = () => { const q = new URLSearchParams(); for (const [k, v] of Object.entries(f)) if (v) q.set(k, v); ctx.setQuery(q); };
  const pipeSel = h('select', { class: 'sel', 'aria-label': 'Pipeline', onchange: (e) => { f.pipeline = e.target.value; sync(); paintRows(); } });
  const typeSel = h('select', { class: 'sel', 'aria-label': 'Event type', onchange: (e) => { f.type = e.target.value; sync(); paintRows(); } });
  const lvlSel = h('select', { class: 'sel', 'aria-label': 'Level', onchange: (e) => { f.level = e.target.value; sync(); paintRows(); } },
    [['', 'All levels'], ['error', 'Errors'], ['warn', 'Warnings and errors'], ['info', 'Info and above']].map(([v, l]) => h('option', { value: v, selected: f.level === v || null }, l)));
  const search = h('input', { class: 'search', type: 'search', placeholder: 'Search messages, tables…', value: f.q, 'aria-label': 'Search events', oninput: debounce((e) => { f.q = e.target.value; sync(); paintRows(); }, 200) });
  const pauseBtn = h('button', { class: 'btn sm', onclick: () => { paused = !paused; pauseBtn.textContent = paused ? 'Resume live' : 'Pause live'; if (!paused) live.now(); } }, 'Pause live');

  function fillSelect(sel, values, cur, all) {
    clear(sel).append(h('option', { value: '' }, all), ...values.map((v) => h('option', { value: v, selected: v === cur || null }, v)));
  }

  function paintRows(fresh = new Set()) {
    fillSelect(pipeSel, [...new Set(events.map((e) => e.pipeline))].sort(), f.pipeline, 'All pipelines');
    fillSelect(typeSel, [...new Set(events.map((e) => e.type))].sort(), f.type, 'All event types');
    const rank = { error: 3, warn: 2, info: 1, debug: 0 };
    const q = f.q.toLowerCase();
    const shown = events.filter((e) => (!f.pipeline || e.pipeline === f.pipeline) && (!f.type || e.type === f.type)
      && (!f.level || rank[levelOf(e)] >= rank[f.level])
      && (!q || [e.message, e.error, e.table, e.source, e.type, e.pipeline, (e.changes || []).join(' ')].some((x) => x && String(x).toLowerCase().includes(q))));
    const rows = shown.slice(0, 400).map((e) => h('tr', { class: ['log-row', fresh.has(key(e)) && 'flash'] },
      h('td', { class: 'nowrap', title: fmtTime(e.time, true) }, h('div', null, fmtTime(e.time)), h('div', { class: 'sub' }, fmtAgo(e.time))),
      h('td', null, h('span', { class: 'lvl lvl-' + levelOf(e) }, levelOf(e))),
      h('td', null, h('span', { class: 'name' }, pipelineLink(e.pipeline))),
      h('td', { class: 'mono' }, e.type),
      h('td', null, e.update_id ? updateLink(e.pipeline, e.update_id) : e.epoch ? `epoch ${e.epoch}` : ''),
      h('td', null, e.table ? tableLink(e.pipeline, e.table) : e.source || ''),
      h('td', null, h('div', { style: { color: levelOf(e) === 'error' ? 'var(--status-error-fg)' : null } }, e.message || e.error || ''),
        e.decision ? h('div', { class: 'sub' }, 'decision: ' + e.decision) : null,
        e.duration_ms ? h('div', { class: 'sub' }, fmtDur(e.duration_ms)) : null)));
    // the log scrolls inside the panel: 500 events must not make a page
    // twenty screens tall
    fill(body, shown.length ? h('div', { class: 'tbl-wrap', style: { '--tbl-max': 'calc(100vh - 260px)' } }, h('table', { class: 'tbl compact' },
      h('thead', null, h('tr', null, ['Time', 'Level', 'Pipeline', 'Type', 'Update', 'Table', 'Message'].map((x) => h('th', { class: x === 'Message' && 'wide' }, x)))),
      h('tbody', null, rows))) : h('div', { class: 'empty-state small' }, events.length ? 'No events match the filters.' : 'No events yet.'),
    h('div', { class: 'panel-foot' }, `${shown.length} of ${events.length} events`, h('span', { class: 'grow' }), h('span', null, 'newest first')));
  }

  el.append(
    h('div', { class: 'page-head' }, h('div', null, h('h1', null, 'Event log'), h('div', { class: 'sub' }, h('span', null, 'Every engine event: updates, decisions, schema changes, expectations, retries and failures.')))),
    card(null, h('div', null, toolbar(search, pipeSel, typeSel, lvlSel, h('span', { class: 'grow' }), pauseBtn), body), { flush: true }));
  await load();
  const live = liveReloader(async () => { if (!paused) await load(); }, { minGap: 800 });
  return { el, onLive: live.onLive, destroy: live.destroy };
}
