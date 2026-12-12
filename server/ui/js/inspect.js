// The data panel: the real rows at one node of a pipeline.
//
// It is one self-contained module so that any screen can mount it — the
// pipeline page today, the editor canvas later — with one call:
//
//   const panel = inspector({ pipeline: 'shop', node: 7 });
//   somewhere.append(panel.el);
//   panel.destroy();
//
// Four sources fill the same panel, and the header always says which one
// it is showing: a preview of a draft, a live tap on the running epoch, a
// remembered epoch, or a table's committed rows. The server sends one
// shape for all four (inspect.Rows), so there is one renderer here.
//
// The live stream is this panel's own EventSource. It is deliberately not
// the dashboard's event feed: that feed drops the whole API cache on every
// event and makes the page reload its data, which a frame arriving twice a
// second must never do. A tap frame is applied as a patch to this panel and
// to nothing else.

import { h, fill, clear, fmtInt, fmtNum, fmtAgo, fmtDur } from './util.js';
import * as api from './api.js';
import { tabs, errorBox } from './components.js';

const enc = encodeURIComponent;

// ROWS_PER_EPOCH is how many rows the live stream carries per node. It
// bounds what the server samples, so it also bounds what watching costs.
const ROWS_PER_EPOCH = 200;

const TABS = [
  { id: 'rows', label: 'Rows' },
  { id: 'compare', label: 'Compare' },
  { id: 'profile', label: 'Profile' },
  { id: 'dropped', label: 'Dropped' },
];

export function inspector({ pipeline, node = null } = {}) {
  const el = h('div', { class: 'inspector' });
  const bar = h('div', { class: 'insp-bar' });
  const head = h('div', { class: 'insp-head' });
  const body = h('div', { class: 'insp-body' });
  el.append(bar, head, body);

  const state = {
    nodes: [], node, tab: 'rows', source: 'live', paused: false,
    // frame is the newest epoch that moved a row through the selected
    // node, and quiet counts the epochs since then that did not. A
    // pipeline on a short trigger runs epochs that change nothing, and a
    // panel that showed the newest of them would be empty most of the
    // time; the header always names the epoch it is showing.
    epoch: null, live: false, frame: null, quiet: 0, error: '', busy: false,
  };
  let stream = null, closed = false;

  // ---- data ----------------------------------------------------------

  async function loadNodes() {
    try {
      const listed = await api.get(`/api/inspect/${enc(pipeline)}/nodes`);
      state.nodes = listed.nodes || [];
      state.error = listed.error || '';
      if (state.node == null && state.nodes.length) state.node = defaultNode(state.nodes);
    } catch (err) {
      state.error = err.message;
    }
  }

  // defaultNode is the last table, which is what a pipeline is for.
  function defaultNode(nodes) {
    const tables = nodes.filter((one) => one.kind === 'table');
    return (tables.length ? tables[tables.length - 1] : nodes[nodes.length - 1]).node;
  }

  // show fetches the current tab for the current node and source. The live
  // source never fetches: it draws the last frame the stream delivered.
  async function show() {
    if (state.node == null) return paint(null);
    if (state.source === 'live') {
      const framed = fromFrame();
      // Nothing is remembered until someone watches, which is what makes
      // a tap free. Until the first epoch arrives, a table node can still
      // show its committed rows, and the header says that is what they
      // are.
      if (framed || !committable()) return paint(framed);
    }
    const query = new URLSearchParams({ limit: String(ROWS_PER_EPOCH) });
    if (state.source === 'preview') query.set('source', 'preview');
    if (state.source === 'committed' || state.source === 'live') query.set('source', 'committed');
    if (state.source === 'epoch') query.set('epoch', String(state.epoch));
    state.busy = true;
    paintBar();
    try {
      paint(await api.get(path(query)));
    } catch (err) {
      state.error = err.message;
      paint(null);
    } finally {
      state.busy = false;
      paintBar();
    }
  }

  // committable reports whether the selected node is a stored table whose
  // rows can be read while no epoch is in hand. Only the Rows tab: a
  // committed table has no input side and no dropped rows.
  function committable() {
    if (state.tab !== 'rows') return false;
    const chosen = state.nodes.find((one) => one.node === state.node);
    return !!chosen && chosen.kind === 'table';
  }

  function path(query) {
    const base = `/api/inspect/${enc(pipeline)}/nodes/${enc(state.node)}`;
    if (state.tab === 'compare') return `${base}/compare?${query}`;
    if (state.tab === 'profile') return `${base}/profile?${query}`;
    if (state.tab === 'dropped') { query.set('side', 'dropped'); return `${base}/rows?${query}`; }
    return `${base}/rows?${query}`;
  }

  // ---- the live stream -------------------------------------------------

  function connect() {
    if (api.FIXTURES) return;
    const token = api.token();
    const query = new URLSearchParams({ rows: String(ROWS_PER_EPOCH), profiles: '1' });
    if (token) query.set('token', token);
    stream = new EventSource(`/api/inspect/${enc(pipeline)}/tap?${query}`);
    stream.addEventListener('tap', (message) => {
      let frame = null;
      try { frame = JSON.parse(message.data); } catch { return; }
      state.live = !!frame.live;
      if (moved(frame)) { state.frame = frame; state.quiet = 0; }
      else if (state.frame) { state.quiet += 1; }
      else { state.frame = frame; }
      // A frame patches this panel and nothing else: no cache is dropped
      // and no other request is made.
      if (!state.paused && state.source === 'live') { paintBar(); paint(fromFrame()); }
      else paintBar();
    });
    stream.onerror = () => { state.live = false; paintBar(); };
  }

  // moved reports whether an epoch put rows through the selected node.
  function moved(frame) {
    const tapped = (frame.nodes || []).find((one) => one.id === state.node);
    return !!tapped && (tapped.rows_in || 0) + (tapped.rows_out || 0) > 0;
  }

  // fromFrame turns the last streamed epoch into the one response shape,
  // so the live view and a fetched view go through the same renderer.
  function fromFrame() {
    const frame = state.frame;
    if (!frame) return null;
    const tapped = (frame.nodes || []).find((one) => one.id === state.node);
    if (!tapped) return null;
    const provenance = {
      run: frame.run, epoch: frame.epoch, computed_at: frame.time,
      wrote_anything: false, sampled: 0, of: tapped.rows_out, truncated: false,
    };
    const source = frame.source || 'recorded';
    if (state.tab === 'profile') {
      return {
        kind: 'profile', node: String(tapped.id), label: tapped.label, source,
        provenance: { ...provenance, sampled: tapped.profile_rows || 0, of: tapped.rows_out,
          truncated: (tapped.profile_rows || 0) < tapped.rows_out },
        profiles: tapped.profiles || [],
        note: tapped.profiles ? '' : 'this epoch was not profiled',
      };
    }
    const out = rowsOf(tapped, tapped.sample, provenance, source, 'out');
    out.dropped = droppedOf(tapped);
    if (state.tab === 'rows') return out;
    if (state.tab === 'dropped') {
      return { ...out, side: 'dropped', rows: [], weights: [],
        provenance: { ...provenance, sampled: (out.dropped || []).length, of: tapped.dropped_in || 0,
          truncated: (out.dropped || []).length < (tapped.dropped_in || 0) } };
    }
    const feeding = (frame.nodes || []).find((one) => one.id === (tapped.inputs || [])[0]);
    const into = feeding
      ? rowsOf(feeding, feeding.sample, { ...provenance, of: feeding.rows_out }, source, 'in')
      : { schema: [], rows: [], weights: [], provenance, source, side: 'in' };
    return {
      kind: 'compare', node: String(tapped.id), label: tapped.label, source,
      provenance: out.provenance,
      align: tapped.align || 'none', rows_in: tapped.rows_in, rows_out: tapped.rows_out,
      dropped: tapped.dropped_in || 0, in: into, out,
      columns: columnDiff(into.schema, out.schema),
    };
  }

  function rowsOf(tapped, sample, provenance, source, side) {
    const rows = [], weights = [], at = [];
    for (const change of (sample && sample.rows) || []) {
      rows.push(change.values); weights.push(change.weight); at.push(change.at);
    }
    return {
      node: String(tapped.id), label: tapped.label, kind: tapped.kind, side, source,
      provenance: { ...provenance, sampled: rows.length, of: sample ? sample.total : provenance.of,
        truncated: !!sample && sample.shown < sample.total },
      schema: (sample && sample.columns) || [], rows, weights, at,
      note: sample ? '' : 'this node was not sampled',
    };
  }

  function droppedOf(tapped) {
    return (tapped.dropped_rows || []).map((pair) => ({
      row: pair.in, weight: pair.weight, at: pair.at,
      by: (pair.drop && (pair.drop.expectation || pair.drop.reason)) || tapped.label,
      why: (pair.drop && pair.drop.text) || '',
    }));
  }

  function columnDiff(into, out) {
    const was = new Map(into.map((column) => [column.name, column.type]));
    const kept = new Set();
    const diffs = out.map((column, position) => {
      if (!was.has(column.name)) return { name: column.name, change: 'added', to: column.type, at: position };
      kept.add(column.name);
      const from = was.get(column.name);
      return { name: column.name, change: from === column.type ? 'same' : 'retyped', from, to: column.type, at: position };
    });
    for (const column of into) {
      if (!kept.has(column.name)) diffs.push({ name: column.name, change: 'removed', from: column.type, at: -1 });
    }
    return diffs;
  }

  // ---- painting --------------------------------------------------------

  function paintBar() {
    const picker = h('select', { class: 'insp-node', 'aria-label': 'Node',
      onchange: (event) => { state.node = Number(event.target.value); state.quiet = 0; show(); } },
      state.nodes.map((one) => h('option', { value: one.node, selected: one.node === state.node },
        `${one.label}${one.op ? ' · ' + one.op : ''}`)));
    const sources = [
      ['live', state.live ? 'Live' : 'Last epoch'],
      ['preview', 'Preview'],
      ['committed', 'Committed'],
    ];
    const seg = h('div', { class: 'seg' }, sources.map(([id, label]) => h('button', {
      class: id === state.source && 'on', onclick: () => { state.source = id; show(); },
      title: id === 'preview' ? 'Run this pipeline over a bounded sample of its sources. Nothing is written.' : '',
    }, label)));
    fill(bar,
      h('div', { class: 'insp-left' },
        state.nodes.length ? picker : h('span', { class: 'muted' }, 'no nodes'),
        tabs(TABS, state.tab, (id) => { state.tab = id; show(); })),
      h('div', { class: 'insp-right' },
        seg,
        h('button', {
          class: ['btn', 'sm', state.paused && 'on'], onclick: () => { state.paused = !state.paused; paintBar(); if (!state.paused) show(); },
          title: 'Freeze the live sample so it can be read',
        }, state.paused ? 'Paused' : 'Pause'),
        h('span', { class: ['insp-pip', state.live && !state.paused && 'on'], title: state.live ? 'a run is in flight' : 'no run in flight' }),
        state.busy ? h('span', { class: 'muted' }, 'working…') : null));
  }

  // header says where the rows came from and what looking cost.
  function headline(answer) {
    if (!answer) return 'No rows yet.';
    const prov = answer.provenance || {};
    const parts = [];
    const source = answer.source || 'recorded';
    if (source === 'tap') parts.push('live');
    if (source === 'preview') parts.push('preview');
    if (source === 'committed') parts.push(`version ${fmtInt(prov.version || 0)}`);
    if (prov.run) parts.push(`update #${prov.run}`);
    if (prov.epoch) parts.push(`epoch ${prov.epoch}`);
    if (prov.of != null) {
      parts.push(prov.truncated
        ? `sampled ${fmtInt(prov.sampled)} of ${fmtInt(prov.of)} rows`
        : `${fmtInt(prov.sampled ?? prov.of)} rows`);
    }
    if (prov.files_read) parts.push(`${fmtInt(prov.files_read)} file${prov.files_read === 1 ? '' : 's'} read`);
    parts.push(prov.wrote_anything ? 'wrote to a table' : 'nothing written');
    if (prov.took_ms) parts.push(fmtDur(prov.took_ms));
    else if (prov.computed_at) parts.push(fmtAgo(prov.computed_at));
    return parts.join(' · ');
  }

  function paint(answer) {
    paintBar();
    fill(head,
      h('span', { class: ['insp-src', 'src-' + ((answer && answer.source) || 'none')] }, (answer && answer.source) || 'none'),
      h('span', { class: 'insp-prov' }, headline(answer)),
      answer && answer.provenance && answer.provenance.truncated
        ? h('span', { class: 'insp-warn', title: 'Every count below is over the sample, not over all the data.' }, 'over a sample')
        : null,
      state.source === 'live' && state.quiet
        ? h('span', { class: 'muted' }, `${state.quiet} later epoch${state.quiet === 1 ? '' : 's'} changed nothing here`)
        : null);
    if (state.error) return fill(body, errorBox('The inspector could not read this pipeline', state.error));
    if (!answer) {
      return fill(body, h('div', { class: 'empty-state small' },
        state.source === 'live'
          ? 'No epoch has been sampled yet. Rows appear here when this pipeline next runs.'
          : 'Nothing to show.'));
    }
    if (answer.note) fill(body, h('div', { class: 'insp-note' }, answer.note));
    else clear(body);
    if (state.tab === 'profile') return body.append(profileTable(answer.profiles || []));
    if (state.tab === 'dropped') return body.append(droppedTable(answer));
    if (state.tab === 'compare') return body.append(compareView(answer));
    body.append(rowsTable(answer));
  }

  el.addEventListener('inspect:node', (event) => { state.node = event.detail; show(); });

  (async () => {
    await loadNodes();
    if (closed) return;
    paintBar();
    connect();
    await show();
  })();

  return {
    el,
    node: () => state.node,
    setNode(id) { state.node = id; state.quiet = 0; show(); },
    destroy() { closed = true; if (stream) { stream.close(); stream = null; } },
  };
}

// ---- renderers --------------------------------------------------------
// One renderer per tab, all of them over the one response shape.

// cell draws a JSON value: a null reads as null, a string without quotes.
function cell(value) {
  if (value === undefined) return h('span', { class: 'v-null' }, '—');
  let parsed = value;
  if (typeof value === 'string') { try { parsed = JSON.parse(value); } catch { /* already a value */ } }
  if (parsed === null) return h('span', { class: 'v-null' }, 'null');
  if (typeof parsed === 'number' || typeof parsed === 'boolean') return h('span', { class: 'v-num' }, String(parsed));
  if (typeof parsed === 'object') return h('span', { class: 'mono' }, JSON.stringify(parsed));
  return h('span', null, String(parsed));
}

function weightCell(weight) {
  if (weight == null) return null;
  const retracted = weight < 0;
  return h('td', { class: ['insp-w', retracted ? 'w-del' : 'w-add'],
    title: retracted ? 'this row is being taken away' : 'this row is being added' },
    (retracted ? '−' : '+') + Math.abs(weight));
}

function rowsTable(answer) {
  const schema = answer.schema || [];
  if (!schema.length) return h('div', { class: 'empty-state small' }, 'This step has no columns in this epoch.');
  const head = h('tr', null,
    h('th', { class: 'insp-w', title: 'the Z-set weight: +1 adds a row, −1 takes one away' }, '±'),
    h('th', { class: 'num insp-at' }, '#'),
    schema.map((column) => h('th', null, h('div', null, column.name),
      h('div', { class: 'insp-type' }, column.type, column.nullable ? '?' : ''))));
  const rows = (answer.rows || []).map((values, index) => h('tr',
    { class: (answer.weights || [])[index] < 0 && 'retracted' },
    weightCell((answer.weights || [])[index]),
    h('td', { class: 'num insp-at' }, fmtInt((answer.at || [])[index] ?? index)),
    schema.map((column, position) => h('td', { class: 'mono' }, cell(values[position])))));
  const body = rows.length ? rows : [h('tr', null, h('td', { colspan: schema.length + 2, class: 'muted' }, 'This step produced no changes in this epoch.'))];
  return h('div', { class: 'tbl-wrap' }, h('table', { class: 'tbl compact insp-tbl' }, h('thead', null, head), h('tbody', null, body)));
}

function droppedTable(answer) {
  const dropped = answer.dropped || [];
  if (!dropped.length) return h('div', { class: 'empty-state small' }, 'This step kept no rows out of this epoch.');
  const schema = answer.schema || [];
  const head = h('tr', null, h('th', { class: 'num insp-at' }, '#'), h('th', null, 'Dropped by'), h('th', null, 'Condition'),
    schema.map((column) => h('th', null, column.name)));
  const rows = dropped.map((drop) => h('tr', { class: 'retracted' },
    h('td', { class: 'num insp-at' }, fmtInt(drop.at)),
    h('td', null, h('span', { class: 'chip' }, drop.by || '—')),
    h('td', { class: 'mono insp-why' }, drop.why || '—'),
    schema.map((column, position) => h('td', { class: 'mono' }, cell((drop.row || [])[position])))));
  return h('div', { class: 'tbl-wrap' }, h('table', { class: 'tbl compact insp-tbl' }, h('thead', null, head), h('tbody', null, rows)));
}

function compareView(answer) {
  const into = answer.in || { schema: [], rows: [] };
  const out = answer.out || { schema: [], rows: [] };
  const changed = (answer.columns || []).filter((column) => column.change !== 'same');
  return h('div', { class: 'insp-compare' },
    h('div', { class: 'insp-counts' },
      h('b', null, fmtInt(answer.rows_in)), ' in → ', h('b', null, fmtInt(answer.rows_out)), ' out',
      answer.dropped ? h('span', { class: 'insp-drop-count' }, ` · ${fmtInt(answer.dropped)} dropped`) : null,
      h('span', { class: 'muted' }, ` · ${alignText(answer.align)}`),
      changed.length ? h('span', { class: 'muted' }, ' · ' + changed.map((column) =>
        `${column.name} ${column.change}${column.change === 'retyped' ? ` ${column.from}→${column.to}` : ''}`).join(', ')) : null),
    h('div', { class: 'insp-sides' },
      h('div', null, h('div', { class: 'insp-side-head' }, 'Rows in'), rowsTable(into)),
      h('div', null, h('div', { class: 'insp-side-head' }, 'Rows out'), rowsTable(out))),
    (out.dropped || []).length ? h('div', null, h('div', { class: 'insp-side-head' }, 'Dropped here'),
      droppedTable({ schema: into.schema, dropped: out.dropped })) : null);
}

const ALIGN_TEXT = {
  row: 'one row out for each row in',
  keep: 'the rows out are the rows in, minus the dropped ones',
  none: 'no row-for-row correspondence: this step rebuilds its rows',
};
const alignText = (align) => ALIGN_TEXT[align] || '';

function profileTable(profiles) {
  if (!profiles.length) return h('div', { class: 'empty-state small' }, 'Nothing to profile in this epoch.');
  const head = h('tr', null, ['Column', 'Type', 'Nulls', 'Distinct', 'Min', 'Max', 'Most common'].map((label, index) =>
    h('th', { class: index > 1 && index < 4 && 'num' }, label)));
  const rows = profiles.map((profile) => h('tr', null,
    h('td', null, h('b', null, profile.name)),
    h('td', null, h('span', { class: 'insp-type' }, profile.type)),
    h('td', { class: ['num', profile.nulls && 'insp-nulls'] },
      profile.nulls ? `${fmtInt(profile.nulls)} (${fmtNum(profile.null_pct || 0, 0)}%)` : '0'),
    h('td', { class: 'num' }, fmtInt(profile.distinct) + (profile.distinct_exact === false ? '+' : '')),
    h('td', { class: 'mono' }, cell(profile.min)),
    h('td', { class: 'mono' }, cell(profile.max)),
    h('td', { class: 'mono insp-top' }, (profile.top || []).slice(0, 3).map((top) =>
      h('span', { class: 'chip' }, cell(top.value), ' ×' + fmtInt(top.count))))));
  return h('div', { class: 'tbl-wrap' }, h('table', { class: 'tbl compact insp-tbl' }, h('thead', null, head), h('tbody', null, rows)));
}
