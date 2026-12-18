// The data panel: the real rows at one node of a pipeline.
//
// It is one self-contained module so that any screen can mount it — the
// pipeline page and the editor canvas both do — with one call:
//
//   const panel = inspector({ pipeline: 'shop', node: 7 });
//   somewhere.append(panel.el);
//   panel.destroy();
//
// Four sources fill the same panel, and the header always says which one
// it is showing: a preview of a draft, a live tap on the running epoch, a
// remembered epoch, or a table's committed rows. The server sends one
// shape for all four (inspect.Rows), so there is one renderer here, built
// out of the dashboard's own table, tabs and empty states.
//
// The live stream is this panel's own EventSource. It is deliberately not
// the dashboard's event feed: that feed drops the whole API cache on every
// event and makes the page reload its data, which a frame arriving twice a
// second must never do. A tap frame is applied as a patch to this panel and
// to nothing else.

import { h, fill, clear, fmtInt, fmtNum, fmtAgo, fmtDur, typeFamily, plural } from './util.js';
import * as api from './api.js';
import { tabs, segmented, toolbar, table, typeTag, nullCell, emptyState, histogram, errorBox, skeleton, splitPane } from './components.js';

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

// inspector builds the panel. Options:
//   pipeline  the pipeline whose nodes it shows
//   node      the node to open on, or null for the last table
//   draft     a canvas that has no saved pipeline to tap: { fetch(node, signal, auto) }
//             answers in the same shape from the document being edited.
export function inspector({ pipeline, node = null, draft = null } = {}) {
  const el = h('div', { class: 'inspector' });
  const bar = h('div', { class: 'insp-bar' });
  const head = h('div', { class: 'insp-head' });
  const body = h('div', { class: 'insp-body' });
  el.append(bar, head, body);
  if (draft) head.setAttribute('role', 'status');

  const state = {
    nodes: [], node, tab: 'rows', source: draft ? 'preview' : 'live', paused: false,
    // frame is the newest epoch that moved a row through the selected
    // node, and quiet counts the epochs since then that did not. A
    // pipeline on a short trigger runs epochs that change nothing, and a
    // panel that showed the newest of them would be empty most of the
    // time; the header always names the epoch it is showing.
    epoch: null, live: false, frame: null, quiet: 0, error: '', busy: false,
  };
  let stream = null, closed = false;
  let request = 0;
  let reading = null;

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
  async function show(auto = true) {
    const ticket = ++request;
    reading?.abort();
    state.busy = false;
    if (draft) state.error = '';
    if (state.node == null) return paint(null);
    if (draft && state.frame) return paint(fromFrame());
    if (state.source === 'live') {
      const framed = fromFrame();
      // Nothing is remembered until someone watches, which is what makes
      // a tap free. Until the first epoch arrives, a table node can still
      // show its committed rows, and the header says that is what they
      // are.
      if (framed || !committable()) return paint(framed);
    }
    state.busy = true;
    paintBar();
    if (draft) {
      previewStatus('Loading preview…');
    } else {
      clear(head);
      body.replaceChildren(skeleton('rows', 5));
    }
    try {
      const answer = await ask(auto);
      if (closed || request !== ticket) return;
      if (draft) {
        // One report supplies every tab and every input. Asking again on
        // tab switches would compare different files as new data lands.
        if (!Array.isArray(answer?.sources) || !Array.isArray(answer.steps) ||
            !answer.steps.some(step => step.node === answer.focus)) {
          throw Error('The server returned an incomplete preview.');
        }
        state.frame = {
          source: 'preview', focus: answer.focus, sources: answer.sources,
          took_ms: answer.took_ms, warnings: answer.warnings,
          nodes: answer.steps.map(step => ({ ...step, id: step.node, dropped_in: step.dropped })),
        };
        paint(fromFrame());
      } else paint(answer);
    } catch (err) {
      if (closed || request !== ticket) return;
      state.error = err.message;
      paint(null);
    } finally {
      if (!closed && request === ticket) {
        state.busy = false;
        if (!draft) paintBar();
      }
    }
  }

  // ask fetches the current tab from whichever side answers: the draft on
  // a canvas, or the inspector's endpoints for a pipeline the server runs.
  function ask(auto) {
    const view = state.tab === 'dropped' ? 'rows' : state.tab;
    const side = state.tab === 'dropped' ? 'dropped' : 'out';
    if (draft) {
      reading = new AbortController();
      return draft.fetch(state.node, reading.signal, auto);
    }
    const query = new URLSearchParams({ limit: String(ROWS_PER_EPOCH) });
    if (state.source === 'preview') query.set('source', 'preview');
    if (state.source === 'committed' || state.source === 'live') query.set('source', 'committed');
    if (state.source === 'epoch') query.set('epoch', String(state.epoch));
    if (side === 'dropped') query.set('side', 'dropped');
    return api.get(`/api/inspect/${enc(pipeline)}/nodes/${enc(state.node)}/${view}?${query}`);
  }

  // committable reports whether the selected node is a stored table whose
  // rows can be read while no epoch is in hand. Only the Rows tab: a
  // committed table has no input side and no dropped rows.
  function committable() {
    if (state.tab !== 'rows' || draft) return false;
    const chosen = state.nodes.find((one) => one.node === state.node);
    return !!chosen && chosen.kind === 'table';
  }

  // ---- the live stream -------------------------------------------------

  function connect() {
    if (api.FIXTURES || draft) return;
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
    const tapped = (frame.nodes || []).find((one) => one.id === (draft ? frame.focus : state.node));
    if (!tapped) return null;
    const provenance = {
      run: frame.run, epoch: frame.epoch, computed_at: frame.time,
      wrote_anything: false, sampled: 0, of: tapped.rows_out, truncated: false,
    };
    if (draft) {
      provenance.took_ms = frame.took_ms;
      provenance.files_read = frame.sources.reduce((sum, read) => sum + (read.files || 0), 0);
      provenance.sampleRows = frame.sources.reduce((sum, read) => sum + read.rows, 0);
    }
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
    const inputs = (tapped.inputs || []).map(id => frame.nodes.find(one => one.id === id)).filter(Boolean);
    const feeding = inputs[0];
    const into = feeding
      ? rowsOf(feeding, feeding.sample, { ...provenance, of: feeding.rows_out }, source, 'in')
      : { schema: [], rows: [], weights: [], provenance, source, side: 'in' };
    return {
      kind: 'compare', node: String(tapped.id), label: tapped.label, source,
      provenance: out.provenance,
      align: tapped.align || 'none', rows_in: tapped.rows_in, rows_out: tapped.rows_out,
      dropped: tapped.dropped_in || 0, in: into, out,
      columns: inputs.length > 1 ? [] : columnDiff(into.schema, out.schema),
      otherInputs: inputs.slice(1).map(input => rowsOf(input, input.sample, provenance, source, 'in')),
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

  function picker() {
    if (!state.nodes.length) return h('span', { class: 'muted' }, 'no nodes');
    return h('select', { class: 'insp-node', 'aria-label': 'Node',
      onchange: (event) => { state.node = Number(event.target.value); state.quiet = 0; show(); } },
      state.nodes.map((one) => h('option', { value: one.node, selected: one.node === state.node },
        `${one.label}${one.op ? ' · ' + one.op : ''}`)));
  }

  function sources() {
    return segmented([
      { id: 'live', label: state.live ? 'Live' : 'Last epoch',
        title: state.live ? 'The rows passing this step in the run in flight' : 'The rows of the last epoch that moved rows through this step' },
      { id: 'preview', label: 'Preview', title: 'Run this step now over a bounded sample of its sources. Nothing is written.' },
      { id: 'committed', label: 'Committed', title: 'The rows the table holds now, as of its last commit' },
    ], state.source, (id) => { state.source = id; show(); });
  }

  function paintBar() {
    const available = draft && !state.hasInputs
      ? TABS.filter(tab => tab.id === 'rows' || tab.id === 'profile') : TABS;
    if (draft && !state.frame) return clear(bar);
    const views = tabs(available, state.tab, id => { state.tab = id; show(); });
    if (draft) return fill(bar, views);
    fill(bar, toolbar(
      picker(), views,
      h('span', { class: 'spacer' }),
      sources(),
      h('button', {
        class: ['btn', 'sm', state.paused && 'on'],
        onclick: () => { state.paused = !state.paused; paintBar(); if (!state.paused) show(); },
        title: 'Freeze the live sample so it can be read',
      }, state.paused ? 'Paused' : 'Pause'),
      h('span', { class: ['insp-pip', state.live && !state.paused && 'on'],
        title: state.live ? 'a run is in flight' : 'no run in flight' }),
      state.busy ? h('span', { class: 'muted' }, 'working…') : null));
  }

  // header says where the rows came from and what looking cost.
  function headline(answer) {
    if (!answer) return 'No rows yet.';
    const prov = answer.provenance || {};
    const parts = [];
    const source = answer.source || 'recorded';
    // The badge beside this sentence already says which source it is, so
    // the sentence only adds what the badge cannot: whether a tap is of a
    // run in flight, and which version of a table was read.
    if (source === 'tap') parts.push('live');
    if (source === 'committed') parts.push(`version ${fmtInt(prov.version || 0)}`);
    if (prov.run) parts.push(`update #${prov.run}`);
    if (prov.epoch) parts.push(`epoch ${prov.epoch}`);
    if (draft) parts.push('Over a sample of ' + plural(prov.sampleRows, 'source row'));
    if (prov.of != null) {
      parts.push(prov.truncated
        ? `sampled ${fmtInt(prov.sampled)} of ${plural(prov.of, 'row')}`
        : plural(prov.sampled ?? prov.of, 'row'));
    }
    if (prov.files_read) parts.push(`${fmtInt(prov.files_read)} file${prov.files_read === 1 ? '' : 's'} read`);
    parts.push(prov.wrote_anything ? 'wrote to a table' : 'nothing written');
    if (prov.took_ms) parts.push(fmtDur(prov.took_ms));
    else if (prov.computed_at) parts.push(fmtAgo(prov.computed_at));
    return parts.join(' · ');
  }

  function previewStatus(message = 'Select a step to preview its rows.') {
    clear(bar);
    clear(body);
    if (head.textContent !== message) head.textContent = message;
  }

  function paint(answer) {
    if (draft && !answer) {
      if (!state.error) return previewStatus();
      previewStatus('Preview unavailable');
      return body.append(errorBox('Check the step and its inputs, then choose Read again.', state.error));
    }
    paintBar();
    fill(head,
      h('span', { class: ['insp-src', 'src-' + ((answer && answer.source) || 'none')] }, (answer && answer.source) || 'none'),
      h('span', { class: 'insp-prov' }, headline(answer)),
      !draft && answer?.provenance?.truncated
        ? h('span', { class: 'insp-warn', title: 'Every count below is over the sample, not over all the data.' }, 'over a sample')
        : null,
      state.source === 'live' && state.quiet
        ? h('span', { class: 'muted' }, `${state.quiet} later epoch${state.quiet === 1 ? '' : 's'} changed nothing here`)
        : null);
    if (state.error) return fill(body, errorBox('The inspector could not read this pipeline', state.error));
    if (!answer) {
      return fill(body, state.source === 'live'
        ? emptyState('No epoch has been sampled yet', 'Rows appear here when this pipeline next runs.')
        : emptyState('Nothing to show', 'Pick a step with rows in it.'));
    }
    clear(body);
    if (draft && state.frame?.warnings?.length) body.append(h('div', { class: 'insp-note' }, state.frame.warnings.join(' ')));
    if (answer.note) body.append(h('div', { class: 'insp-note' }, answer.note));
    if (state.tab === 'profile') return body.append(profileTable(answer.profiles || []));
    if (state.tab === 'dropped') return body.append(droppedTable(answer));
    if (state.tab === 'compare') return body.append(compareView(answer));
    if (draft && !answer.rows.length) {
      body.append(h('div', { class: 'insp-note' }, answer.provenance.sampleRows
        ? 'No rows in this sample passed the step. Check its inputs and conditions.'
        : 'The sample contains no source rows. Check the source and choose Read again.'));
      return;
    }
    body.append(rowsTable(answer));
  }

  el.addEventListener('inspect:node', (event) => { state.node = event.detail; show(); });

  (async () => {
    if (!draft) await loadNodes();
    if (closed) return;
    paintBar();
    connect();
    if (!draft || state.node != null) await show();
    else paint(null);
  })();

  return {
    el,
    node: () => state.node,
    invalidate(message) {
      ++request;
      reading?.abort();
      state.frame = state.node = null;
      state.busy = false;
      state.error = '';
      previewStatus(message);
    },
    setNode(id, hasInputs, auto) {
      if (draft) {
        state.frame = null;
        state.hasInputs = hasInputs;
        state.tab = 'rows';
      }
      state.node = id;
      state.quiet = 0;
      show(auto);
    },
    destroy() { closed = true; reading?.abort(); if (stream) { stream.close(); stream = null; } },
  };
}

// ---- renderers --------------------------------------------------------
// One renderer per tab, all of them over the one response shape, and all
// of them through the dashboard's own table.

// cell draws one value of a row. A value that is absent reads as absent,
// never as the word "null" in the same ink as the data.
function cell(value) {
  if (value === undefined) return h('span', { class: 'v-null' }, '—');
  if (value === null) return nullCell();
  if (typeof value === 'number' || typeof value === 'boolean') return h('span', { class: 'v-num' }, String(value));
  if (typeof value === 'object') return h('span', { class: 'mono' }, JSON.stringify(value));
  return String(value);
}

// weightTag draws the Z-set weight: +1 adds a row, −1 takes one away.
function weightTag(weight) {
  if (weight == null) return null;
  const retracted = weight < 0;
  return h('span', { class: ['insp-wt', retracted ? 'w-del' : 'w-add'],
    title: retracted ? 'this row is being taken away' : 'this row is being added' },
    (retracted ? '−' : '+') + Math.abs(weight));
}

// columnHead is a column's name over its declared type.
function columnHead(column) {
  return h('span', { class: 'insp-col' }, h('span', null, column.name),
    typeTag(column.type), column.nullable ? h('span', { class: 'insp-opt', title: 'may be null' }, '?') : null);
}

// Each column is built fresh: a label is a DOM node, and one node cannot
// head two tables at once (the compare view draws two).
const weightColumn = () => ({
  label: h('span', { title: 'the Z-set weight: +1 adds a row, −1 takes one away' }, '±'),
  num: true, width: '3rem', render: (change) => weightTag(change.weight),
});
const atColumn = () => ({ label: '#', num: true, width: '3.5rem', render: (change) => fmtInt(change.at) });

function valueColumns(schema) {
  return schema.map((column, position) => ({
    label: columnHead(column), num: typeFamily(column.type) === 'number',
    render: (change) => cell((change.values || [])[position]),
  }));
}

function rowsTable(answer) {
  const schema = answer.schema || [];
  if (!schema.length) {
    return emptyState('No columns here', 'This step produced no columns in this epoch.');
  }
  const changes = (answer.rows || []).map((values, index) => ({
    values, weight: (answer.weights || [])[index], at: (answer.at || [])[index] ?? index,
  }));
  return table([weightColumn(), atColumn(), ...valueColumns(schema)], changes, {
    data: true, compact: true, maxHeight: '420px',
    rowClass: (change) => change.weight < 0 && 'retracted',
    empty: 'This step produced no changes in this epoch.',
  });
}

function droppedTable(answer) {
  const dropped = answer.dropped || [];
  if (!dropped.length) {
    return emptyState('Nothing was dropped', 'This step kept no rows out of this epoch.');
  }
  const schema = answer.schema || [];
  const cols = [
    { label: '#', num: true, width: '3.5rem', render: (drop) => fmtInt(drop.at) },
    { label: 'Dropped by', render: (drop) => h('span', { class: 'chip' }, drop.by || '—') },
    { label: 'Condition', wide: true, mono: true, render: (drop) => drop.why || '—' },
    ...schema.map((column, position) => ({
      label: columnHead(column), num: typeFamily(column.type) === 'number',
      render: (drop) => cell((drop.row || [])[position]),
    })),
  ];
  return table(cols, dropped, { data: true, compact: true, maxHeight: '420px', rowClass: () => 'retracted' });
}

function compareView(answer) {
  const into = answer.in || { schema: [], rows: [] };
  const out = answer.out || { schema: [], rows: [] };
  const changed = (answer.columns || []).filter((column) => column.change !== 'same');
  const side = (title, rows) => h('div', { class: 'insp-side' },
    h('div', { class: 'insp-side-head' }, title), rowsTable(rows));
  // The two sides share the page evenly, with the system's divider
  // between them rather than a gap of my own.
  return h('div', { class: 'insp-compare' },
    h('div', { class: 'insp-counts' },
      h('b', null, fmtInt(answer.rows_in)), ' in → ', h('b', null, fmtInt(answer.rows_out)), ' out',
      answer.dropped ? h('span', { class: 'insp-drop-count' }, ` · ${fmtInt(answer.dropped)} dropped`) : null,
      h('span', { class: 'muted' }, ` · ${alignText(answer.align)}`),
      changed.length ? h('span', { class: 'muted' }, ' · ' + changed.map((column) =>
        `${column.name} ${column.change}${column.change === 'retyped' ? ` ${column.from}→${column.to}` : ''}`).join(', ')) : null),
    splitPane(answer.otherInputs?.length
      ? h('div', null, side('Left input', into), side('Right input', answer.otherInputs[0]))
      : side('Rows in', into), side('Rows out', out), { asideWidth: '50%', sticky: false }),
    (out.dropped || []).length
      ? h('div', { class: 'insp-side' }, h('div', { class: 'insp-side-head' }, 'Dropped here'),
        droppedTable({ schema: into.schema, dropped: out.dropped }))
      : null);
}

const ALIGN_TEXT = {
  row: 'one row out for each row in',
  keep: 'the rows out are the rows in, minus the dropped ones',
  none: 'no row-for-row correspondence: this step rebuilds its rows',
};
const alignText = (align) => ALIGN_TEXT[align] || '';

function profileTable(profiles) {
  if (!profiles.length) {
    return emptyState('Nothing to profile', 'This step produced no rows in this epoch.');
  }
  const cols = [
    { label: 'Column', render: (profile) => h('b', null, profile.name) },
    { label: 'Type', render: (profile) => typeTag(profile.type) },
    { label: 'Nulls', num: true, render: (profile) => h('span', { class: profile.nulls ? 'insp-nulls' : '' },
      profile.nulls ? `${fmtInt(profile.nulls)} (${fmtNum(profile.null_pct || 0, 0)}%)` : '0') },
    { label: 'Distinct', num: true, render: (profile) => fmtInt(profile.distinct) + (profile.distinct_exact === false ? '+' : '') },
    { label: 'Min', mono: true, render: (profile) => cell(profile.min) },
    { label: 'Max', mono: true, render: (profile) => cell(profile.max) },
    { label: 'Shape', width: '120px', render: (profile) => (profile.histogram
      ? histogram(profile.histogram.counts, { title: `${profile.name}: ${fmtNum(profile.histogram.min, 0)} to ${fmtNum(profile.histogram.max, 0)}` })
      : h('span', { class: 'muted' }, '—')) },
    { label: 'Most common', wide: true, render: (profile) => h('span', { class: 'insp-top' },
      (profile.top || []).slice(0, 3).map((top) => h('span', { class: 'chip' }, cell(top.value), ' ×' + fmtInt(top.count)))) },
  ];
  return table(cols, profiles, { compact: true, maxHeight: '420px' });
}
