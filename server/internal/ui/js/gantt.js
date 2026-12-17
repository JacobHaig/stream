// Gantt timeline of an update: one row per flow, its stages as segments,
// expandable to operator rows and a detail panel.

import { h, s, fmtDur, esc, stateClass, ORIGIN_LABEL } from './util.js';
import { niceTicks, tip } from './charts.js';

// chevron is the fold control: a drawn chevron, which reads at any font size.
const chevron = () => s('svg', { viewBox: '0 0 16 16', width: 12, height: 12, 'aria-hidden': 'true' }, s('path', { d: 'M6 3.5 10.5 8 6 12.5', fill: 'none', stroke: 'currentColor', 'stroke-width': 1.8, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }));

// wrappable makes a leaf row with a long expression expand in place on click
// or Enter, so the whole expression can be read.
function wrappable(row, label) {
  row.classList.add('wrappable');
  row.tabIndex = 0;
  row.setAttribute('role', 'button');
  row.setAttribute('aria-expanded', 'false');
  row.setAttribute('aria-label', 'Show the full expression of ' + label);
  const toggle = () => { const on = row.classList.toggle('wrap'); row.setAttribute('aria-expanded', String(on)); };
  row.addEventListener('click', toggle);
  row.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); toggle(); } });
}

export const STAGE_COLORS = {
  plan: 'var(--stage-plan)', read: 'var(--stage-read)', compute: 'var(--stage-compute)',
  audit: 'var(--stage-audit)', write: 'var(--stage-write)', checkpoint: 'var(--stage-checkpoint)', offset_log: 'var(--stage-offset-log)', wait: 'var(--stage-wait)',
  run: 'var(--stage-compute)', epoch: 'var(--stage-read)',
};
const stageColor = (n) => STAGE_COLORS[n] || 'var(--series-6)';

// gantt({rows:[{id, label, sub, badge, state, start, dur, segments:[{name,start,dur}],
//   children:[{label, sub, start, dur, tip}], detail: () => Element}], total, expanded:Set, onToggle})
export function gantt(o) {
  const total = Math.max(1, o.total);
  const ticks = niceTicks(0, total, 6).filter((t) => t <= total * 1.001);
  const pct = (v) => (Math.max(0, v) / total) * 100;
  const root = h('div', { class: 'gantt' });
  root.append(h('div', { class: 'g-row g-head' },
    h('div', { class: 'g-label' }, o.labelHead || 'Flow'),
    h('div', { class: 'g-track' }, ticks.map((t) => h('span', { class: 'g-tick', style: { left: pct(t) + '%' } }, fmtDur(t)))),
    h('div', { class: 'g-dur' }, 'Duration')));
  const grid = () => h('div', { class: 'g-grid' }, ticks.map((t) => h('i', { style: { left: pct(t) + '%' } })));

  for (const r of o.rows) {
    const open = o.expanded && o.expanded.has(r.id);
    const st = stateClass(r.state);
    const running = r.dur == null && (st === 'running' || st === 'recomputing');
    let start = r.start;
    let dur = r.dur ?? (running ? Math.max(0, total - r.start) : null);
    // stages may begin before the flow (a shared plan step); the bar covers them
    if (dur != null && r.segments && r.segments.length) {
      const s0 = Math.min(start, ...r.segments.map((sg) => sg.start));
      const s1 = Math.max(start + dur, ...r.segments.map((sg) => sg.start + (sg.dur ?? (running ? Math.max(0, total - sg.start) : 0))));
      start = s0; dur = s1 - s0;
    }
    const row = h('div', { class: ['g-row', 'st-' + st, open && 'open', (r.children?.length || r.detail) && 'expandable'], tabindex: 0, role: 'button', 'aria-expanded': String(!!open) });
    row.dataset.flow = r.id;
    const lab = h('div', { class: 'g-label' },
      h('span', { class: 'caret' }, (r.children?.length || r.detail) ? chevron() : null),
      h('span', { class: 'dot st-' + st }),
      h('span', { class: 'g-name', title: r.label }, r.label),
      r.badge || null,
      r.sub ? h('span', { class: 'g-sub' }, r.sub) : null);
    const track = h('div', { class: 'g-track' }, grid());
    if (dur != null) {
      const bar = h('div', { class: ['g-bar', running && 'running'], style: { left: pct(start) + '%', width: `max(3px, ${pct(dur)}%)` } });
      const segs = r.segments || [];
      if (segs.length) {
        for (const sg of segs) {
          const sd = sg.dur ?? (running ? Math.max(0, total - sg.start) : 0);
          const shared = (r.shared || []).includes(sg.name);
          const el = h('span', { class: ['g-seg', shared && 'shared'], style: { left: (dur ? ((sg.start - start) / dur) * 100 : 0) + '%', width: (dur ? (sd / dur) * 100 : 0) + '%', background: stageColor(sg.name) } });
          tip(el, `<div class="tt-title">${esc(r.label)} · ${esc(sg.name)}</div><div class="tt-kv"><span>Start</span><b>+${esc(fmtDur(sg.start))}</b></div><div class="tt-kv"><span>Duration</span><b>${esc(sg.dur == null ? 'running…' : fmtDur(sg.dur))}</b></div>${shared ? '<div class="tt-note">shared by the whole epoch; not counted in the flow duration</div>' : ''}`);
          bar.append(el);
        }
      } else bar.classList.add('plain');
      track.append(bar);
    } else if (st === 'queued' || st === 'waiting' || st === 'skipped') {
      track.append(h('div', { class: 'g-note' }, st === 'queued' ? 'queued' : st === 'waiting' ? 'waiting for input' : 'skipped'));
    }
    row.append(lab, track, h('div', { class: 'g-dur', title: r.durTitle || '' }, running ? h('span', { class: 'live-dur' }, fmtDur(dur) + '…') : r.durLabel ?? fmtDur(r.dur)));
    const toggle = () => { if (o.onToggle && (r.children?.length || r.detail)) o.onToggle(r.id); };
    row.addEventListener('click', toggle);
    row.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); toggle(); } });
    root.append(row);
    if (open) {
      for (const c of r.children || []) {
        const crow = h('div', { class: ['g-row', 'g-child', c.skipped && 'op-skipped'] },
          h('div', { class: 'g-label' }, h('span', { class: 'caret' }, c.sub ? chevron() : null), h('span', { class: 'g-op-kind' }, c.kind || ''), h('span', { class: 'g-name', title: c.label }, c.label), c.sub ? h('span', { class: 'g-sub mono', title: c.sub }, c.sub) : null, c.note ? h('span', { class: 'g-note' }, c.note) : null),
          h('div', { class: 'g-track' }, grid(), c.dur != null ? h('div', { class: 'g-bar op', style: { left: pct(c.start) + '%', width: `max(2px, ${pct(c.dur)}%)` } }) : null),
          h('div', { class: 'g-dur' }, c.dur === 0 ? '< 1 µs' : c.dur == null ? h('span', { class: 'faint' }, 'n/a') : fmtDur(c.dur)));
        if (c.sub) wrappable(crow, c.label);
        if (c.tip) tip(crow.querySelector('.g-track'), c.tip);
        root.append(crow);
      }
      if (r.detail) root.append(h('div', { class: 'g-detail' }, r.detail()));
    }
  }
  root.append(h('div', { class: 'g-legend' }, [...new Set(o.rows.flatMap((r) => (r.segments || []).map((sg) => sg.name)))].map((k) => k).map((k) => h('span', { class: 'legend-item' }, h('i', { style: { background: stageColor(k) } }), k))));
  return root;
}

// ---- span tree (trace) --------------------------------------------------------

// buildTrace turns an update into a tree of spans: the server's spans when it
// sends them (update → epoch → stage → flow), else spans made from the flows
// and their stages. Each flow's operators become its children. Returns the
// root nodes; each node is {key, kind, name, start, dur, state, sub, meta,
// tip, children, timed}.
export function buildTrace(u) {
  const flows = u.flows || [];
  const byTable = new Map(flows.map((f) => [f.table, f]));
  const running = u.state === 'running';
  let spans = (u.spans || []).map((sp) => ({ ...sp }));
  if (!spans.length) {
    // no spans from the server: update → flow → stage
    spans.push({ id: 0, parent: -1, kind: 'update', name: `update ${u.id}`, start_ms: 0, duration_ms: u.duration_ms, state: u.state });
    let id = 1;
    for (const f of flows) {
      const fid = id++;
      spans.push({ id: fid, parent: 0, kind: 'flow', name: f.table, table: f.table, start_ms: f.start_ms, duration_ms: f.duration_ms, state: f.state });
      for (const sg of f.stages) spans.push({ id: id++, parent: fid, kind: 'stage', name: sg.name, start_ms: sg.start_ms, duration_ms: sg.duration_ms });
    }
  }
  const nodes = new Map(spans.map((sp) => [sp.id, {
    key: 's' + sp.id, kind: sp.kind, name: sp.name, start: sp.start_ms || 0,
    dur: sp.duration_ms ?? null, state: sp.state || (running && sp.duration_ms == null ? 'running' : ''),
    sub: sp.kind === 'epoch' && sp.epoch != null && !String(sp.name).includes(String(sp.epoch)) ? `epoch ${sp.epoch}` : '', children: [], timed: sp.duration_ns != null || sp.duration_us != null || sp.duration_ms > 0, table: sp.table,
    attrs: sp.attrs || {}, node: sp.node ?? sp.attrs?.node, elided: !!(sp.attrs && sp.attrs.elided != null && sp.attrs.elided !== 'false'),
  }]));
  const roots = [];
  for (const sp of spans) {
    const n = nodes.get(sp.id);
    const p = nodes.get(sp.parent);
    if (p && sp.parent !== sp.id) p.children.push(n); else roots.push(n);
  }
  // operators under each flow span, in plan order (sink first, scans last)
  for (const n of nodes.values()) {
    if (n.kind !== 'flow') continue;
    const f = byTable.get(n.table || n.name);
    if (!f) continue;
    n.state = n.state || f.state;
    n.sub = f.decision && !['unchanged', 'new_data', 'none'].includes(f.decision.kind) ? f.decision.kind.replace(/_/g, ' ') : n.sub;
    n.meta = `+${f.rows_added} −${f.rows_removed}`;
    // the server sends operator spans once the engine times operators; fill
    // them in from the flow's operators, else make one marker per operator
    const sent = n.children.filter((c) => c.kind === 'operator');
    if (sent.length) {
      for (const c of sent) {
        // spans name their plan node; fall back to the operator id, then the label
        const ops = f.operators || [];
        const o = ops.find((x) => c.node != null && x.node === c.node) || ops.find((x) => c.node != null && x.id === c.node) || ops.find((x) => (x.label || x.kind) === c.name);
        Object.assign(c, opNode(o || { kind: c.attrs.kind || c.name, label: c.name, rows_in: +c.attrs.rows_in || 0, rows_out: +c.attrs.rows_out || 0, state_bytes: +c.attrs.state_bytes || 0, expr: c.attrs.expr }, n, c));
      }
      for (const o of (f.operators || []).filter((x) => x.node === null || x.node === -1)) n.children.push({ ...opNode(o, n, null), fused: true });
    } else {
      for (const o of f.operators || []) n.children.push(opNode(o, n, null));
    }
  }
  return roots;
}

// opNode makes the trace row for one operator. A span from the server gives
// the real start and duration; without one the operator is an untimed marker.
function opNode(o, flow, span) {
  const origin = o.origin || span?.attrs?.origin || '';
  // a node that ran and was measured has a time even when it is 0, which
  // means under 1 µs; only old history has no timings at all
  const timed = !origin && (!!span?.timed || o.time_ns != null || o.time_us != null || o.time_ms > 0);
  const time = span && span.dur > 0 ? span.dur : o.time_ms || 0;
  const rowsIn = o.rows_in > 0 ? o.rows_in : 0;
  const rows = rowsIn ? `${fmtRows(rowsIn)} → ${rowsWord(o.rows_out)}` : `${rowsWord(o.rows_out)} out`;
  return {
    origin,
    key: span ? span.key : flow.key + '-op' + o.id, kind: 'operator', opKind: o.kind, name: o.label || o.kind,
    start: span ? span.start : flow.start, dur: timed ? time : null, timed, state: span?.state || '', sub: o.expr || '',
    meta: origin === 'skipped' ? ORIGIN_LABEL.skipped : origin ? `${rowsWord(o.rows_out)} · ${ORIGIN_LABEL[origin] || origin}` : timed && !o.rows_out && !rowsIn ? '0 rows · no new input' : rows, children: span ? span.children : [],
    tip: `<div class="tt-title">${esc(o.label || o.kind)} <span style="color:var(--text-muted);font-weight:500">${esc(o.kind)}</span></div>`
      + (o.expr ? `<div class="tt-note mono" style="border:0;margin:0 0 6px;padding:0">${esc(o.expr)}</div>` : '')
      + (origin ? `<div class="tt-kv"><span>Origin</span><b>${esc(ORIGIN_LABEL[origin] || origin)}</b></div>` : '')
      + `<div class="tt-kv"><span>Rows in → out</span><b>${rowsIn ? esc(fmtRows(rowsIn)) : 'not reported'} → ${esc(fmtRows(o.rows_out))}</b></div>`
      + `<div class="tt-kv"><span>Time</span><b>${timed ? (time > 0 ? esc(fmtDur(time)) : '&lt; 1 µs') : origin ? 'not timed (' + esc(ORIGIN_LABEL[origin] || origin) + ')' : 'not reported'}</b></div>`
      + (o.state_bytes > 0 ? `<div class="tt-kv"><span>State size</span><b>${esc(fmtRows(o.state_bytes))} B</b></div>` : '')
      + (o.schema ? `<div class="tt-note mono">${esc(o.schema)}</div>` : ''),
  };
}

const rowsWord = (n) => `${fmtRows(n ?? 0)} ${n === 1 ? 'row' : 'rows'}`;
const fmtRows = (n) => (n == null ? '—' : n >= 1e6 ? (n / 1e6).toFixed(1) + 'M' : n >= 1e4 ? (n / 1e3).toFixed(1) + 'k' : String(n));

const SPAN_COLORS = { update: 'var(--stage-plan)', epoch: 'var(--stage-read)', flow: 'var(--stage-compute)', operator: 'var(--kind-materialized-view)' };

// traceGantt renders the span tree: one row per span, indented by depth,
// collapsible. A span without a duration is drawn as a thin marker with
// "no timing", so it never disappears.
export function traceGantt(roots, o) {
  const total = Math.max(1, o.total);
  const ticks = niceTicks(0, total, 6).filter((t) => t <= total * 1.001);
  const pct = (v) => Math.min(100, (Math.max(0, v) / total) * 100);
  const collapsed = o.collapsed || new Set();
  const root = h('div', { class: 'gantt trace' });
  root.append(h('div', { class: 'g-row g-head' },
    h('div', { class: 'g-label' }, 'Span'),
    h('div', { class: 'g-track' }, ticks.map((t) => h('span', { class: 'g-tick', style: { left: pct(t) + '%' } }, fmtDur(t)))),
    h('div', { class: 'g-dur' }, 'Duration')));
  const grid = () => h('div', { class: 'g-grid' }, ticks.map((t) => h('i', { style: { left: pct(t) + '%' } })));
  const walk = (n, depth) => {
    const st = stateClass(n.state);
    const running = n.dur == null && (st === 'running' || st === 'recomputing');
    const dur = n.dur ?? (running ? Math.max(0, total - n.start) : null);
    const hasKids = n.children.length > 0;
    const open = hasKids && !collapsed.has(n.key);
    const row = h('div', { class: ['g-row', 'trace-row', 'k-' + n.kind, n.origin === 'skipped' && 'op-skipped', hasKids && 'expandable', open && 'open'], tabindex: hasKids ? 0 : null, role: hasKids ? 'button' : null, 'aria-expanded': hasKids ? String(open) : null });
    row.dataset.focus = n.key;
    row.append(h('div', { class: 'g-label', style: { paddingLeft: 12 + depth * 16 + 'px' } },
      h('span', { class: 'caret' }, hasKids || n.sub ? chevron() : null),
      h('span', { class: 'span-kind k-' + n.kind }, n.kind === 'operator' ? n.opKind || 'op' : n.kind),
      h('span', { class: 'g-name', title: n.name }, n.elided && n.attrs.from_epoch != null ? `epochs ${n.attrs.from_epoch} to ${n.attrs.to_epoch}` : n.name),
      n.sub ? h('span', { class: ['g-sub', n.kind === 'operator' && 'mono'], title: n.sub }, n.sub) : null));
    const track = h('div', { class: 'g-track' }, grid());
    const zero = n.timed && dur === 0;
    if (n.elided) {
      // stands for the epochs the server left out of a long update
      row.classList.add('elided');
      track.append(h('div', { class: 'g-elided' }), h('span', { class: 'g-meta untimed elided-note', style: { left: '8px' } }, `${n.attrs.elided != null && !isNaN(+n.attrs.elided) ? (+n.attrs.elided === 1 ? '1 epoch' : `${+n.attrs.elided} epochs`) + ' ' : ''}left out to keep the update small`));
    } else if ((dur != null && dur > 0) || zero) {
      const bar = h('div', { class: ['g-bar', 'plain', running && 'running'], style: { left: pct(n.start) + '%', width: `max(3px, ${pct(dur)}%)`, background: n.kind === 'stage' ? stageColor(n.name) : SPAN_COLORS[n.kind] || 'var(--series-6)' } });
      track.append(bar);
      if (n.meta) {
        // the label goes after the bar, or before it when the bar reaches the right edge
        const end = pct(n.start + dur);
        track.append(h('span', { class: 'g-meta', style: end > 72 ? { right: `calc(${100 - pct(n.start)}% + 6px)` } : { left: `calc(${end}% + 6px)` } }, n.meta));
      }
    } else {
      // no timing: a thin marker at the start, with the row counts beside it
      track.append(h('div', { class: 'g-marker', style: { left: pct(n.start) + '%' } }),
        h('span', { class: 'g-meta untimed', style: { left: `calc(${pct(n.start)}% + 8px)` } }, [n.meta, n.fused ? 'fused into its parent' : n.origin ? null : 'no timing'].filter(Boolean).join(' · ')));
    }
    if (n.elided) tip(track, `<div class="tt-title">${esc(n.name)}</div><div class="tt-note">The server keeps the first and last 50 epochs of a long update; the ones between are left out.</div>`);
    else if (n.tip) tip(track, n.tip);
    else tip(track, `<div class="tt-title">${esc(n.name)}</div><div class="tt-kv"><span>Kind</span><b>${esc(n.kind)}</b></div><div class="tt-kv"><span>Start</span><b>+${esc(fmtDur(n.start))}</b></div><div class="tt-kv"><span>Duration</span><b>${dur ? esc(fmtDur(dur)) : zero ? '&lt; 1 µs' : 'not reported'}</b></div>${n.meta ? `<div class="tt-kv"><span>Rows</span><b>${esc(n.meta)}</b></div>` : ''}`);
    row.append(track, h('div', { class: 'g-dur', title: dur || zero ? '' : n.fused ? 'runs inside its parent operator' : n.origin ? 'not timed: ' + (ORIGIN_LABEL[n.origin] || n.origin) : 'no timing recorded for this span' }, running ? h('span', { class: 'live-dur' }, fmtDur(dur) + '…') : dur ? fmtDur(dur) : zero ? '< 1 µs' : n.elided ? h('span', { class: 'faint' }, '—') : h('span', { class: 'faint' }, 'n/a')));
    if (!hasKids && n.sub) wrappable(row, n.name);
    if (hasKids) {
      const toggle = () => o.onToggle && o.onToggle(n.key);
      row.addEventListener('click', toggle);
      row.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); toggle(); } });
    }
    root.append(row);
    if (open) for (const c of n.children) walk(c, depth + 1);
  };
  for (const r of roots) walk(r, 0);
  return root;
}
