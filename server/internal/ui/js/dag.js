// Layered DAG layout (Sugiyama style) and an SVG renderer with pan and zoom.
//
// Steps: break cycles, longest-path layering (roots pulled next to their
// first consumer), dummy nodes on long edges, barycentre ordering sweeps
// that keep the ordering with the fewest crossings, then coordinate
// assignment by iterative neighbour averaging with order-preserving
// separation. Edges are cubic curves through their dummy points.

import { s, h, clear, esc, fmtNum, fmtDur, fmtBytes, KIND_LABEL, KIND_SHORT, DECISION_LABEL, label, stateClass, plural, countUnit } from './util.js';
import { showTip, hideTip } from './charts.js';

export function layout(nodes, edges, o = {}) {
  const W = o.nodeW || 216, H = o.nodeH || 72, GX = o.gapX || 104, GY = o.gapY || 22;
  const ids = nodes.map((n) => n.id);
  const idx = new Map(ids.map((id, i) => [id, i]));
  const E = edges.filter((e) => idx.has(e.from) && idx.has(e.to) && e.from !== e.to);

  // 1. break cycles with a DFS: back edges are reversed for layout only
  const out = ids.map(() => []);
  E.forEach((e, i) => out[idx.get(e.from)].push(i));
  const color = new Array(ids.length).fill(0);
  const reversed = new Set();
  const dfs = (u) => {
    color[u] = 1;
    for (const ei of out[u]) {
      const v = idx.get(E[ei].to);
      if (color[v] === 1) reversed.add(ei);
      else if (color[v] === 0) dfs(v);
    }
    color[u] = 2;
  };
  ids.forEach((_, i) => { if (!color[i]) dfs(i); });
  const DE = E.map((e, i) => (reversed.has(i) ? { a: idx.get(e.to), b: idx.get(e.from), e, rev: true } : { a: idx.get(e.from), b: idx.get(e.to), e }));

  // 2. longest-path layering
  const preds = ids.map(() => []), succs = ids.map(() => []);
  for (const d of DE) { preds[d.b].push(d.a); succs[d.a].push(d.b); }
  const layer = new Array(ids.length).fill(-1);
  const visit = (u) => {
    if (layer[u] >= 0) return layer[u];
    layer[u] = 0; // guards against leftover cycles
    let l = 0;
    for (const p of preds[u]) l = Math.max(l, visit(p) + 1);
    return (layer[u] = l);
  };
  ids.forEach((_, i) => visit(i));
  // pull roots right, next to their nearest consumer
  for (let i = 0; i < ids.length; i++) {
    if (!preds[i].length && succs[i].length) layer[i] = Math.min(...succs[i].map((v) => layer[v])) - 1;
  }
  const minL = Math.min(...layer, 0);
  for (let i = 0; i < layer.length; i++) layer[i] -= minL;
  const L = Math.max(0, ...layer) + 1;

  // 3. virtual graph with dummies
  const V = ids.map((id, i) => ({ id, i, layer: layer[i], dummy: false, h: H }));
  const vEdges = []; // [from v, to v]
  const chains = []; // per DE: list of v indices
  for (const d of DE) {
    const chain = [d.a];
    let prev = d.a;
    for (let l = layer[d.a] + 1; l < layer[d.b]; l++) {
      const v = V.length;
      V.push({ id: `__d${v}`, i: v, layer: l, dummy: true, h: 6 });
      vEdges.push([prev, v]); chain.push(v); prev = v;
    }
    vEdges.push([prev, d.b]); chain.push(d.b);
    chains.push(chain);
  }
  const vin = V.map(() => []), vout = V.map(() => []);
  for (const [a, b] of vEdges) { vout[a].push(b); vin[b].push(a); }

  // 4. ordering
  let layers = Array.from({ length: L }, () => []);
  // initial order: DFS from roots in input order, which keeps related nodes together
  const seen = new Set();
  const place = (v) => { if (seen.has(v)) return; seen.add(v); layers[V[v].layer].push(v); for (const w of vout[v]) place(w); };
  V.forEach((v) => { if (!vin[v.i].length) place(v.i); });
  V.forEach((v) => place(v.i));
  const pos = new Array(V.length);
  const setPos = (ls) => ls.forEach((l) => l.forEach((v, k) => { pos[v] = k; }));
  setPos(layers);
  const crossings = (ls) => {
    let c = 0;
    for (let l = 0; l < ls.length - 1; l++) {
      // Count earlier edges landing strictly below each target with a
      // Fenwick tree. Insert a source's edges together so shared endpoints
      // never cross. Each sweep costs O(edges * log(layer width)).
      const counts = new Uint32Array(ls[l + 1].length + 1);
      let seenEdges = 0;
      for (const source of ls[l]) {
        for (const target of vout[source]) {
          c += seenEdges;
          for (let i = pos[target] + 1; i > 0; i -= i & -i) c -= counts[i];
        }
        for (const target of vout[source]) {
          seenEdges++;
          for (let i = pos[target] + 1; i < counts.length; i += i & -i) counts[i]++;
        }
      }
    }
    return c;
  };
  let best = layers.map((l) => l.slice()), bestC = crossings(layers);
  for (let it = 0; it < 16 && bestC > 0; it++) {
    const down = it % 2 === 0;
    const range = down ? [...Array(L).keys()].slice(1) : [...Array(L).keys()].reverse().slice(1);
    for (const l of range) {
      const nb = down ? vin : vout;
      const bc = new Map();
      for (const v of layers[l]) {
        const ns = nb[v];
        bc.set(v, ns.length ? ns.reduce((a, w) => a + pos[w], 0) / ns.length : pos[v]);
      }
      layers[l].sort((a, b) => bc.get(a) - bc.get(b) || pos[a] - pos[b]);
      layers[l].forEach((v, k) => { pos[v] = k; });
    }
    const c = crossings(layers);
    if (c < bestC) { bestC = c; best = layers.map((x) => x.slice()); }
  }
  layers = best;
  setPos(layers);

  // 5. coordinates: x by layer, y by neighbour averaging with separation
  const y = new Array(V.length);
  const sep = (a, b) => (V[a].h + V[b].h) / 2 + (V[a].dummy || V[b].dummy ? GY / 2 : GY);
  for (const l of layers) {
    let acc = 0;
    l.forEach((v, k) => { if (k) acc += sep(l[k - 1], v); y[v] = acc; });
    const mid = acc / 2;
    l.forEach((v) => { y[v] -= mid; });
  }
  const resolve = (l, want) => {
    // forward then backward pass keep order and spacing; result is the average
    const n = l.length, f = new Array(n), b = new Array(n);
    for (let k = 0; k < n; k++) f[k] = k ? Math.max(want[k], f[k - 1] + sep(l[k - 1], l[k])) : want[k];
    for (let k = n - 1; k >= 0; k--) b[k] = k < n - 1 ? Math.min(want[k], b[k + 1] - sep(l[k], l[k + 1])) : want[k];
    const r = f.map((v, k) => (v + b[k]) / 2);
    // re-enforce spacing after averaging
    for (let k = 1; k < n; k++) r[k] = Math.max(r[k], r[k - 1] + sep(l[k - 1], l[k]));
    return r;
  };
  for (let it = 0; it < 24; it++) {
    const down = it % 2 === 0;
    const order = down ? layers : [...layers].reverse();
    for (const l of order) {
      const want = l.map((v) => {
        const ns = [...vin[v], ...vout[v]];
        if (!ns.length) return y[v];
        const avg = ns.reduce((a, w) => a + y[w], 0) / ns.length;
        return V[v].dummy ? avg : y[v] * 0.15 + avg * 0.85;
      });
      const r = resolve(l, want);
      l.forEach((v, k) => { y[v] = r[k]; });
    }
  }
  let minY = Infinity, maxY = -Infinity;
  V.forEach((v, i) => { minY = Math.min(minY, y[i] - v.h / 2); maxY = Math.max(maxY, y[i] + v.h / 2); });
  const PAD = o.pad ?? 16;
  const xOf = (l) => PAD + l * (W + GX);
  const outNodes = nodes.map((n, i) => ({ ...n, x: xOf(layer[i]), y: y[i] - minY + PAD - H / 2, w: W, h: H, rank: layer[i] }));
  const outEdges = DE.map((d, k) => {
    let chain = chains[k].map((v) => ({ x: xOf(V[v].layer), y: y[v] - minY + PAD, dummy: V[v].dummy }));
    if (d.rev) chain = chain.reverse();
    const pts = chain.map((p, j) => ({
      x: p.dummy ? p.x + W / 2 : j === 0 ? p.x + W : j === chain.length - 1 ? p.x : p.x + W / 2,
      y: p.y,
    }));
    return { ...d.e, points: pts, back: !!d.rev };
  });
  return { nodes: outNodes, edges: outEdges, width: xOf(L - 1) + W + PAD, height: maxY - minY + PAD * 2, crossings: bestC };
}

// pathThrough draws a smooth left-to-right curve through the points.
function pathThrough(pts, back) {
  if (back) {
    // a back edge loops under the nodes
    const a = pts[0], b = pts.at(-1);
    const dy = 56;
    return `M${a.x},${a.y} C${a.x + 40},${a.y + dy} ${b.x - 40},${b.y + dy} ${b.x},${b.y}`;
  }
  let d = `M${pts[0].x},${pts[0].y}`;
  for (let i = 1; i < pts.length; i++) {
    const p = pts[i - 1], q = pts[i];
    const dx = Math.max(24, (q.x - p.x) * 0.5);
    d += ` C${p.x + dx},${p.y} ${q.x - dx},${q.y} ${q.x},${q.y}`;
  }
  return d;
}

function trunc(str, max) { str = String(str ?? ''); return str.length > max ? str.slice(0, max - 1) + '…' : str; }

// ---- renderer --------------------------------------------------------------------------------

// renderDAG(graph, {drawNode, onNodeClick, nodeTip, selected, nodeW, nodeH, edgeLabel, maxHeight, empty})
// returns an element with the graph and zoom controls.
const MIN_FIT = 0.78;

export function renderDAG(graph, o = {}) {
  const box = h('div', { class: 'dag' });
  if (!graph.nodes.length) { box.append(h('div', { class: 'empty-state small' }, o.empty || 'No tables yet')); return box; }
  const L = layout(graph.nodes, graph.edges, { nodeW: o.nodeW, nodeH: o.nodeH, gapX: o.gapX, gapY: o.gapY });
  const svg = s('svg', { class: 'dag-svg', role: 'group', 'aria-label': o.ariaLabel || 'Dependency graph' });
  const defs = s('defs');
  for (const k of ['default', 'active', 'failed', 'cross']) {
    defs.append(s('marker', { id: `arrow-${k}`, viewBox: '0 0 10 10', refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: 'auto-start-reverse' },
      s('path', { d: 'M0,1 L9,5 L0,9 z', class: `arrow arrow-${k}` })));
  }
  svg.append(defs);
  const vp = s('g', { class: 'viewport' });
  svg.append(vp);
  const eg = s('g', { class: 'edges' }), lg = s('g', { class: 'edge-labels' }), ng = s('g', { class: 'nodes' });
  vp.append(eg, ng, lg);
  const byId = new Map(L.nodes.map((n) => [n.id, n]));
  // edge labels keep clear of node boxes and of each other
  const CLEAR = 6;
  const taken = L.nodes.map((n) => ({ x0: n.x - CLEAR, y0: n.y - CLEAR, x1: n.x + n.w + CLEAR, y1: n.y + n.h + CLEAR }));
  const hits = (r) => taken.some((b) => r.x0 < b.x1 && r.x1 > b.x0 && r.y0 < b.y1 && r.y1 > b.y0);
  const labelSpot = (pts, back, w) => {
    const curves = back
      ? [[pts[0], { x: pts[0].x + 40, y: pts[0].y + 56 }, { x: pts.at(-1).x - 40, y: pts.at(-1).y + 56 }, pts.at(-1)]]
      : pts.slice(1).map((q, i) => { const p = pts[i], dx = Math.max(24, (q.x - p.x) * 0.5); return [p, { x: p.x + dx, y: p.y }, { x: q.x - dx, y: q.y }, q]; });
    const mid = Math.floor((curves.length - 1) / 2);
    const order = curves.map((c, i) => i).sort((a, b) => Math.abs(a - mid) - Math.abs(b - mid) || a - b);
    const at = ([p, c1, c2, q], t) => { const u = 1 - t; return { x: u * u * u * p.x + 3 * u * u * t * c1.x + 3 * u * t * t * c2.x + t * t * t * q.x, y: u * u * u * p.y + 3 * u * u * t * c1.y + 3 * u * t * t * c2.y + t * t * t * q.y }; };
    const box = (c) => ({ x0: c.x - w / 2, y0: c.y - 9, x1: c.x + w / 2, y1: c.y + 9 });
    for (const i of order) for (const t of [0.5, 0.4, 0.6, 0.3, 0.7, 0.2, 0.8]) {
      const c = at(curves[i], t);
      if (!hits(box(c))) { taken.push(box(c)); return c; }
    }
    const c = at(curves[mid], 0.5);
    taken.push(box(c));
    return c;
  };

  for (const e of L.edges) {
    const to = byId.get(e.to), from = byId.get(e.from);
    const kind = e.cross ? 'cross' : ['running', 'recomputing'].includes(stateClass(to?.status)) ? 'active' : stateClass(to?.status) === 'failed' ? 'failed' : 'default';
    const p = s('path', { d: pathThrough(e.points, e.back), class: ['edge', `edge-${kind}`, e.cross && 'edge-cross'], 'marker-end': `url(#arrow-${kind})` });
    p.dataset.from = e.from; p.dataset.to = e.to;
    eg.append(p);
    const lbl = o.edgeLabel ? o.edgeLabel(e, from, to) : e.rows != null ? plural(e.rows, 'row') : null;
    if (lbl) {
      const w = lbl.length * 6 + 12;
      const { x: mx, y: my } = labelSpot(e.points, e.back, w);
      const g = s('g', { class: 'edge-label', transform: `translate(${mx},${my})` });
      g.append(s('rect', { x: -w / 2, y: -9, width: w, height: 18, rx: 9 }), s('text', { x: 0, y: 4, 'text-anchor': 'middle' }, lbl));
      lg.append(g);
    }
  }
  const draw = o.drawNode || drawTableNode;
  for (const n of L.nodes) {
    const g = s('g', { class: ['node', 'st-' + stateClass(n.status), n.kind && 'kind-' + n.kind, o.selected === n.id && 'selected', (o.onNodeClick || n.href) && 'clickable'], transform: `translate(${n.x},${n.y})`, tabindex: 0 });
    g.dataset.id = n.id;
    g.setAttribute('role', o.onNodeClick ? 'button' : n.href ? 'link' : 'group');
    g.setAttribute('aria-label', [n.name, n.status, n.sub, n.meta].filter(Boolean).join(', '));
    g.addEventListener('focus', () => {
      if (!g.matches(':focus-visible')) return;
      const bounds = g.getBoundingClientRect();
      const frame = svg.getBoundingClientRect();
      if (bounds.left < frame.left || bounds.right > frame.right - 48 ||
          bounds.top < frame.top || bounds.bottom > frame.bottom) {
        tx = (frame.width - 48) / 2 - (n.x + n.w / 2) * scale;
        ty = frame.height / 2 - (n.y + n.h / 2) * scale;
        apply();
      }
    });
    draw(g, n, n.w, n.h);
    g.addEventListener('mouseenter', () => highlight(n.id, true));
    g.addEventListener('mouseleave', () => { highlight(n.id, false); hideTip(); });
    if (o.nodeTip) g.addEventListener('mousemove', (ev) => showTip(o.nodeTip(n), ev.clientX, ev.clientY));
    const act = (ev) => { if (o.onNodeClick) o.onNodeClick(n, ev); else if (n.href) location.hash = n.href; };
    g.addEventListener('click', act);
    g.addEventListener('keydown', (ev) => { if (ev.key === 'Enter' || (ev.key === ' ' && o.onNodeClick)) { ev.preventDefault(); act(ev); } });
    ng.append(g);
  }
  function highlight(id, on) {
    for (const p of eg.children) {
      const hit = p.dataset.from === id || p.dataset.to === id;
      p.classList.toggle('hl', on && hit);
      p.classList.toggle('dim', on && !hit);
    }
  }

  // pan and zoom
  const maxH = o.maxHeight || 520;
  let scale = 1, tx = 0, ty = 0, fitScale = 1, room = 0;
  const apply = () => {
    vp.setAttribute('transform', `translate(${tx},${ty}) scale(${scale})`);
    box.classList.toggle('overflowing', tx + L.width * scale > room + 1);
  };
  let labelsFitted = false;
  const fit = (overview = false) => {
    if (!labelsFitted && box.isConnected && box.clientWidth) {
      for (const node of ng.children) fitNodeLabels(node);
      labelsFitted = true;
    }
    const W = box.clientWidth || 800;
    room = Math.max(1, W - 48); // leave space for the controls
    // Start with readable labels. An explicit fit shows the entire graph
    // even on a phone, keeping the canvas height so the page stays put.
    fitScale = Math.min(1, room / L.width, maxH / L.height);
    const initial = Math.max(MIN_FIT, fitScale);
    scale = overview ? fitScale : initial;
    const H = Math.max(156, Math.min(maxH, L.height * initial + 24));
    svg.setAttribute('width', W); svg.setAttribute('height', H);
    const over = L.width * scale > room + 1;
    tx = over ? 4 : (room - L.width * scale) / 2; ty = Math.max(0, (H - L.height * scale) / 2);
    apply();
  };
  const zoomAt = (f, cx, cy) => {
    const ns = Math.max(Math.min(fitScale, 0.25), Math.min(2.5, scale * f));
    tx = cx - ((cx - tx) * ns) / scale; ty = cy - ((cy - ty) * ns) / scale; scale = ns; apply();
  };
  svg.addEventListener('wheel', (e) => {
    if (!e.ctrlKey && !e.metaKey) return; // plain scrolling still scrolls the page
    e.preventDefault();
    const r = svg.getBoundingClientRect();
    zoomAt(e.deltaY < 0 ? 1.12 : 1 / 1.12, e.clientX - r.left, e.clientY - r.top);
  }, { passive: false });
  let drag = null;
  svg.addEventListener('pointerdown', (e) => {
    if (e.target.closest('.node')) return;
    drag = { x: e.clientX, y: e.clientY, tx, ty }; svg.setPointerCapture(e.pointerId); svg.classList.add('panning');
  });
  svg.addEventListener('pointermove', (e) => { if (drag) { tx = drag.tx + e.clientX - drag.x; ty = drag.ty + e.clientY - drag.y; apply(); } });
  svg.addEventListener('lostpointercapture', () => { drag = null; svg.classList.remove('panning'); });
  const ctr = h('div', { class: 'dag-controls' },
    h('button', { class: 'icon-btn', title: 'Zoom in', 'aria-label': 'Zoom in', onclick: () => zoomAt(1.25, svg.clientWidth / 2, svg.clientHeight / 2) }, '+'),
    h('button', { class: 'icon-btn', title: 'Zoom out', 'aria-label': 'Zoom out', onclick: () => zoomAt(0.8, svg.clientWidth / 2, svg.clientHeight / 2) }, '−'),
    h('button', { class: 'icon-btn', title: 'Fit to view', 'aria-label': 'Fit to view', onclick: () => fit(true) }, '⤢'));
  box.append(svg, ctr);
  if (o.legend !== false) box.append(dagLegend(L.nodes, o.legendKinds));
  let lastW = 0;
  new ResizeObserver((en) => { const w = Math.round(en[0].contentRect.width); if (w && w !== lastW) { lastW = w; requestAnimationFrame(() => fit()); } }).observe(box);
  return box;
}

function dagLegend(nodes, legendKinds) {
  const states = new Set(nodes.map((node) => stateClass(node.status)));
  const kinds = legendKinds === false ? [] : [...new Set(nodes.map((node) => node.kind).filter((kind) => KIND_SHORT[kind]))];
  const labels = { ok: 'Completed', running: 'Running', recomputing: 'Recomputing', queued: 'Queued', waiting: 'Waiting', failed: 'Failed', idle: 'Idle', paused: 'Paused', canceled: 'Canceled', skipped: 'Skipped' };
  return h('div', { class: 'dag-legend' },
    Object.entries(labels).filter(([state]) => states.has(state)).map(([state, text]) =>
      h('span', { class: 'lg st-' + state }, h('i'), text)),
    kinds.length ? h('span', { class: 'lg-sep' }) : null,
    kinds.map((kind) => h('span', { class: 'lg kind kind-' + kind }, h('b', null, KIND_SHORT[kind]), KIND_LABEL[kind])));
}

// ---- node drawers ------------------------------------------------------------------------------

// A table name can be any width. Measure the font in the mounted SVG and
// reserve space only for badges sharing that line.
function fitNodeLabels(node) {
  const width = node.querySelector('.node-bg')?.width.baseVal.value;
  if (!width) return;
  const badges = Array.from(node.querySelectorAll('.nbadge'), (badge) => badge.transform.baseVal.getItem(0).matrix);
  for (const label of node.querySelectorAll('.node-title, .node-sub, .node-meta')) {
    const baseline = label.y.baseVal.getItem(0).value;
    const badge = badges.find((origin) => baseline >= origin.f && baseline <= origin.f + 17);
    const space = (badge?.e ?? width) - label.x.baseVal.getItem(0).value - 8;
    if (label.getComputedTextLength() <= space) continue;
    const chars = Array.from(label.textContent);
    let start = 0, end = chars.length;
    while (start + 1 < end) {
      const middle = Math.floor((start + end) / 2);
      label.textContent = chars.slice(0, middle).join('') + '…';
      if (label.getComputedTextLength() <= space) start = middle;
      else end = middle;
    }
    label.textContent = start ? chars.slice(0, start).join('') + '…' : '';
  }
}

function badge(g, x, y, text, cls, anchorEnd) {
  const w = text.length * 6.6 + 14;
  const bx = anchorEnd ? x - w : x;
  const b = s('g', { class: 'nbadge ' + cls, transform: `translate(${bx},${y})` });
  b.append(s('rect', { width: w, height: 17, rx: 5 }), s('text', { x: w / 2, y: 12, 'text-anchor': 'middle' }, text));
  g.append(b);
  return w;
}

export function drawTableNode(g, n, W, H) {
  const showLayer = n.layer && n.layer !== 'source';
  g.append(s('rect', { class: 'node-bg', width: W, height: H, rx: 8 }));
  g.append(s('rect', { class: 'node-strip', width: 4, height: H - 12, x: 0, y: 6, rx: 2 }));
  if (stateClass(n.status) === 'running' || stateClass(n.status) === 'recomputing') g.append(s('rect', { class: 'node-pulse', width: W, height: H, rx: 8 }));
  const ic = s('g', { class: 'node-icon', transform: 'translate(12,11)' });
  ic.append(s('rect', { width: 28, height: 20, rx: 4 }), s('text', { x: 14, y: 13.5, 'text-anchor': 'middle' }, KIND_SHORT[n.kind] || '•'));
  g.append(ic);
  g.append(s('text', { class: 'node-title', x: 48, y: 25 }, n.name));
  if (showLayer) badge(g, W - 10, 30, n.layer.toUpperCase(), 'layer layer-' + n.layer, true);
  let sub = KIND_LABEL[n.kind] || n.kind || '';
  if (n.kind === 'external') sub = '↗ from ' + (n.pipeline || 'another pipeline');
  if (n.kind === 'external' && n.direction === 'down') sub = '↘ read by ' + (n.pipeline || 'another pipeline');
  if (n.kind === 'source' && n.format) sub = `Source · ${n.format}`;
  g.append(s('text', { class: 'node-sub', x: 48, y: 43 }, trunc(sub, 30)));
  // bottom line: metrics and decision
  const parts = [];
  if (n.kind === 'source') parts.push(n.error ? 'read failed' : n.backlog == null ? 'backlog unknown' : n.backlog > 0 ? `${countUnit(n.backlog, n.backlog_unit)} waiting` : 'no backlog');
  else if (n.kind === 'external') { if (n.rows) parts.push(plural(n.rows, 'row')); }
  else {
    // an update's graph shows what that update changed; the pipeline graph shows live rows
    if (n.change) parts.push(n.change);
    else if (n.rows != null) parts.push(plural(n.rows, 'row'));
    if (n.duration_ms != null) parts.push(fmtDur(n.duration_ms));
  }
  g.append(s('text', { class: 'node-meta', x: 12, y: H - 11 }, parts.join('  ·  ')));
  const d = n.decision && n.decision.kind;
  if (d && !['new_data', 'none', 'unchanged', 'new_data_only'].includes(d)) badge(g, W - 10, H - 23, label(DECISION_LABEL, d), 'dec dec-' + d, true);
  else if (n.expectations && n.expectations.failed) badge(g, W - 10, H - 23, `${fmtNum(n.expectations.failed)} failed`, 'dec dec-breaking', true);
  else if (n.schema_changes && n.schema_changes.length) badge(g, W - 10, H - 23, 'schema +', 'dec dec-schema_grew', true);
}

export function drawPipelineNode(g, n, W, H) {
  g.append(s('rect', { class: 'node-bg', width: W, height: H, rx: 8 }));
  g.append(s('rect', { class: 'node-strip', width: 4, height: H - 12, x: 0, y: 6, rx: 2 }));
  if (stateClass(n.status) === 'running') g.append(s('rect', { class: 'node-pulse', width: W, height: H, rx: 8 }));
  g.append(s('text', { class: 'node-title', x: 14, y: 24 }, n.name));
  badge(g, W - 10, 11, label({}, n.status || 'idle').toUpperCase(), 'state st-' + stateClass(n.status), true);
  g.append(s('text', { class: 'node-sub', x: 14, y: 44 }, trunc(n.sub || '', 34)));
  g.append(s('text', { class: 'node-meta', x: 14, y: H - 11 }, trunc(n.meta || '', 36)));
}

export function nodeTipHTML(n) {
  const rows = [];
  const add = (k, v) => { if (v != null && v !== '') rows.push(`<div class="tt-kv"><span>${esc(k)}</span><b>${esc(v)}</b></div>`); };
  add('Kind', KIND_LABEL[n.kind] || n.kind);
  if (n.pipeline) add('Pipeline', n.pipeline);
  add('Layer', n.layer !== 'source' ? n.layer : null);
  add('Status', n.status);
  add('Rows', n.rows != null ? n.rows.toLocaleString('en-US') : null);
  add('Last update', n.rows_added != null || n.rows_removed != null ? `+${fmtNum(n.rows_added || 0)} −${fmtNum(n.rows_removed || 0)}` : n.rows_last != null ? n.rows_last.toLocaleString('en-US') + ' changed' : null);
  add('Duration', n.duration_ms != null ? fmtDur(n.duration_ms) : null);
  if (n.kind === 'source') add('Backlog', n.backlog == null ? 'unknown' : `${countUnit(n.backlog, n.backlog_unit)}${n.backlog_bytes ? ' · ' + fmtBytes(n.backlog_bytes) : ''}`);
  if (n.expectations) add('Expectations', `${fmtNum(n.expectations.passed)} passed · ${fmtNum(n.expectations.failed)} failed`);
  let extra = '';
  if (n.error) extra += `<div class="tt-note" style="color:var(--status-error-fg)">${esc(n.error)}</div>`;
  if (n.decision) extra += `<div class="tt-note"><b>${esc(label(DECISION_LABEL, n.decision.kind))}</b>${n.decision.reason ? ' — ' + esc(n.decision.reason) : ''}</div>`;
  for (const c of n.schema_changes || []) extra += `<div class="tt-note schema">Schema: ${esc(c)}</div>`;
  return `<div class="tt-title">${esc(n.name)}</div>${rows.join('')}${extra}`;
}
