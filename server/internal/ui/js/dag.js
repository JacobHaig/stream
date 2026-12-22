// Layered DAG layout (Sugiyama style) and an SVG renderer with pan and zoom.
//
// Steps: break cycles, longest-path layering (roots pulled next to their
// first consumer), dummy nodes on long edges, barycentre ordering sweeps
// that keep the ordering with the fewest crossings, then coordinate
// assignment by iterative neighbour averaging with order-preserving
// separation. Edges are cubic curves through their dummy points.
//
// Groups (o.groups, and node.group on each node) put nodes in frames: the
// groups on the "up" side take the left columns, "self" the middle and
// "down" the right. Nodes of one group stay together in a column, and the
// frames of two groups in one column keep a gap. A node may set its own
// width and height; the column width stays o.nodeW.

import { s, h, clear, esc, fmtNum, fmtDur, fmtBytes, KIND_LABEL, KIND_SHORT, DECISION_LABEL, label, stateClass, plural, countUnit, pipelineHref } from './util.js';
import { showTip, hideTip } from './charts.js';

const SIDE_RANK = { up: 0, self: 1, down: 2 };
// FRAME_PAD is the space between a frame and its nodes; FRAME_HEAD holds
// the frame's label above them; GROUP_GAP keeps two frames in one column apart.
export const FRAME_PAD = 12, FRAME_HEAD = 26;
const GROUP_GAP = FRAME_PAD + FRAME_HEAD + 14;

export function layout(nodes, edges, o = {}) {
  const W = o.nodeW || 216, H = o.nodeH || 72, GX = o.gapX || 104, GY = o.gapY || 22;
  const groupList = o.groups || [];
  const grouped = groupList.length > 0;
  const groupIndex = new Map(groupList.map((group, index) => [group.id, index]));
  const groupOf = nodes.map((node) => (grouped && groupIndex.has(node.group) ? groupIndex.get(node.group) : -1));
  const sideOf = groupOf.map((index) => (index < 0 ? SIDE_RANK.self : SIDE_RANK[groupList[index].side] ?? SIDE_RANK.self));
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
  // With groups, a node's column depends only on the nodes of its own
  // side; the sides are then put one after the other.
  for (const d of DE) {
    if (grouped && sideOf[d.a] !== sideOf[d.b]) continue;
    preds[d.b].push(d.a); succs[d.a].push(d.b);
  }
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
  if (grouped) {
    let offset = 0;
    for (const side of [SIDE_RANK.up, SIDE_RANK.self, SIDE_RANK.down]) {
      let low = Infinity, high = -Infinity;
      for (let i = 0; i < layer.length; i++) {
        if (sideOf[i] !== side) continue;
        low = Math.min(low, layer[i]); high = Math.max(high, layer[i]);
      }
      if (low === Infinity) continue;
      for (let i = 0; i < layer.length; i++) if (sideOf[i] === side) layer[i] += offset - low;
      offset += high - low + 1;
    }
    // an edge against the order of the sides is drawn as a back edge
    for (const edge of DE) {
      if (layer[edge.a] < layer[edge.b]) continue;
      [edge.a, edge.b] = [edge.b, edge.a];
      edge.rev = !edge.rev;
    }
  }
  const L = Math.max(0, ...layer) + 1;

  // 3. virtual graph with dummies
  const V = ids.map((id, i) => ({ id, i, layer: layer[i], dummy: false, h: nodes[i].height || H, w: nodes[i].width || W, group: groupOf[i] }));
  const vEdges = []; // [from v, to v]
  const chains = []; // per DE: list of v indices
  for (const d of DE) {
    const chain = [d.a];
    let prev = d.a;
    for (let l = layer[d.a] + 1; l < layer[d.b]; l++) {
      const v = V.length;
      V.push({ id: `__d${v}`, i: v, layer: l, dummy: true, h: 6, w: W, group: -1 });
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
  // groupKey orders whole groups within a column: the mean relative
  // position of the group's nodes. One key per group per sweep keeps the
  // order of two groups the same in every column they share.
  const groupKey = new Float64Array(groupList.length);
  const keyGroups = () => {
    const sums = new Float64Array(groupList.length), counts = new Uint32Array(groupList.length);
    for (const column of layers) {
      for (const vertex of column) {
        const group = V[vertex].group;
        if (group < 0) continue;
        sums[group] += pos[vertex] / column.length; counts[group]++;
      }
    }
    for (let group = 0; group < groupList.length; group++) groupKey[group] = counts[group] ? sums[group] / counts[group] : group;
  };
  const byGroup = (first, second) => {
    const firstGroup = V[first].group, secondGroup = V[second].group;
    if (firstGroup === secondGroup || firstGroup < 0 || secondGroup < 0) return 0;
    return groupKey[firstGroup] - groupKey[secondGroup] || firstGroup - secondGroup;
  };
  const setPos = (ls) => ls.forEach((l) => l.forEach((v, k) => { pos[v] = k; }));
  setPos(layers);
  if (grouped) {
    keyGroups();
    for (const column of layers) column.sort((first, second) => byGroup(first, second) || pos[first] - pos[second]);
    setPos(layers);
  }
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
    if (grouped) keyGroups();
    for (const l of range) {
      const nb = down ? vin : vout;
      const bc = new Map();
      for (const v of layers[l]) {
        const ns = nb[v];
        bc.set(v, ns.length ? ns.reduce((a, w) => a + pos[w], 0) / ns.length : pos[v]);
      }
      layers[l].sort(grouped ? (a, b) => byGroup(a, b) || bc.get(a) - bc.get(b) || pos[a] - pos[b] : (a, b) => bc.get(a) - bc.get(b) || pos[a] - pos[b]);
      layers[l].forEach((v, k) => { pos[v] = k; });
    }
    const c = crossings(layers);
    if (c < bestC) { bestC = c; best = layers.map((x) => x.slice()); }
  }
  layers = best;
  setPos(layers);

  // 5. coordinates: x by layer, y by neighbour averaging with separation
  const y = new Array(V.length);
  // a column that holds more than one group leaves room for the frames
  const mixed = layers.map((column) => grouped && new Set(column.map((vertex) => V[vertex].group)).size > 1);
  const sep = (a, b) => (V[a].h + V[b].h) / 2 + (V[a].dummy || V[b].dummy ? GY / 2 : GY)
    + (mixed[V[a].layer] && V[a].group !== V[b].group ? GROUP_GAP : 0);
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
  if (grouped) { minY -= FRAME_HEAD; maxY += FRAME_PAD; }
  const PAD = grouped ? Math.max(o.pad ?? 16, FRAME_PAD + 4) : o.pad ?? 16;
  const xOf = (l) => PAD + l * (W + GX);
  const outNodes = nodes.map((n, i) => ({ ...n, x: xOf(layer[i]), y: y[i] - minY + PAD - V[i].h / 2, w: V[i].w, h: V[i].h, rank: layer[i] }));
  const outEdges = DE.map((d, k) => {
    let chain = chains[k].map((v) => ({ x: xOf(V[v].layer), y: y[v] - minY + PAD, dummy: V[v].dummy, w: V[v].w }));
    if (d.rev) chain = chain.reverse();
    const pts = chain.map((p, j) => ({
      x: p.dummy ? p.x + W / 2 : j === 0 ? p.x + p.w : j === chain.length - 1 ? p.x : p.x + W / 2,
      y: p.y,
    }));
    return { ...d.e, points: pts, back: !!d.rev };
  });
  const frames = [];
  groupList.forEach((group, index) => {
    let left = Infinity, top = Infinity, right = -Infinity, bottom = -Infinity;
    outNodes.forEach((node, nodeIndex) => {
      if (groupOf[nodeIndex] !== index) return;
      left = Math.min(left, node.x); top = Math.min(top, node.y);
      right = Math.max(right, node.x + node.w); bottom = Math.max(bottom, node.y + node.h);
    });
    if (left === Infinity) return;
    frames.push({ ...group, x: left - FRAME_PAD, y: top - FRAME_HEAD, w: right - left + FRAME_PAD * 2, h: bottom - top + FRAME_HEAD + FRAME_PAD });
  });
  return { nodes: outNodes, edges: outEdges, frames, width: xOf(L - 1) + W + PAD, height: maxY - minY + PAD * 2, crossings: bestC };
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

// ---- pipeline frames -------------------------------------------------------------------------

// framePipelines puts the graph of one pipeline's tables into frames:
// this pipeline in the middle, each upstream pipeline's tables on the left,
// and on the right one chip per pipeline that reads its tables. A
// downstream "external" node becomes the chip of its pipeline, so another
// pipeline never looks like a table. links are the cross-pipeline links
// from GET /api/pipelines; selfHref links this pipeline's frame.
export function framePipelines(pipeline, graph, { links = [], selfHref = null } = {}) {
  const groups = [{ id: 'self', side: 'self', label: pipeline, href: selfHref, ariaLabel: `Pipeline ${pipeline}` }];
  const upstream = new Map(), readers = new Map(), renamed = new Map();
  const nodes = [];
  const reader = (name) => {
    if (!readers.has(name)) {
      const chip = { id: 'reader:' + name, name, kind: 'pipeline', status: 'idle', href: pipelineHref(name), group: 'readers', reads: [] };
      readers.set(name, chip);
      nodes.push(chip);
    }
    return readers.get(name);
  };
  const reads = (chip, table) => { if (table && !chip.reads.includes(table)) chip.reads.push(table); };
  for (const node of graph.nodes) {
    if (node.kind === 'external' && node.direction === 'down') {
      const chip = reader(node.pipeline || 'another pipeline');
      reads(chip, node.name);
      renamed.set(node.id, chip.id);
    } else if (node.kind === 'pipeline') {
      if (!readers.has(node.name)) { readers.set(node.name, { reads: [], ...node, group: 'readers' }); nodes.push(readers.get(node.name)); }
    } else if (node.kind === 'external') {
      const owner = node.pipeline || 'another pipeline';
      const id = 'up:' + owner;
      if (!upstream.has(owner)) upstream.set(owner, { id, side: 'up', label: owner, href: node.pipeline ? pipelineHref(node.pipeline) : null, ariaLabel: `Pipeline ${owner}` });
      nodes.push({ ...node, group: id, framed: true });
    } else {
      nodes.push({ ...node, group: 'self' });
    }
  }
  const edges = [];
  const byEnds = new Map();
  const addEdge = (edge) => {
    const key = edge.from + '\u0000' + edge.to;
    const seen = byEnds.get(key);
    if (!seen) { const copy = { ...edge }; byEnds.set(key, copy); edges.push(copy); return; }
    if (edge.rows != null) seen.rows = (seen.rows || 0) + edge.rows;
  };
  for (const edge of graph.edges) addEdge({ ...edge, to: renamed.get(edge.to) ?? edge.to, cross: edge.cross || renamed.has(edge.to) });
  for (const link of links) {
    if (link.from.pipeline !== pipeline || link.to.pipeline === pipeline) continue;
    const chip = reader(link.to.pipeline);
    reads(chip, link.from.table);
    addEdge({ from: link.from.table, to: chip.id, rows: link.rows, cross: true });
  }
  for (const chip of readers.values()) chip.sub = chip.reads.length ? 'reads ' + chip.reads.join(', ') : '';
  groups.push(...upstream.values());
  if (readers.size) groups.push({ id: 'readers', side: 'down', label: 'Read by' });
  return { nodes, edges, groups };
}

// ---- renderer --------------------------------------------------------------------------------

// renderDAG(graph, {style, drawNode, onNodeClick, nodeTip, nodeLabel, selected, nodeW, nodeH,
// edgeLabel, maxHeight, empty, legend, recorded, pipeline})
// returns an element with the graph and zoom controls.
//
// graph is {nodes, edges, groups}. style is 'tables' (the default: the
// tables of one pipeline, flat cards, thin edges labelled with rows) or
// 'pipelines' (a graph of pipelines, stacked cards, thick edges). The two
// look different on purpose, so a pipeline never looks like a table.
// groups put nodes in labelled frames (see layout); pipeline names the
// pipeline the graph belongs to, for the nodes' accessible names.
const MIN_FIT = 0.78;

const STYLES = {
  tables: { drawNode: drawTableNode, nodeW: 220, nodeH: 64 },
  pipelines: { drawNode: drawPipelineNode, nodeW: 260, nodeH: 88, gapX: 170 },
};

// The pipeline level icon: the same glyph as the Pipelines navigation item.
const PIPELINE_GLYPH = 'M1.5 6h4v4h-4zM10.5 1.5h4v4h-4zM10.5 10.5h4v4h-4zM5.5 8H8M10.5 3.5H8v9h2.5';
function pipelineIcon(x, y, size = 14) {
  return s('g', { class: 'level-glyph', transform: `translate(${x},${y}) scale(${size / 16})`, 'aria-hidden': 'true' },
    s('path', { d: PIPELINE_GLYPH }));
}

// A pipeline that reads this pipeline's tables is a chip, not a table.
const CHIP_H = 36;
const chipWidth = (name, columnWidth) => Math.min(columnWidth, Math.max(120, 52 + String(name).length * 7.4));

export function renderDAG(graph, o = {}) {
  const style = o.style === 'pipelines' ? 'pipelines' : 'tables';
  const preset = STYLES[style];
  const box = h('div', { class: ['dag', 'dag-' + style, o.recorded && 'dag-recorded'] });
  box.dataset.style = style;
  if (!graph.nodes.length) { box.append(h('div', { class: 'empty-state small' }, o.empty || 'No tables yet')); return box; }
  const nodeWidth = o.nodeW || preset.nodeW;
  const sized = style === 'tables'
    ? graph.nodes.map((node) => (node.kind === 'pipeline' ? { ...node, width: chipWidth(node.name, nodeWidth), height: CHIP_H } : node))
    : graph.nodes;
  const L = layout(sized, graph.edges, { nodeW: nodeWidth, nodeH: o.nodeH || preset.nodeH, gapX: o.gapX || preset.gapX, gapY: o.gapY, groups: graph.groups });
  const svg = s('svg', { class: 'dag-svg', role: 'group', 'aria-label': o.ariaLabel || 'Dependency graph' });
  const defs = s('defs');
  for (const k of ['default', 'active', 'failed', 'cross']) {
    defs.append(s('marker', { id: `arrow-${k}`, viewBox: '0 0 10 10', refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: 'auto-start-reverse' },
      s('path', { d: 'M0,1 L9,5 L0,9 z', class: `arrow arrow-${k}` })));
  }
  svg.append(defs);
  const vp = s('g', { class: 'viewport' });
  svg.append(vp);
  const frameLayer = s('g', { class: 'frames' });
  const eg = s('g', { class: 'edges' }), lg = s('g', { class: 'edge-labels' }), ng = s('g', { class: 'nodes' });
  vp.append(frameLayer, eg, ng, lg);
  const byId = new Map(L.nodes.map((n) => [n.id, n]));
  // edge labels keep clear of node boxes, frame labels and each other
  const CLEAR = 6;
  const taken = L.nodes.map((n) => ({ x0: n.x - CLEAR, y0: n.y - CLEAR, x1: n.x + n.w + CLEAR, y1: n.y + n.h + CLEAR }));
  for (const frame of L.frames) taken.push({ x0: frame.x, y0: frame.y, x1: frame.x + frameLabelWidth(frame), y1: frame.y + FRAME_HEAD });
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

  for (const frame of L.frames) frameLayer.append(drawFrame(frame));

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
  const draw = o.drawNode || preset.drawNode;
  const nameOf = o.nodeLabel || ((node) => (style === 'pipelines' ? pipelineNodeLabel(node) : tableNodeLabel(node, o.pipeline)));
  for (const n of L.nodes) {
    const g = s('g', { class: ['node', 'st-' + stateClass(n.status), n.kind && 'kind-' + n.kind, o.selected === n.id && 'selected', (o.onNodeClick || n.href) && 'clickable'], transform: `translate(${n.x},${n.y})`, tabindex: 0 });
    g.dataset.id = n.id;
    g.setAttribute('role', o.onNodeClick ? 'button' : n.href ? 'link' : 'group');
    g.setAttribute('aria-label', nameOf(n));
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
      for (const node of ng.children) fitNodeLabels(node, byId.get(node.dataset.id).w);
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
    tx = over ? 4 : (room - L.width * scale) / 2;
    ty = Math.max(0, (H - L.height * scale) / 2);
    // A narrow lineage view should open on the table the reader came for.
    const selected = byId.get(o.selected);
    if (!overview && selected) {
      if (over) tx = room / 2 - (selected.x + selected.w / 2) * scale;
      if (L.height * scale > H) ty = H / 2 - (selected.y + selected.h / 2) * scale;
    }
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
    if (e.target.closest('.node, .frame-link')) return;
    drag = { x: e.clientX, y: e.clientY, tx, ty }; svg.setPointerCapture(e.pointerId); svg.classList.add('panning');
  });
  svg.addEventListener('pointermove', (e) => { if (drag) { tx = drag.tx + e.clientX - drag.x; ty = drag.ty + e.clientY - drag.y; apply(); } });
  svg.addEventListener('lostpointercapture', () => { drag = null; svg.classList.remove('panning'); });
  const ctr = h('div', { class: 'dag-controls' },
    h('button', { class: 'icon-btn', title: 'Zoom in', 'aria-label': 'Zoom in', onclick: () => zoomAt(1.25, svg.clientWidth / 2, svg.clientHeight / 2) }, '+'),
    h('button', { class: 'icon-btn', title: 'Zoom out', 'aria-label': 'Zoom out', onclick: () => zoomAt(0.8, svg.clientWidth / 2, svg.clientHeight / 2) }, '−'),
    h('button', { class: 'icon-btn', title: 'Fit to view', 'aria-label': 'Fit to view', onclick: () => fit(true) }, '⤢'));
  box.append(svg, ctr);
  if (o.legend !== false) box.append(style === 'pipelines' ? pipelineLegend(L.nodes) : tableLegend(L.nodes, L.frames));
  let lastW = 0;
  new ResizeObserver((en) => { const w = Math.round(en[0].contentRect.width); if (w && w !== lastW) { lastW = w; requestAnimationFrame(() => fit()); } }).observe(box);
  return box;
}

// ---- frames ----------------------------------------------------------------------------------

const frameLabelWidth = (frame) => 34 + String(frame.label ?? '').length * 7.2;

// drawFrame draws a group's frame: solid for this pipeline, dashed for
// another one. The label names the pipeline and links to it.
function drawFrame(frame) {
  const group = s('g', { class: ['frame', 'frame-' + frame.side], transform: `translate(${frame.x},${frame.y})` });
  group.dataset.group = frame.id;
  group.append(s('rect', { class: 'frame-bg', width: frame.w, height: frame.h, rx: 10 }));
  const caption = s('g', { class: ['frame-label', frame.href && 'frame-link'], transform: 'translate(10,6)' });
  caption.append(pipelineIcon(0, 0), s('text', { x: 20, y: 11.5 }, frame.label ?? ''));
  if (frame.href) {
    caption.setAttribute('tabindex', 0);
    caption.setAttribute('role', 'link');
    caption.setAttribute('aria-label', frame.ariaLabel || `Pipeline ${frame.label}`);
    const open = () => { location.hash = frame.href; };
    caption.addEventListener('click', open);
    caption.addEventListener('keydown', (event) => { if (event.key === 'Enter') { event.preventDefault(); open(); } });
  } else {
    caption.setAttribute('aria-hidden', 'true');
  }
  group.append(caption);
  return group;
}

// ---- legends ---------------------------------------------------------------------------------

const STATE_LABELS = { ok: 'Completed', running: 'Running', recomputing: 'Recomputing', queued: 'Queued', waiting: 'Waiting', failed: 'Failed', idle: 'Idle', paused: 'Paused', canceled: 'Canceled', skipped: 'Skipped' };

function stateItems(nodes) {
  const states = new Set(nodes.map((node) => stateClass(node.status)));
  return Object.entries(STATE_LABELS).filter(([state]) => states.has(state)).map(([state, text]) =>
    h('span', { class: 'lg st-' + state }, h('i'), text));
}

function kindItems(kinds) {
  return kinds.map((kind) => h('span', { class: 'lg kind kind-' + kind }, h('b', null, KIND_SHORT[kind]), KIND_LABEL[kind]));
}

// legendShape is a small picture of a node shape for the legend.
function legendShape(shape) {
  const picture = s('svg', { class: 'lg-shape lg-shape-' + shape, width: 22, height: 16, viewBox: '0 0 22 16', 'aria-hidden': 'true' });
  if (shape === 'pipeline') {
    picture.append(s('rect', { class: 'lg-stack', x: 5, y: 1, width: 15, height: 10, rx: 3 }),
      s('rect', { class: 'lg-stack', x: 3, y: 3, width: 15, height: 10, rx: 3 }),
      s('rect', { class: 'lg-card', x: 1, y: 5, width: 15, height: 10, rx: 3 }));
  } else if (shape === 'source') {
    picture.append(s('path', { class: 'lg-card', d: 'M1,2 H20 V14 H1 L5,8 Z' }));
  } else if (shape === 'other') {
    picture.append(s('rect', { class: 'lg-frame', x: 1, y: 1, width: 20, height: 14, rx: 3 }));
  } else if (shape === 'reader') {
    picture.append(s('rect', { class: 'lg-card', x: 1, y: 3, width: 20, height: 10, rx: 5 }));
  }
  return picture;
}

function separated(...parts) {
  const nonEmpty = parts.filter((part) => part.length);
  return nonEmpty.flatMap((part, index) => (index ? [h('span', { class: 'lg-sep' }), ...part] : part));
}

// pipelineLegend explains the pipeline style: the stacked card is a
// pipeline, and the kind chips inside count its tables.
function pipelineLegend(nodes) {
  const kinds = new Set();
  for (const node of nodes) for (const kind of Object.keys(node.table_kinds || {})) if (KIND_SHORT[kind]) kinds.add(kind);
  return h('div', { class: 'dag-legend' }, separated(
    [h('span', { class: 'lg lg-level' }, legendShape('pipeline'), 'Pipeline')],
    stateItems(nodes),
    kindItems(Object.keys(KIND_SHORT).filter((kind) => kinds.has(kind)))));
}

// tableLegend explains the table style: the kinds, a source, a frame of
// another pipeline and a reading pipeline, when the graph has them.
function tableLegend(nodes, frames) {
  const kinds = [...new Set(nodes.map((node) => node.kind).filter((kind) => KIND_SHORT[kind] && kind !== 'source'))];
  const shapes = [];
  if (nodes.some((node) => node.kind === 'source')) shapes.push(h('span', { class: 'lg lg-level' }, legendShape('source'), 'Source'));
  if (frames.some((frame) => frame.side !== 'self')) shapes.push(h('span', { class: 'lg lg-level' }, legendShape('other'), 'Other pipeline'));
  if (nodes.some((node) => node.kind === 'pipeline')) shapes.push(h('span', { class: 'lg lg-level' }, legendShape('reader'), 'Reading pipeline'));
  return h('div', { class: 'dag-legend' }, separated(kindItems(kinds), shapes, stateItems(nodes)));
}

// ---- accessible names ------------------------------------------------------------------------

// spoken turns the dots between the parts of a line into commas.
const spoken = (text) => String(text ?? '').replace(/\s+·\s+/g, ', ');

function pipelineNodeLabel(node) {
  return [`Pipeline ${node.name}`, node.status, spoken(node.sub), spoken(node.meta)].filter(Boolean).join(', ');
}

function tableNodeLabel(node, pipeline) {
  if (node.kind === 'pipeline') return [`Pipeline ${node.name}`, node.sub].filter(Boolean).join(', ');
  const kind = KIND_LABEL[node.kind] || 'Table';
  const owner = node.pipeline || pipeline;
  const where = node.kind === 'source' ? null : owner ? `in pipeline ${owner}` : null;
  return [`${kind} ${node.name}`, where, node.status, spoken(nodeMeta(node))].filter(Boolean).join(', ');
}

// ---- node drawers ------------------------------------------------------------------------------

// A table name can be any width. Measure the font in the mounted SVG and
// reserve space only for badges sharing that line.
function fitNodeLabels(node, nodeWidth) {
  const width = Number(node.dataset.textWidth) || nodeWidth;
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

// nodeMeta is a table node's bottom line: what it holds or what changed.
function nodeMeta(node) {
  const parts = [];
  if (node.kind === 'source') {
    if (node.format) parts.push(node.format);
    parts.push(node.error ? 'read failed' : node.backlog == null ? 'backlog unknown' : node.backlog > 0 ? `${countUnit(node.backlog, node.backlog_unit)} waiting` : 'no backlog');
  } else if (node.kind === 'external') {
    if (node.pipeline && !node.framed) parts.push('from ' + node.pipeline);
    if (node.rows) parts.push(plural(node.rows, 'row'));
    else if (node.framed) parts.push('upstream table');
  } else {
    // an update's graph shows what that update changed; the pipeline graph shows live rows
    if (node.change) parts.push(node.change);
    else if (node.rows != null) parts.push(plural(node.rows, 'row'));
    if (node.duration_ms != null) parts.push(fmtDur(node.duration_ms));
  }
  return parts.join('  ·  ');
}

// The notched tray of a source: its left edge is cut in, like an inlet.
function sourcePath(width, height) {
  const middle = height / 2, notch = 9, radius = 4;
  return `M${radius},0 H${width - radius} Q${width},0 ${width},${radius} V${height - radius} Q${width},${height} ${width - radius},${height}`
    + ` H${radius} Q0,${height} 0,${height - radius} V${middle + notch} L${notch},${middle} L0,${middle - notch} V${radius} Q0,0 ${radius},0 Z`;
}

// drawTableNode draws one node of the table style: a flat card with the
// kind chip, the name and the layer on top, and what it holds below. A
// source is a notched tray and a reading pipeline is a chip.
export function drawTableNode(g, n, W, H) {
  if (n.kind === 'pipeline') return drawPipelineChip(g, n, W, H);
  const source = n.kind === 'source';
  const showLayer = n.layer && n.layer !== 'source';
  if (source) g.append(s('path', { class: 'node-bg', d: sourcePath(W, H) }));
  else g.append(s('rect', { class: 'node-bg', width: W, height: H, rx: 4 }));
  if (!source) g.append(s('rect', { class: 'node-strip', width: 4, height: H - 12, x: 0, y: 6, rx: 2 }));
  if (stateClass(n.status) === 'running' || stateClass(n.status) === 'recomputing') g.append(source ? s('path', { class: 'node-pulse', d: sourcePath(W, H) }) : s('rect', { class: 'node-pulse', width: W, height: H, rx: 4 }));
  const left = source ? 16 : 12;
  const short = KIND_SHORT[n.kind] || 'TBL';
  const chipWide = short.length > 3 ? 36 : 30;
  const ic = s('g', { class: 'node-icon', transform: `translate(${left},10)` });
  ic.append(s('rect', { width: chipWide, height: 18, rx: 3 }), s('text', { x: chipWide / 2, y: 12.5, 'text-anchor': 'middle' }, short));
  g.append(ic);
  g.append(s('text', { class: 'node-title', x: left + chipWide + 8, y: 24 }, n.name));
  if (showLayer) badge(g, W - 8, 10, n.layer.toUpperCase(), 'layer layer-' + n.layer, true);
  g.append(s('text', { class: 'node-meta', x: left, y: H - 13 }, nodeMeta(n)));
  const d = n.decision && n.decision.kind;
  if (d && !['new_data', 'none', 'unchanged', 'new_data_only'].includes(d)) badge(g, W - 8, H - 26, label(DECISION_LABEL, d), 'dec dec-' + d, true);
  else if (n.expectations && n.expectations.failed) badge(g, W - 8, H - 26, `${fmtNum(n.expectations.failed)} failed`, 'dec dec-breaking', true);
  else if (n.schema_changes && n.schema_changes.length) badge(g, W - 8, H - 26, 'schema +', 'dec dec-schema_grew', true);
}

// drawPipelineChip draws a pipeline that reads this pipeline's tables.
function drawPipelineChip(g, n, W, H) {
  g.append(s('rect', { class: 'node-bg chip-bg', width: W, height: H, rx: H / 2 }));
  g.append(pipelineIcon(12, (H - 14) / 2));
  g.append(s('text', { class: 'node-title', x: 32, y: H / 2 + 4.5 }, n.name));
}

// drawPipelineNode draws one node of the pipeline style: a stacked card
// (two outlines behind it say "this holds tables"), with the pipeline icon,
// the name and the state on top, the last update, and a row that counts
// its tables by kind.
const STACK = 4;
export function drawPipelineNode(g, n, W, H) {
  const cardW = W - STACK * 2, cardH = H - STACK * 2, top = STACK * 2;
  g.dataset.textWidth = cardW;
  g.append(s('rect', { class: 'node-stack', x: STACK * 2, y: 0, width: cardW, height: cardH, rx: 12 }),
    s('rect', { class: 'node-stack', x: STACK, y: STACK, width: cardW, height: cardH, rx: 12 }));
  const card = s('g', { transform: `translate(0,${top})` });
  card.append(s('rect', { class: 'node-bg', width: cardW, height: cardH, rx: 12 }));
  card.append(s('rect', { class: 'node-strip', width: 4, height: cardH - 16, x: 0, y: 8, rx: 2 }));
  if (stateClass(n.status) === 'running') card.append(s('rect', { class: 'node-pulse', width: cardW, height: cardH, rx: 12 }));
  card.append(pipelineIcon(14, 11, 15));
  card.append(s('text', { class: 'node-title', x: 36, y: 23 }, n.name));
  badge(card, cardW - 10, 10, label({}, n.status || 'idle').toUpperCase(), 'state st-' + stateClass(n.status), true);
  card.append(s('text', { class: 'node-meta', x: 14, y: 44 }, n.meta || ''));
  // the kind row: one chip per kind, then the trigger
  let cursor = 14;
  const kinds = Object.keys(KIND_SHORT).filter((kind) => n.table_kinds?.[kind]);
  for (const kind of kinds) {
    const text = `${n.table_kinds[kind]} ${KIND_SHORT[kind]}`;
    const chipW = text.length * 6.2 + 10;
    const chip = s('g', { class: 'kind-count kind-' + kind, transform: `translate(${cursor},${cardH - 25})` });
    chip.append(s('rect', { width: chipW, height: 16, rx: 3 }), s('text', { x: chipW / 2, y: 11.5, 'text-anchor': 'middle' }, text));
    card.append(chip);
    cursor += chipW + 5;
  }
  const rest = kinds.length ? n.trigger || '' : n.sub || '';
  card.append(s('text', { class: 'node-sub', x: cursor + (kinds.length ? 3 : 0), y: cardH - 13 }, rest));
  g.append(card);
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
  if (n.kind === 'pipeline' && n.reads) add('Reads', n.reads.join(', '));
  let extra = '';
  if (n.error) extra += `<div class="tt-note" style="color:var(--status-error-fg)">${esc(n.error)}</div>`;
  if (n.decision) extra += `<div class="tt-note"><b>${esc(label(DECISION_LABEL, n.decision.kind))}</b>${n.decision.reason ? ' — ' + esc(n.decision.reason) : ''}</div>`;
  for (const c of n.schema_changes || []) extra += `<div class="tt-note schema">Schema: ${esc(c)}</div>`;
  return `<div class="tt-title">${esc(n.name)}</div>${rows.join('')}${extra}`;
}
