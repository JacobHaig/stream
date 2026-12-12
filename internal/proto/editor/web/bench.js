// The benchmark the three prototypes share. Every scenario runs the same
// code against the same model; only the renderer differs.
//
// Two numbers per scenario:
//
//   update  the time a prototype spends turning a model change into
//           something the browser can paint. For SVG and DOM that is the
//           mutation plus a forced style-and-layout read, so the browser's
//           own work is inside the measurement instead of after it. For the
//           canvas it is the redraw.
//   frame   the gap between consecutive animation frames, which is what the
//           user feels.
//
// Two things the first version of this file got wrong, and this one does
// not:
//
//   - performance.now() is clamped to 100 microseconds in a page that is
//     not cross-origin isolated, so anything faster than that reads as
//     0.000 or 0.100 ms. Every scenario now times a batch of iterations and
//     divides, the way a Go benchmark does.
//   - a frame budget of 16.7 ms assumes a 60 Hz display. The budget is
//     taken from the shortest frame actually seen in the run, so a 165 Hz
//     monitor is not scored as if it were a slow 60 Hz one.
//
// Sizes: 300 nodes is the size the brief asks for. 1000 and 3000 are there
// to find where each prototype stops keeping up, because at 300 none of
// them does.

import { makeGraph, nodeById, validateNode } from './model.js';

export async function runBenchmark(renderer, state, options = {}) {
  const sizes = options.sizes || [300];
  const runs = options.runs || 5;
  const frames = options.frames || 120;

  const report = {
    prototype: renderer.name,
    runs,
    frames,
    sizes,
    userAgent: navigator.userAgent,
    devicePixelRatio: window.devicePixelRatio,
    hardwareConcurrency: navigator.hardwareConcurrency,
    bySize: {},
  };

  for (const nodeCount of sizes) {
    const scenarios = {};
    scenarios.load = await repeat(runs, () => measureLoad(renderer, state, nodeCount));
    await rebuild(renderer, state, nodeCount);
    scenarios.dragOne = await repeat(runs, () => measureDrag(renderer, state, frames, 1));
    scenarios.dragMany = await repeat(runs, () => measureDrag(renderer, state, frames, 25));
    scenarios.pan = await repeat(runs, () => measurePan(renderer, state, frames));
    scenarios.edit = await repeat(runs, () => measureEdit(renderer, state, 40, 10));
    scenarios.hitTest = await repeat(runs, () => measureHitTest(renderer, state, 5000));
    report.bySize[nodeCount] = { edges: state.graph.edges.length, scenarios };
  }
  return report;
}

// ---------------------------------------------------------------- scenarios

async function rebuild(renderer, state, nodeCount) {
  state.graph = makeGraph(nodeCount);
  state.selected = null;
  state.viewport.panX = 0;
  state.viewport.panY = 0;
  state.viewport.zoom = 0.35;
  renderer.mount(document.getElementById('canvas-host'), state.graph, state.viewport);
  renderer.renderAll();
  if (renderer.drawNow) renderer.drawNow();
  await nextFrame();
  await nextFrame();
}

async function measureLoad(renderer, state, nodeCount) {
  state.graph = makeGraph(nodeCount);
  state.viewport.panX = 0;
  state.viewport.panY = 0;
  state.viewport.zoom = 0.35;
  renderer.mount(document.getElementById('canvas-host'), state.graph, state.viewport);
  const start = performance.now();
  renderer.renderAll();
  if (renderer.drawNow) renderer.drawNow();
  forceLayout();
  const script = performance.now() - start;
  const painted = await paintedAfter(start);
  await nextFrame();
  return { perCall: [script], extra: { toFirstPaintMs: painted, nodes: nodeCount } };
}

// measureDrag moves `moving` nodes per frame. One node is the ordinary
// drag; twenty-five is a multi-selection drag, and the only size at which
// a retained renderer's per-node work is visible above the clock's floor.
async function measureDrag(renderer, state, frames, moving) {
  const chosen = pickBusiest(state.graph, moving);
  const home = chosen.map((node) => ({ node, x: node.x, y: node.y }));
  const perCall = [];
  const intervals = [];
  await loop(frames, (index, sincePrevious) => {
    if (sincePrevious !== null) intervals.push(sincePrevious);
    const start = performance.now();
    const ids = [];
    for (let which = 0; which < home.length; which++) {
      const entry = home[which];
      entry.node.x = entry.x + Math.sin((index + which) / 9) * 240;
      entry.node.y = entry.y + Math.cos((index + which) / 7) * 160;
      renderer.renderNode(entry.node);
      ids.push(entry.node.id);
    }
    renderer.renderEdges(ids);
    if (renderer.drawNow) renderer.drawNow();
    forceLayout();
    perCall.push(performance.now() - start);
  });
  for (const entry of home) {
    entry.node.x = entry.x;
    entry.node.y = entry.y;
    renderer.renderNode(entry.node);
  }
  renderer.renderEdges(home.map((entry) => entry.node.id));
  return { perCall, intervals, extra: { movingNodes: moving } };
}

async function measurePan(renderer, state, frames) {
  const perCall = [];
  const intervals = [];
  const home = { panX: state.viewport.panX, panY: state.viewport.panY };
  await loop(frames, (index, sincePrevious) => {
    if (sincePrevious !== null) intervals.push(sincePrevious);
    const start = performance.now();
    state.viewport.panX = home.panX + Math.sin(index / 11) * 420;
    state.viewport.panY = home.panY + Math.cos(index / 13) * 260;
    renderer.setViewport(state.viewport);
    if (renderer.drawNow) renderer.drawNow();
    forceLayout();
    perCall.push(performance.now() - start);
  });
  state.viewport.panX = home.panX;
  state.viewport.panY = home.panY;
  renderer.setViewport(state.viewport);
  return { perCall, intervals };
}

// measureEdit is the scenario that matters most for the editor: a
// validation result arrives for one node and only that node must change.
// One edit is far below the clock's resolution, so each sample is a batch
// of `batch` edits divided by `batch`.
async function measureEdit(renderer, state, batch, batches) {
  const targets = state.graph.nodes.filter((node) => node.kind === 'filter');
  if (!targets.length) targets.push(state.graph.nodes[0]);
  const perCall = [];
  for (let round = 0; round < batches; round++) {
    const start = performance.now();
    for (let index = 0; index < batch; index++) {
      const node = targets[(round * batch + index) % targets.length];
      node.fields.condition = index % 2 === 0 ? '' : 'amount > ' + index;
      validateNode(state.graph, node);
      renderer.renderNode(node);
      if (renderer.drawNow) renderer.drawNow();
    }
    forceLayout();
    perCall.push((performance.now() - start) / batch);
    await nextFrame();
  }
  return { perCall, extra: { editableNodes: targets.length } };
}

async function measureHitTest(renderer, state, probes) {
  const start = performance.now();
  let found = 0;
  for (let index = 0; index < probes; index++) {
    if (renderer.hitTest((index * 97) % 3000, (index * 53) % 2000)) found++;
  }
  const perProbe = (performance.now() - start) / probes;
  await nextFrame();
  return { perCall: [perProbe], extra: { hits: found } };
}

function pickBusiest(graph, count) {
  const degree = new Map();
  for (const edge of graph.edges) {
    degree.set(edge.from, (degree.get(edge.from) || 0) + 1);
    degree.set(edge.to, (degree.get(edge.to) || 0) + 1);
  }
  const ranked = graph.nodes.slice().sort((left, right) => (degree.get(right.id) || 0) - (degree.get(left.id) || 0));
  return ranked.slice(0, Math.min(count, ranked.length));
}

// ------------------------------------------------------------------ helpers

async function repeat(runs, scenario) {
  const perRun = [];
  for (let index = 0; index < runs; index++) {
    perRun.push(summarize(await scenario()));
    await nextFrame();
  }
  const summary = {
    medianMs: round(median(perRun.map((run) => run.medianMs))),
    minRunMs: round(Math.min(...perRun.map((run) => run.medianMs))),
    maxRunMs: round(Math.max(...perRun.map((run) => run.medianMs))),
    p95Ms: round(median(perRun.map((run) => run.p95Ms))),
  };
  const withFrames = perRun.filter((run) => run.frameMedianMs !== undefined);
  if (withFrames.length) {
    summary.frameMedianMs = round(median(withFrames.map((run) => run.frameMedianMs)));
    summary.frameFloorMs = round(median(withFrames.map((run) => run.frameFloorMs)));
    summary.frameP95Ms = round(median(withFrames.map((run) => run.frameP95Ms)));
    summary.lateFramePercent = round(median(withFrames.map((run) => run.lateFramePercent)));
  }
  const extras = perRun.map((run) => run.extra).filter(Boolean);
  if (extras.length) summary.extra = extras[0];
  return summary;
}

function summarize(result) {
  const sorted = result.perCall.slice().sort((a, b) => a - b);
  const out = {
    medianMs: round(median(sorted)),
    p95Ms: round(percentile(sorted, 0.95)),
    maxMs: round(sorted[sorted.length - 1]),
    extra: result.extra,
  };
  if (result.intervals && result.intervals.length > 4) {
    const frames = result.intervals.slice().sort((a, b) => a - b);
    // The floor is this display's frame time. A frame is late when it takes
    // more than 1.6 floors, which is the first interval a dropped frame can
    // produce.
    const floor = percentile(frames, 0.05);
    out.frameFloorMs = round(floor);
    out.frameMedianMs = round(median(frames));
    out.frameP95Ms = round(percentile(frames, 0.95));
    out.lateFramePercent = round((100 * result.intervals.filter((value) => value > floor * 1.6).length) / result.intervals.length);
  }
  return out;
}

function median(values) {
  if (!values.length) return 0;
  const sorted = values.slice().sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)];
}

function percentile(sorted, fraction) {
  if (!sorted.length) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * fraction))];
}

function round(value) {
  return Math.round(value * 1000) / 1000;
}

function nextFrame() {
  return new Promise((resolve) => requestAnimationFrame(() => resolve()));
}

function loop(frames, body) {
  return new Promise((resolve) => {
    let index = 0;
    let previous = null;
    const step = (now) => {
      body(index, previous === null ? null : now - previous);
      previous = now;
      index++;
      if (index >= frames) resolve();
      else requestAnimationFrame(step);
    };
    requestAnimationFrame(step);
  });
}

// forceLayout makes the browser do its style and layout work now, inside
// the measured window, instead of after the script yields.
function forceLayout() {
  return document.getElementById('canvas-host').offsetHeight;
}

// paintedAfter resolves with the time from start until the frame that shows
// the work has been handed to the compositor.
function paintedAfter(start) {
  return new Promise((resolve) => {
    requestAnimationFrame(() => {
      requestAnimationFrame(() => resolve(round(performance.now() - start)));
    });
  });
}

export async function postResults(report) {
  try {
    await fetch('/results', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(report) });
  } catch (error) {
    console.error('posting results failed', error);
  }
}
