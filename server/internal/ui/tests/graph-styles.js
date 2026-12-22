// The two graph styles must look different, and the frames of the table
// graph must hold their nodes without overlapping. Serve server/internal/ui
// as static files and open tests/graph-styles.html.
import { renderDAG, layout, framePipelines } from '../js/dag.js';

const result = document.querySelector('#result');
const content = document.querySelector('.content');
function check(condition, message) {
  if (!condition) throw Error(message);
}
const frame = () => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));

// mount renders a graph in the page and waits until it is laid out.
async function mount(graph, options) {
  const box = renderDAG(graph, options);
  content.replaceChildren(box);
  await frame();
  return box;
}

// ---- the two styles --------------------------------------------------------------

async function checkStyles() {
  const pipelines = await mount({
    nodes: [
      { id: 'ingest', name: 'ingest', status: 'idle', table_kinds: { streaming_table: 2, auto_cdc: 1 }, trigger: 'Every 10s', sub: '3 tables · Every 10s', meta: '#6 completed' },
      { id: 'reports', name: 'reports', status: 'running', table_kinds: { materialized_view: 1 }, trigger: 'Manual', sub: '1 table · Manual', meta: 'no updates yet' },
    ],
    edges: [{ from: 'ingest', to: 'reports', tables: ['orders', 'customers'] }],
  }, { style: 'pipelines', edgeLabel: edge => edge.tables.join(', ') });
  check(pipelines.classList.contains('dag-pipelines'), 'The pipeline style has no class');
  const pipelineNodes = pipelines.querySelectorAll('.nodes > .node');
  check(pipelineNodes.length === 2, 'Missing pipeline nodes');
  for (const node of pipelineNodes) {
    check(node.querySelectorAll('.node-stack').length === 2, 'A pipeline is not a stacked card');
    check(node.querySelector('.node-bg').getAttribute('rx') === '12', 'A pipeline card is not round');
    check(node.querySelector('.level-glyph'), 'A pipeline has no pipeline icon');
    check(!node.querySelector('.node-icon'), 'A pipeline has a table kind chip');
    check(node.getAttribute('aria-label').startsWith('Pipeline '), 'A pipeline does not say its level');
  }
  const kindRow = [...pipelineNodes[0].querySelectorAll('.kind-count text')].map(text => text.textContent);
  check(kindRow.join(' ') === '2 ST 1 CDC', 'Wrong kind row: ' + kindRow.join(' '));
  check(pipelines.querySelector('.edge-label text').textContent === 'orders, customers', 'The edge does not name its tables');
  const pipelineWidth = parseFloat(getComputedStyle(pipelines.querySelector('.edge')).strokeWidth);
  const pipelineLegend = pipelines.querySelector('.dag-legend').textContent;
  check(pipelines.querySelector('.dag-legend .lg-shape-pipeline') && pipelineLegend.includes('Pipeline'), 'The pipeline legend has no pipeline shape');

  const tables = await mount({
    nodes: [
      { id: 'raw', name: 'raw', kind: 'source', status: 'idle', format: 'json', backlog: 0 },
      { id: 'orders', name: 'orders', kind: 'streaming_table', layer: 'bronze', status: 'completed', rows: 10 },
      { id: 'customers', name: 'customers', kind: 'auto_cdc', layer: 'silver', status: 'completed', rows: 4 },
    ],
    edges: [{ from: 'raw', to: 'orders', rows: 10 }, { from: 'orders', to: 'customers', rows: 4 }],
  }, { pipeline: 'ingest', selected: 'orders' });
  check(tables.classList.contains('dag-tables'), 'The table style is not the default');
  const tableNodes = [...tables.querySelectorAll('.nodes > .node')];
  check(tableNodes.length === 3, 'Missing table nodes');
  check(!tables.querySelector('.node-stack'), 'A table is drawn as a stacked card');
  const source = tableNodes.find(node => node.dataset.id === 'raw');
  check(source.querySelector('.node-bg').tagName === 'path', 'A source is not a notched tray');
  const table = tableNodes.find(node => node.dataset.id === 'orders');
  check(table.querySelector('.node-bg').getAttribute('rx') === '4', 'A table card is not flat');
  check(table.querySelector('.node-icon text').textContent === 'ST', 'A table has no kind chip');
  check(table.getAttribute('aria-label').startsWith('Streaming table orders, in pipeline ingest'), 'A table does not say its kind and pipeline: ' + table.getAttribute('aria-label'));
  const tableWidth = parseFloat(getComputedStyle(tables.querySelector('.edge')).strokeWidth);
  check(pipelineWidth > tableWidth, `Pipeline edges (${pipelineWidth}) are not thicker than table edges (${tableWidth})`);
  const tableLegend = tables.querySelector('.dag-legend');
  check(tableLegend.textContent.includes('Streaming table') && tableLegend.textContent.includes('Source'), 'The table legend misses kinds or the source');
  check(!tableLegend.querySelector('.lg-shape-pipeline'), 'The table legend shows the pipeline shape');
  check(pipelineLegend !== tableLegend.textContent, 'The two legends are the same');

  tables.style.width = '280px';
  await frame();
  const selected = table.getBoundingClientRect();
  const graph = tables.getBoundingClientRect();
  check(selected.left >= graph.left && selected.right < graph.right - 48,
    'The selected table must start in view beside the zoom controls');
}

// ---- frames --------------------------------------------------------------------------

const inside = (node, box) => node.x >= box.x && node.y >= box.y && node.x + node.w <= box.x + box.w && node.y + node.h <= box.y + box.h;
const overlap = (first, second) => first.x < second.x + second.w && second.x < first.x + first.w && first.y < second.y + second.h && second.y < first.y + first.h;

// checkFrames checks the rules of a framed layout.
function checkFrames(graph, laid, name) {
  const frames = new Map(laid.frames.map(box => [box.id, box]));
  check(frames.size === graph.groups.length, `${name}: ${graph.groups.length - frames.size} groups have no frame`);
  for (const node of laid.nodes) {
    const box = frames.get(node.group);
    check(box, `${name}: node ${node.id} has no frame`);
    check(inside(node, box), `${name}: node ${node.id} is outside its frame ${box.id}`);
    for (const other of laid.frames) {
      if (other.id !== box.id) check(!inside(node, other) && !overlap(node, other), `${name}: node ${node.id} is in the frame ${other.id}`);
    }
  }
  for (const [index, first] of laid.frames.entries()) {
    for (const second of laid.frames.slice(index + 1)) check(!overlap(first, second), `${name}: frames ${first.id} and ${second.id} overlap`);
  }
  const self = frames.get('self');
  for (const box of laid.frames) {
    if (box.side === 'up') check(box.x + box.w < self.x, `${name}: upstream frame ${box.id} is not left of this pipeline`);
    if (box.side === 'down') check(box.x > self.x + self.w, `${name}: reader frame ${box.id} is not right of this pipeline`);
  }
}

// A seeded random number, so a failure can be repeated.
function random(seed) {
  let state = seed;
  return () => { state = (state * 1103515245 + 12345) % 2147483648; return state / 2147483648; };
}

// pipelineGraph is the graph of one pipeline with tables read from
// upstream pipelines and links to the pipelines that read it.
function pipelineGraph(seed, tableCount, upstreamCount, readerCount) {
  const next = random(seed);
  const pick = list => list[Math.floor(next() * list.length)];
  const nodes = [], edges = [], links = [];
  const kinds = ['streaming_table', 'materialized_view', 'auto_cdc'];
  for (let index = 0; index < 3; index++) nodes.push({ id: 'source:' + index, name: 'raw_' + index, kind: 'source', status: 'idle' });
  for (let upstream = 0; upstream < upstreamCount; upstream++) {
    for (let index = 0; index < 1 + Math.floor(next() * 3); index++) {
      nodes.push({ id: `up_${upstream}.table_${index}`, name: 'table_' + index, kind: 'external', pipeline: 'up_' + upstream, status: 'idle' });
    }
  }
  const inputs = nodes.map(node => node.id);
  for (let index = 0; index < tableCount; index++) {
    const id = 'table_' + index;
    nodes.push({ id, name: id, kind: pick(kinds), status: 'completed', rows: index });
    for (let count = 0; count < 1 + Math.floor(next() * 2); count++) edges.push({ from: pick(inputs), to: id, rows: count });
    inputs.push(id);
  }
  for (let reader = 0; reader < readerCount; reader++) {
    for (let count = 0; count < 1 + Math.floor(next() * 3); count++) {
      links.push({ from: { pipeline: 'self', table: 'table_' + Math.floor(next() * tableCount) }, to: { pipeline: 'reader_' + reader, table: 'input' }, rows: 1 });
    }
  }
  // an old server sends a reader as a downstream external table
  if (readerCount) {
    nodes.push({ id: 'reader_0.old', name: 'table_0', kind: 'external', direction: 'down', pipeline: 'reader_0', status: 'idle' });
    edges.push({ from: 'table_0', to: 'reader_0.old', rows: 1 });
  }
  return framePipelines('self', { nodes, edges }, { links });
}

function checkLayouts() {
  // A downstream external table becomes the chip of its pipeline.
  const chips = framePipelines('ingest', {
    nodes: [{ id: 'orders', name: 'orders', kind: 'streaming_table' }, { id: 'reports.orders', name: 'orders', kind: 'external', direction: 'down', pipeline: 'reports' }],
    edges: [{ from: 'orders', to: 'reports.orders', rows: 3 }],
  }, { links: [{ from: { pipeline: 'ingest', table: 'orders' }, to: { pipeline: 'reports', table: 'orders' }, rows: 2 }] });
  check(!chips.nodes.some(node => node.kind === 'external'), 'A reader is still drawn as a table');
  check(chips.nodes.filter(node => node.kind === 'pipeline').length === 1, 'A reader has more than one chip');
  check(chips.edges.length === 1 && chips.edges[0].rows === 5, 'The edges to a reader are not merged');

  for (let seed = 1; seed <= 60; seed++) {
    const graph = pipelineGraph(seed, 3 + seed % 25, seed % 5, seed % 4);
    checkFrames(graph, layout(graph.nodes, graph.edges, { nodeW: 220, nodeH: 64, groups: graph.groups }), 'seed ' + seed);
  }
}

// The page draws the frames the layout made: one per group, with a label
// that links to another pipeline.
async function checkRenderedFrames() {
  const graph = pipelineGraph(7, 8, 2, 2);
  const box = await mount(graph, { pipeline: 'self' });
  const drawn = box.querySelectorAll('.frames > .frame');
  check(drawn.length === graph.groups.length, 'Missing frames');
  check(box.querySelectorAll('.frame-up').length === 2 && box.querySelectorAll('.frame-self').length === 1, 'Wrong frame sides');
  const link = box.querySelector('.frame-up .frame-link');
  check(link && link.getAttribute('role') === 'link' && link.getAttribute('aria-label').startsWith('Pipeline up_'), 'An upstream frame does not link to its pipeline');
  check(box.querySelectorAll('.node.kind-pipeline').length === 2, 'Missing reader chips');
  check(box.querySelector('.dag-legend').textContent.includes('Other pipeline'), 'The legend does not explain the frames');
}

try {
  await checkStyles();
  checkLayouts();
  await checkRenderedFrames();
  result.textContent = 'PASS';
} catch (error) {
  result.textContent = 'FAIL ' + error.message;
  throw error;
}
