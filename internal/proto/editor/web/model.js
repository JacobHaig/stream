// The pipeline document the three canvas prototypes share. It is a cut-down
// version of the document shape proposed in
// plans/development/2026-12-11-workspace-editor.md: stable node ids, a
// typed node kind, a flat field map, edges that name ports, and a place for
// the validation service to hang per-node and per-field errors.
//
// Nothing here draws anything. The renderers read it; the interactions
// write to it; the benchmark drives both.

export const NODE_KINDS = {
  read_files: {
    label: 'Read files',
    group: 'source',
    inputs: [],
    outputs: ['rows'],
    fields: [
      { name: 'path', label: 'Folder', type: 'text', required: true },
      { name: 'format', label: 'Format', type: 'choice', choices: ['json', 'csv', 'parquet'], required: true },
      { name: 'max_files', label: 'Max files per epoch', type: 'number' },
    ],
  },
  read_table: {
    label: 'Read table',
    group: 'source',
    inputs: [],
    outputs: ['rows'],
    fields: [
      { name: 'table', label: 'Table', type: 'table', required: true },
      { name: 'alias', label: 'Alias', type: 'text' },
    ],
  },
  filter: {
    label: 'Filter',
    group: 'transform',
    inputs: ['rows'],
    outputs: ['rows'],
    fields: [{ name: 'condition', label: 'Keep rows where', type: 'expression', required: true }],
  },
  project: {
    label: 'Select columns',
    group: 'transform',
    inputs: ['rows'],
    outputs: ['rows'],
    fields: [
      { name: 'columns', label: 'Columns', type: 'columns', required: true },
      { name: 'keep_rest', label: 'Keep the other columns', type: 'boolean' },
    ],
  },
  join: {
    label: 'Join',
    group: 'transform',
    inputs: ['left', 'right'],
    outputs: ['rows'],
    fields: [
      { name: 'kind', label: 'Kind', type: 'choice', choices: ['inner', 'left', 'right', 'full', 'semi', 'anti'], required: true },
      { name: 'on', label: 'On', type: 'expression', required: true },
      { name: 'lookup', label: 'Stream-static lookup', type: 'boolean' },
    ],
  },
  aggregate: {
    label: 'Group and aggregate',
    group: 'transform',
    inputs: ['rows'],
    outputs: ['rows'],
    fields: [
      { name: 'keys', label: 'Group by', type: 'columns', required: true },
      { name: 'aggs', label: 'Aggregates', type: 'aggregates', required: true },
    ],
  },
  auto_cdc: {
    label: 'AUTO CDC',
    group: 'transform',
    inputs: ['changes'],
    outputs: ['rows'],
    fields: [
      { name: 'keys', label: 'Keys', type: 'columns', required: true },
      { name: 'sequence', label: 'Sequence by', type: 'expression', required: true },
      { name: 'scd', label: 'Stored as', type: 'choice', choices: ['type 1', 'type 2'], required: true },
    ],
  },
  expectation: {
    label: 'Expectation',
    group: 'transform',
    inputs: ['rows'],
    outputs: ['rows'],
    fields: [
      { name: 'name', label: 'Name', type: 'text', required: true },
      { name: 'condition', label: 'Rows must satisfy', type: 'expression', required: true },
      { name: 'on_violation', label: 'On violation', type: 'choice', choices: ['warn', 'drop', 'fail'], required: true },
    ],
  },
  write_table: {
    label: 'Streaming table',
    group: 'sink',
    inputs: ['rows'],
    outputs: [],
    fields: [
      { name: 'name', label: 'Table name', type: 'text', required: true },
      { name: 'comment', label: 'Comment', type: 'text' },
    ],
  },
};

export const NODE_WIDTH = 188;
export const NODE_HEIGHT = 64;

let nextId = 1;

export function newNodeId() {
  return 'n' + nextId++;
}

export function makeNode(kind, x, y, fields) {
  const spec = NODE_KINDS[kind];
  const node = {
    id: newNodeId(),
    kind,
    x,
    y,
    width: NODE_WIDTH,
    height: NODE_HEIGHT,
    title: spec.label,
    fields: Object.assign({}, fields),
    // Filled in by the validation service. The prototypes fill it locally
    // so the per-node error path is exercised without a server round trip.
    errors: [],
    schema: null,
    selected: false,
  };
  return node;
}

export function makeEdge(fromNode, fromPort, toNode, toPort) {
  return { id: fromNode + ':' + fromPort + '->' + toNode + ':' + toPort, from: fromNode, fromPort, to: toNode, toPort };
}

// makeGraph lays out a medallion-shaped pipeline of about nodeCount nodes:
// columns of sources, transforms and sinks, with edges that mostly go to
// the next column and a few that reach further, so edge routing is not
// trivially short.
export function makeGraph(nodeCount) {
  const nodes = [];
  const edges = [];
  const columns = Math.max(4, Math.round(Math.sqrt(nodeCount) * 1.6));
  const perColumn = Math.max(1, Math.ceil(nodeCount / columns));
  const order = ['read_files', 'filter', 'project', 'expectation', 'join', 'aggregate', 'auto_cdc', 'write_table'];
  const columnNodes = [];
  for (let column = 0; column < columns && nodes.length < nodeCount; column++) {
    const here = [];
    for (let row = 0; row < perColumn && nodes.length < nodeCount; row++) {
      let kind;
      if (column === 0) kind = row % 3 === 0 ? 'read_files' : 'read_table';
      else if (column === columns - 1) kind = 'write_table';
      else kind = order[(column + row) % (order.length - 1) + 1];
      const node = makeNode(kind, 60 + column * 300, 40 + row * 110, defaultFields(kind, nodes.length));
      nodes.push(node);
      here.push(node);
    }
    columnNodes.push(here);
  }
  for (let column = 1; column < columnNodes.length; column++) {
    const previous = columnNodes[column - 1];
    const here = columnNodes[column];
    for (let index = 0; index < here.length; index++) {
      const node = here[index];
      const spec = NODE_KINDS[node.kind];
      if (!spec.inputs.length || !previous.length) continue;
      const upstream = previous[index % previous.length];
      edges.push(makeEdge(upstream.id, 'rows', node.id, spec.inputs[0]));
      if (spec.inputs.length > 1) {
        const other = previous[(index + 3) % previous.length];
        edges.push(makeEdge(other.id, 'rows', node.id, spec.inputs[1]));
      }
      // One edge in four skips a column, so the layout has long edges.
      if (index % 4 === 0 && column >= 2) {
        const far = columnNodes[column - 2][index % columnNodes[column - 2].length];
        if (far) edges.push(makeEdge(far.id, 'rows', node.id, spec.inputs[0]));
      }
    }
  }
  const graph = { nodes, edges, version: 1 };
  validate(graph);
  return graph;
}

function defaultFields(kind, index) {
  switch (kind) {
    case 'read_files':
      return { path: 'landing/day=' + index, format: 'json', max_files: 1000 };
    case 'read_table':
      return { table: 'main.shop.t' + index, alias: '' };
    case 'filter':
      // Every seventh filter is left blank on purpose, so the graph always
      // has nodes in error for the per-node error path to draw.
      return { condition: index % 7 === 0 ? '' : 'amount > ' + index };
    case 'project':
      return { columns: 'id, amount, kind', keep_rest: true };
    case 'join':
      return { kind: 'inner', on: 'left.id = right.id', lookup: false };
    case 'aggregate':
      return { keys: 'kind', aggs: 'count(*), sum(amount)' };
    case 'auto_cdc':
      return { keys: 'id', sequence: 'seq', scd: 'type 1' };
    case 'expectation':
      return { name: 'amount_positive', condition: index % 11 === 0 ? '' : 'amount >= 0', on_violation: 'warn' };
    case 'write_table':
      return { name: 'gold_' + index, comment: '' };
    default:
      return {};
  }
}

// validate fills node.errors. The real editor gets these from the Go
// validation service; this stands in for it so the prototypes draw the
// same thing, and so an edit shows a new error without a round trip.
export function validate(graph) {
  const incoming = new Map();
  for (const edge of graph.edges) {
    if (!incoming.has(edge.to)) incoming.set(edge.to, []);
    incoming.get(edge.to).push(edge);
  }
  let errorCount = 0;
  for (const node of graph.nodes) {
    const spec = NODE_KINDS[node.kind];
    const errors = [];
    for (const field of spec.fields) {
      const value = node.fields[field.name];
      if (field.required && (value === '' || value === undefined || value === null)) {
        errors.push({ field: field.name, message: field.label + ' is required' });
      }
    }
    const wired = (incoming.get(node.id) || []).length;
    if (spec.inputs.length && wired === 0) {
      errors.push({ field: null, message: 'nothing is connected to this step' });
    }
    node.errors = errors;
    if (errors.length) errorCount++;
  }
  graph.errorCount = errorCount;
  return graph;
}

export function validateNode(graph, node) {
  const spec = NODE_KINDS[node.kind];
  const errors = [];
  for (const field of spec.fields) {
    const value = node.fields[field.name];
    if (field.required && (value === '' || value === undefined || value === null)) {
      errors.push({ field: field.name, message: field.label + ' is required' });
    }
  }
  if (spec.inputs.length && !graph.edges.some((edge) => edge.to === node.id)) {
    errors.push({ field: null, message: 'nothing is connected to this step' });
  }
  node.errors = errors;
  return errors;
}

export function nodeById(graph, id) {
  return graph.nodes.find((node) => node.id === id) || null;
}

// portPosition returns where a port sits, in graph coordinates.
export function portPosition(node, port, side) {
  const spec = NODE_KINDS[node.kind];
  const list = side === 'in' ? spec.inputs : spec.outputs;
  const index = Math.max(0, list.indexOf(port));
  const step = node.height / (list.length + 1);
  return {
    x: side === 'in' ? node.x : node.x + node.width,
    y: node.y + step * (index + 1),
  };
}

// edgePath returns the four points of the cubic curve that draws an edge.
export function edgePoints(graph, edge, index) {
  const from = nodeById(graph, edge.from);
  const to = nodeById(graph, edge.to);
  if (!from || !to) return null;
  const start = portPosition(from, edge.fromPort, 'out');
  const end = portPosition(to, edge.toPort, 'in');
  const bend = Math.max(40, Math.min(140, Math.abs(end.x - start.x) * 0.5));
  return { x1: start.x, y1: start.y, cx1: start.x + bend, cy1: start.y, cx2: end.x - bend, cy2: end.y, x2: end.x, y2: end.y, index };
}

// hitTest is shared by all three renderers, so the cost of finding what is
// under the pointer is the same everywhere and the comparison is only about
// drawing. A real editor would index this by grid cell; a linear scan over
// 300 nodes is already well under a frame, which is itself a finding.
export const PORT_RADIUS = 7;

export function hitTest(graph, x, y) {
  for (let index = graph.nodes.length - 1; index >= 0; index--) {
    const node = graph.nodes[index];
    const spec = NODE_KINDS[node.kind];
    for (const port of spec.outputs) {
      const at = portPosition(node, port, 'out');
      if ((at.x - x) ** 2 + (at.y - y) ** 2 <= (PORT_RADIUS + 4) ** 2) return { node, port, side: 'out' };
    }
    for (const port of spec.inputs) {
      const at = portPosition(node, port, 'in');
      if ((at.x - x) ** 2 + (at.y - y) ** 2 <= (PORT_RADIUS + 4) ** 2) return { node, port, side: 'in' };
    }
    if (x >= node.x && x <= node.x + node.width && y >= node.y && y <= node.y + node.height) {
      return { node, port: null, side: null };
    }
  }
  return null;
}

// edgesByNode indexes which edges touch each node, so a drag updates only
// the edges that moved.
export function edgesByNode(graph) {
  const index = new Map();
  for (const edge of graph.edges) {
    if (!index.has(edge.from)) index.set(edge.from, []);
    if (!index.has(edge.to)) index.set(edge.to, []);
    index.get(edge.from).push(edge);
    index.get(edge.to).push(edge);
  }
  return index;
}

export function curve(points) {
  return 'M' + points.x1 + ' ' + points.y1 + ' C' + points.cx1 + ' ' + points.cy1 + ' ' + points.cx2 + ' ' + points.cy2 + ' ' + points.x2 + ' ' + points.y2;
}

export function subtitle(node) {
  switch (node.kind) {
    case 'read_files': return node.fields.path || '(no folder)';
    case 'read_table': return node.fields.table || '(no table)';
    case 'filter': return node.fields.condition || '(no condition)';
    case 'project': return node.fields.columns || '(no columns)';
    case 'join': return node.fields.kind + ' · ' + (node.fields.on || '(no condition)');
    case 'aggregate': return 'by ' + node.fields.keys;
    case 'auto_cdc': return node.fields.scd + ' · keys ' + node.fields.keys;
    case 'expectation': return node.fields.name + ' · ' + node.fields.on_violation;
    case 'write_table': return node.fields.name || '(no name)';
    default: return node.kind;
  }
}
