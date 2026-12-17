// The pipeline document the canvas edits, and the geometry both the
// renderer and the pointer need. Nothing here draws anything and nothing
// here talks to the server.
//
// The node kinds are not here: they come from GET /api/editor/catalog, so
// that one Go registry decides what a step is, what its form looks like
// and what SQL it writes. Adding a kind is a Go change and a reload.

export const NODE_WIDTH = 208;
export const NODE_HEIGHT = 68;
export const PORT_RADIUS = 7;

let catalog = { kinds: [], functions: [], byName: {} };

export function setCatalog(loaded) {
  catalog = {
    kinds: loaded.kinds || [],
    functions: loaded.functions || [],
    editable: loaded.editable === true,
    project: loaded.project || '',
    byName: {},
  };
  for (const kind of catalog.kinds) catalog.byName[kind.name] = kind;
  return catalog;
}

export const kinds = () => catalog.kinds;
export const functions = () => catalog.functions;
export const kindOf = (name) => catalog.byName[name] || null;
export const editable = () => catalog.editable;
export const projectRoot = () => catalog.project;

export function newNodeId() {
  const bytes = new Uint8Array(3);
  crypto.getRandomValues(bytes);
  return 'n_' + [...bytes].map((byte) => byte.toString(16).padStart(2, '0')).join('');
}

export function emptyDocument(pipeline) {
  return { schema_version: 1, pipeline, nodes: [], edges: [] };
}

export function makeNode(kindName, left, top) {
  const kind = kindOf(kindName);
  const fields = {};
  for (const field of kind.fields) if (field.default) fields[field.name] = field.default;
  return { id: newNodeId(), kind: kindName, position: { x: left, y: top }, fields };
}

export const nodeById = (doc, id) => doc.nodes.find((node) => node.id === id) || null;

export function inputPorts(node) { return (kindOf(node.kind) || { inputs: [] }).inputs || []; }
export function outputPorts(node) { return (kindOf(node.kind) || { outputs: [] }).outputs || []; }

// portPosition returns where a port sits, in document coordinates.
export function portPosition(node, portName, side) {
  const list = side === 'in' ? inputPorts(node) : outputPorts(node);
  const index = Math.max(0, list.findIndex((port) => port.name === portName));
  const step = NODE_HEIGHT / (list.length + 1);
  return {
    x: side === 'in' ? node.position.x : node.position.x + NODE_WIDTH,
    y: node.position.y + step * (index + 1),
  };
}

// freeInput returns the first input port of a node that nothing is wired
// to, or null. It is what makes "drop a step and it connects" possible.
export function freeInput(doc, node) {
  for (const port of inputPorts(node)) {
    if (!doc.edges.some((edge) => edge.to === node.id && edge.to_port === port.name)) return port.name;
  }
  return null;
}

export function hasOutput(node) { return outputPorts(node).length > 0; }

export function edgeId(edge) {
  return edge.from + ':' + edge.from_port + '->' + edge.to + ':' + edge.to_port;
}

export function connect(doc, fromId, fromPort, toId, toPort) {
  const edge = { from: fromId, from_port: fromPort, to: toId, to_port: toPort };
  if (doc.edges.some((other) => edgeId(other) === edgeId(edge))) return null;
  // An input port takes one edge: a second one replaces the first, which
  // is what a person means when they drag a new line onto a full port.
  doc.edges = doc.edges.filter((other) => !(other.to === toId && other.to_port === toPort));
  doc.edges.push(edge);
  return edge;
}

// removeNode takes a step and its edges out of the document. With rejoin,
// a step in the middle of a chain leaves the chain whole: the step that
// fed it now feeds what it fed. That needs one way in, so a join (two
// inputs) or a step with nothing coming in is just removed. It returns
// the edges it took away and the ones it added, so undo can reverse both.
export function removeNode(doc, id, { rejoin = false } = {}) {
  const node = nodeById(doc, id);
  const edges = doc.edges.filter((edge) => edge.from === id || edge.to === id);
  doc.nodes = doc.nodes.filter((other) => other.id !== id);
  doc.edges = doc.edges.filter((edge) => edge.from !== id && edge.to !== id);
  const bridged = [];
  const incoming = edges.filter((edge) => edge.to === id);
  if (rejoin && node && inputPorts(node).length === 1 && incoming.length === 1) {
    const feeder = incoming[0];
    for (const outgoing of edges.filter((edge) => edge.from === id)) {
      const added = connect(doc, feeder.from, feeder.from_port, outgoing.to, outgoing.to_port);
      if (added) bridged.push(added);
    }
  }
  return { node, edges, bridged };
}

// edgePoints returns the four points of the curve that draws an edge.
export function edgePoints(doc, edge) {
  const from = nodeById(doc, edge.from);
  const to = nodeById(doc, edge.to);
  if (!from || !to) return null;
  const start = portPosition(from, edge.from_port, 'out');
  const end = portPosition(to, edge.to_port, 'in');
  const bend = Math.max(40, Math.min(140, Math.abs(end.x - start.x) * 0.5));
  return { x1: start.x, y1: start.y, cx1: start.x + bend, cy1: start.y, cx2: end.x - bend, cy2: end.y, x2: end.x, y2: end.y };
}

export function curve(points) {
  return `M${points.x1} ${points.y1} C${points.cx1} ${points.cy1} ${points.cx2} ${points.cy2} ${points.x2} ${points.y2}`;
}

// hitTest returns what is under a point in document coordinates: a port,
// a node, or nothing.
export function hitTest(doc, x, y) {
  for (let index = doc.nodes.length - 1; index >= 0; index--) {
    const node = doc.nodes[index];
    for (const port of outputPorts(node)) {
      const at = portPosition(node, port.name, 'out');
      if ((at.x - x) ** 2 + (at.y - y) ** 2 <= (PORT_RADIUS + 6) ** 2) return { node, port: port.name, side: 'out' };
    }
    for (const port of inputPorts(node)) {
      const at = portPosition(node, port.name, 'in');
      if ((at.x - x) ** 2 + (at.y - y) ** 2 <= (PORT_RADIUS + 6) ** 2) return { node, port: port.name, side: 'in' };
    }
    if (x >= node.position.x && x <= node.position.x + NODE_WIDTH &&
        y >= node.position.y && y <= node.position.y + NODE_HEIGHT) {
      return { node, port: null, side: null };
    }
  }
  return null;
}

// summary is the line drawn under a node's title. It repeats the Go
// registry's wording on purpose: the canvas and the saved SQL say the
// same thing about a step.
export function summary(node) {
  const kind = kindOf(node.kind);
  if (!kind) return node.kind;
  const value = (name) => (node.fields[name] || '').trim();
  switch (node.kind) {
    case 'read_files': return value('folder') || '(no folder yet)';
    case 'filter': return value('condition') || '(no condition yet)';
    case 'with_column':
      if (!value('name') && !value('expression')) return '(no column yet)';
      return (value('name') || '?') + ' = ' + (value('expression') || '?');
    case 'select': return value('columns') || '(no columns yet)';
    case 'aggregate': return 'by ' + (value('keys') || '?');
    case 'join': return (value('kind') || 'inner') + ' on ' + (value('on') || '?');
    default: return value('name') || '(no name yet)';
  }
}

// order returns the node ids in the order rows flow through them, so that
// Tab walks the pipeline the way a person reads it.
export function order(doc) {
  const incoming = new Map(doc.nodes.map((node) => [node.id, []]));
  for (const edge of doc.edges) if (incoming.has(edge.to)) incoming.get(edge.to).push(edge.from);
  const done = new Set();
  const out = [];
  const visit = (id, guard) => {
    if (done.has(id) || guard.has(id)) return;
    guard.add(id);
    for (const upstream of incoming.get(id) || []) visit(upstream, guard);
    guard.delete(id);
    done.add(id);
    out.push(id);
  };
  for (const node of doc.nodes) visit(node.id, new Set());
  return out;
}
