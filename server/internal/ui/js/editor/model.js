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
  const bytes = new Uint8Array(12);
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
export function edgePoints(nodes, edge) {
  const from = nodes.get(edge.from);
  const to = nodes.get(edge.to);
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
    // Reject distant nodes before looking up their ports.
    const reach = PORT_RADIUS + 6;
    if (x < node.position.x - reach || x > node.position.x + NODE_WIDTH + reach ||
        y < node.position.y - reach || y > node.position.y + NODE_HEIGHT + reach) continue;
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

// expectationRules lists the rules in an output's expectations, each with
// its name, its check (expect or gate) and what happens to a row that
// fails it, such as "drop row". An empty action keeps the row and counts it.
export function expectationRules(text) {
  const clean = (text || '').replace(/'(?:[^']|'')*'/g, "''")
    .replace(/--[^\n]*/g, '').replace(/\/\*[\s\S]*?\*\//g, '');
  const rules = [];
  for (const match of clean.matchAll(/\bCONSTRAINT\s+(`[^`]+`|\w+)\s+(\w+)([\s\S]*?)(?=\bCONSTRAINT\b|$)/gi)) {
    const violation = match[3].match(/\bON\s+VIOLATION\s+(\w+(?:\s+(?:ROW|UPDATE))?)/i);
    rules.push({ name: match[1].replace(/`/g, ''), check: match[2].toLowerCase(),
      action: violation ? violation[1].toLowerCase() : '' });
  }
  return rules;
}

// tableName is the name SQL uses for the rows of a step: the name of an
// output, or the name a read_table step reads. Other steps have none.
export function tableName(node) {
  if (!node) return '';
  if (kindOf(node.kind)?.group === 'sink') return node.fields.name || '';
  const location = node.fields.location || '';
  return node.kind === 'read_table' && /^[^\s./\\]+$/.test(location) ? location : '';
}

// Interpolate only field names from the registry. A field value is plain
// text, even when it contains braces or looks like a replacement pattern.
export function summary(node) {
  const kind = kindOf(node.kind);
  if (!kind) return node.kind;
  // Distinguish both sides of a manual join without putting data rows
  // in the canvas, the input picker or the accessible name.
  if (node.kind === 'read_manual' && node.fields.csv) return node.fields.csv.split(/\r?\n/, 1)[0];
  const pattern = kind.summary || '{name}';
  return pattern.replace(/\{(\w+)\}/g, (_, field) => node.fields[field]?.trim() || '?');
}

// order returns the node ids in the order rows flow through them, so that
// Tab walks the pipeline the way a person reads it.
export function order(doc) {
  const incoming = new Map(doc.nodes.map((node) => [node.id, []]));
  for (const edge of doc.edges) if (incoming.has(edge.to)) incoming.get(edge.to).push(edge.from);
  const visited = new Set();
  const result = [];
  // A deep chain must not depend on the browser's recursion limit.
  for (const node of doc.nodes) {
    const pending = [{ id: node.id }];
    while (pending.length) {
      const { id, ready } = pending.pop();
      if (ready) { result.push(id); continue; }
      if (visited.has(id) || !incoming.has(id)) continue;
      visited.add(id);
      pending.push({ id, ready: true });
      for (const upstream of incoming.get(id).toReversed()) pending.push({ id: upstream });
    }
  }
  return result;
}
