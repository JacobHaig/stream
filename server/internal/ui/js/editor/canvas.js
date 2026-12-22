// The canvas: one <g> per step, one <path> per connection, one transform
// for pan and zoom. SVG, for the reasons the design gives (§13.2): a step
// has to be a real element so it can take keyboard focus and announce its
// own errors, and the dashboard already draws its graphs this way.

import { s, label, DECISION_LABEL } from '../util.js';
import {
  NODE_WIDTH, NODE_HEIGHT, PORT_RADIUS, kindOf, inputPorts, outputPorts,
  portPosition, edgePoints, curve, hitTest, nodeById, summary, order,
  connect, removeNode, makeNode, freeInput, hasOutput, newNodeId, expectationRules,
} from './model.js';

const CLICK_SLOP = 4; // pixels of movement that still count as a click

export function createCanvas(host, doc, handlers) {
  const view = { panX: 40, panY: 20, zoom: 1 };
  const nodeParts = new Map();
  const edgeParts = new Map();
  const selection = new Set();
  const state = {
    doc,
    view,
    selected: null,
    dragging: null,
    connecting: null,
    panning: null,
    undo: [],
    redo: [],
    validation: null,
    decisions: new Map(),
  };

  const root = s('svg', { class: 'ed-stage', tabindex: '0', role: 'application',
    'aria-label': 'Pipeline canvas', 'aria-description': 'Use arrow keys to select a step and Enter to edit it.' });
  const defs = s('defs', null,
    s('marker', { id: 'ed-arrow', viewBox: '0 0 8 8', refX: '7', refY: '4',
      markerWidth: '8', markerHeight: '8', orient: 'auto-start-reverse' },
      s('path', { d: 'M0 0 L8 4 L0 8 z', fill: 'var(--border-control)' })));
  const world = s('g', null);
  const edgeLayer = s('g', { class: 'ed-edges' });
  const nodeLayer = s('g', { class: 'ed-nodes' });
  const overlay = s('g', { class: 'ed-overlay' });
  world.append(edgeLayer, nodeLayer, overlay);
  root.append(defs, world);
  host.replaceChildren(root);

  let pendingEdge = null;

  // ---- drawing -------------------------------------------------------

  function buildNode(node) {
    const kind = kindOf(node.kind) || { label: node.kind, inputs: [], outputs: [], group: 'transform' };
    const group = s('g', { class: 'ed-node', tabindex: '-1', role: 'button',
      'data-node': node.id, 'data-kind': node.kind });
    group.addEventListener('focus', () => { if (state.selected !== node.id) select(node.id); });
    const box = s('rect', { class: 'ed-box', width: NODE_WIDTH, height: NODE_HEIGHT, rx: 9 });
    const stripe = s('rect', { class: 'ed-stripe ed-group-' + kind.group, width: 4, height: NODE_HEIGHT, rx: 2 });
    const title = s('text', { class: 'ed-title', x: 16, y: 23 });
    const detail = s('text', { class: 'ed-detail', x: 16, y: 41 });
    const badge = s('text', { class: 'ed-badge', x: 16, y: 59 });
    const rules = s('text', { class: 'ed-rules', x: NODE_WIDTH - 12, y: 23, 'text-anchor': 'end' });
    group.append(box, stripe, title, detail, badge, rules);
    // A step with more than one input names its ports beside them, so the
    // "Right" a problem talks about is somewhere a person can see.
    const named = inputPorts(node).length > 1;
    const inputs = [];
    for (const port of inputPorts(node)) {
      const at = portPosition(node, port.name, 'in');
      const circle = s('circle', { class: 'ed-port ed-port-in', 'data-port': port.name,
        cx: at.x - node.position.x, cy: at.y - node.position.y, r: PORT_RADIUS });
      group.append(circle);
      if (named) {
        group.append(s('text', { class: 'ed-port-label', 'data-port': port.name, 'text-anchor': 'end',
          x: -PORT_RADIUS - 5, y: at.y - node.position.y - PORT_RADIUS - 2 }, port.label));
      }
      inputs.push({ port, circle });
    }
    for (const port of outputPorts(node)) {
      const at = portPosition(node, port.name, 'out');
      group.append(s('circle', { class: 'ed-port ed-port-out', 'data-port': port.name,
        cx: at.x - node.position.x, cy: at.y - node.position.y, r: PORT_RADIUS }));
    }
    nodeParts.set(node.id, { node, group, title, detail, badge, rules, inputs });
    return group;
  }

  // Keep one screen around the viewport. Index endpoints once per
  // structural edit, then reuse mounted groups as the viewport moves.
  let nodes = new Map();
  let paths = [];
  // The order only changes when steps or wires change. Keep it lazy so
  // pointer edits and horizontal navigation never need a graph walk.
  let ordered, positions;
  let depths;
  function stepOrder() { return ordered ??= order(state.doc); }
  const incident = new Map();
  const problems = new Map();
  let bounds = null;
  let destroyed = false;
  const resize = new ResizeObserver(() => renderViewport(true));
  resize.observe(root);

  function drawAll() {
    ordered = positions = depths = null;
    nodes = new Map(state.doc.nodes.map(node => [node.id, node]));
    host.classList.toggle('ed-empty', !nodes.size);
    paths = state.doc.edges.map(edge => ({ edge, points: edgePoints(nodes, edge) }));
    incident.clear();
    for (const entry of paths) {
      for (const endpoint of [entry.edge.from, entry.edge.to]) {
        if (!incident.has(endpoint)) incident.set(endpoint, []);
        incident.get(endpoint).push(entry);
      }
    }
    for (const path of edgeParts.values()) path.remove();
    edgeParts.clear();
    for (const [id, parts] of nodeParts) {
      if (nodes.get(id) === parts.node) drawNode(parts.node);
      else { parts.group.remove(); nodeParts.delete(id); }
    }
    bounds = null;
    applyView();
  }

  function renderViewport(force = false) {
    if (destroyed) return;
    // The router mounts the page after its first draw. Seed a small
    // viewport until ResizeObserver gives us the actual dimensions.
    const width = (root.clientWidth || NODE_WIDTH * 3) / view.zoom;
    const height = (root.clientHeight || NODE_HEIGHT * 5) / view.zoom;
    const left = -view.panX / view.zoom, top = -view.panY / view.zoom;
    // Only refresh the margin when half of it has been consumed.
    if (!force && bounds && left - width / 2 >= bounds.left && top - height / 2 >= bounds.top &&
        left + width * 1.5 <= bounds.right && top + height * 1.5 <= bounds.bottom) return;
    bounds = { left: left - width, top: top - height, right: left + width * 2, bottom: top + height * 2 };
    const visible = (x1, y1, x2, y2) =>
      x1 <= bounds.right && y1 <= bounds.bottom && x2 >= bounds.left && y2 >= bounds.top;
    const additions = document.createDocumentFragment();
    for (const node of nodes.values()) {
      const { x, y } = node.position;
      const parts = nodeParts.get(node.id);
      if (visible(x - 48, y, x + NODE_WIDTH + PORT_RADIUS, y + NODE_HEIGHT)) {
        if (!parts) { additions.append(buildNode(node)); drawNode(node); }
      } else if (parts && parts.group !== document.activeElement && state.dragging?.node !== node) {
        parts.group.remove();
        nodeParts.delete(node.id);
      }
    }
    nodeLayer.append(additions);
    const lines = document.createDocumentFragment();
    for (const { edge, points } of paths) {
      if (!points) continue;
      const { x1, x2, y1, y2, cx1, cx2 } = points;
      const path = edgeParts.get(edge);
      // A connection can cross the viewport with both ends off screen.
      if (visible(Math.min(x1, cx2), Math.min(y1, y2), Math.max(x2, cx1), Math.max(y1, y2))) {
        if (!path) {
          const line = s('path', { class: 'ed-edge', d: curve(points), 'marker-end': 'url(#ed-arrow)' });
          edgeParts.set(edge, line);
          lines.append(line);
        }
      } else if (path) { path.remove(); edgeParts.delete(edge); }
    }
    edgeLayer.append(lines);
  }

  function drawNode(node) {
    const parts = nodeParts.get(node.id);
    if (!parts) return;
    const kind = kindOf(node.kind) || { label: node.kind };
    parts.group.setAttribute('transform', `translate(${node.position.x} ${node.position.y})`);
    parts.title.textContent = kind.label;
    // An output with expectations shows how many rules check its rows.
    const rules = expectationRules(node.fields?.expectations);
    parts.rules.textContent = rules.length ? '\u2713 ' + rules.length : '';
    const table = handlers.tableLabel?.(node);
    const detail = table ?? summary(node);
    parts.detail.textContent = table?.length > 26 ? '…' + table.slice(-25) : clip(detail, 26);
    const found = state.validation && state.validation.nodes[node.id];
    const problem = problems.get(node.id)?.[0];
    const classes = ['ed-node'];
    if (selection.has(node.id)) classes.push('ed-selected');
    if (found) classes.push('ed-state-' + found.state);
    parts.group.setAttribute('class', classes.join(' '));
    // An open port on a step with several inputs is drawn as waiting for
    // a line; with one input the step's own state already says so.
    for (const { port, circle } of parts.inputs) {
      const open = parts.inputs.length > 1 &&
        !incident.get(node.id)?.some(({ edge }) => edge.to === node.id && edge.to_port === port.name);
      circle.setAttribute('class', 'ed-port ed-port-in' + (open ? ' ed-port-open' : ''));
    }
    const decision = state.decisions.get(node.id);
    const changed = decision && decision !== 'unchanged' && !problem && found?.state !== 'blocked';
    parts.badge.setAttribute('class', changed ? 'ed-badge ed-decision dec-' + decision : 'ed-badge');
    if (problem) {
      parts.badge.textContent = (problem.severity === 'error' ? '▲ ' : '● ') + clip(problem.message, 28);
    } else if (found && found.state === 'blocked') {
      parts.badge.textContent = 'waiting for an earlier step';
    } else if (found?.state === 'waiting') {
      parts.badge.textContent = 'waiting for input';
    } else if (changed) {
      parts.badge.textContent = label(DECISION_LABEL, decision);
    } else if (found && found.state === 'ok') {
      parts.badge.textContent = found.columns.length + ' columns';
    } else {
      parts.badge.textContent = '';
    }
    parts.group.setAttribute('aria-label', ariaLabel(node, kind, detail, found, problem));
  }

  function ariaLabel(node, kind, detail, found, problem) {
    const parts = [kind.label, detail];
    const rules = expectationRules(node.fields?.expectations);
    if (rules.length) {
      parts.push(rules.length + (rules.length === 1 ? ' expectation: ' : ' expectations: ') +
        rules.map(rule => rule.name).join(', '));
    }
    if (problem) parts.push(...problems.get(node.id).map(issue => issue.message));
    else if (found && found.state === 'ok') parts.push(found.columns.length + ' columns out');
    else if (found?.state === 'waiting') parts.push('waiting for input');
    else if (found && found.state === 'blocked') parts.push('blocked by an earlier step');
    const decision = state.decisions.get(node.id);
    if (decision) parts.push(label(DECISION_LABEL, decision));
    return parts.join(', ');
  }

  function drawEdgesOf(ids) {
    for (const id of ids) {
      for (const entry of incident.get(id) || []) {
        entry.points = edgePoints(nodes, entry.edge);
        edgeParts.get(entry.edge)?.setAttribute('d', curve(entry.points));
      }
    }
  }

  function applyView() {
    renderViewport();
    world.setAttribute('transform', `translate(${view.panX} ${view.panY}) scale(${view.zoom})`);
  }

  function drawOverlay() {
    if (!state.connecting) { if (pendingEdge) { pendingEdge.remove(); pendingEdge = null; } return; }
    const at = portPosition(state.connecting.node, state.connecting.port, state.connecting.side);
    if (!pendingEdge) { pendingEdge = s('path', { class: 'ed-edge ed-edge-pending' }); overlay.append(pendingEdge); }
    pendingEdge.setAttribute('d', `M${at.x} ${at.y} L${state.connecting.x} ${state.connecting.y}`);
  }

  // ---- pointer -------------------------------------------------------

  function docPoint(event) {
    const box = root.getBoundingClientRect();
    return {
      x: (event.clientX - box.left - view.panX) / view.zoom,
      y: (event.clientY - box.top - view.panY) / view.zoom,
    };
  }

  let space = false;
  let pointer = null;
  root.addEventListener('keyup', event => { if (event.code === 'Space') space = false; });
  root.addEventListener('focusout', () => { space = false; });
  root.addEventListener('pointerdown', event => {
    if (pointer !== null || event.button > 1) return;
    event.preventDefault();
    const pan = space || event.button === 1;
    root.focus({ preventScroll: true });
    const point = docPoint(event);
    pointer = event.pointerId;
    try { root.setPointerCapture(pointer); } catch { /* synthetic event */ }
    const hit = !pan && hitTest(state.doc, point.x, point.y);
    if (!hit) {
      state.panning = { x: event.clientX, y: event.clientY, panX: view.panX, panY: view.panY, pan };
    } else if (hit.port) {
      state.connecting = { node: hit.node, port: hit.port, side: hit.side, x: point.x, y: point.y };
    } else {
      select(hit.node.id, event.shiftKey, false);
      state.dragging = { node: hit.node, x: point.x, y: point.y, start: { ...hit.node.position } };
    }
  });

  root.addEventListener('pointermove', event => {
    if (pointer !== event.pointerId) return;
    const point = docPoint(event);
    const drag = state.dragging;
    if (drag) {
      const dx = point.x - drag.x, dy = point.y - drag.y;
      if (!drag.moved && Math.hypot(dx, dy) * view.zoom < CLICK_SLOP) return;
      drag.moved = true;
      drag.node.position = { x: drag.start.x + dx, y: drag.start.y + dy };
      drawNode(drag.node);
      drawEdgesOf([drag.node.id]);
    } else if (state.connecting) {
      Object.assign(state.connecting, point);
      drawOverlay();
    } else if (state.panning) {
      view.panX = state.panning.panX + event.clientX - state.panning.x;
      view.panY = state.panning.panY + event.clientY - state.panning.y;
      applyView();
    }
  });

  function finish(event) {
    if (pointer !== event.pointerId) return;
    pointer = null;
    const { dragging, connecting, panning } = state;
    state.dragging = state.connecting = state.panning = null;
    drawOverlay();
    if (event.type !== 'pointerup') {
      if (dragging?.moved) {
        dragging.node.position = dragging.start;
        drawNode(dragging.node);
        drawEdgesOf([dragging.node.id]);
      }
      return;
    }
    if (dragging?.moved) {
      pushUndo({ kind: 'move', id: dragging.node.id, ...dragging.start });
      renderViewport(true);
      handlers.onChange('Moved a step');
    } else if (dragging) {
      if (event.pointerType === 'touch') readSelection();
      focus(dragging.node.id);
      handlers.onTap?.(event.pointerType);
    } else if (connecting) {
      const point = docPoint(event);
      const hit = hitTest(state.doc, point.x, point.y);
      if (!hit || hit.node === connecting.node || !hit.port || hit.side === connecting.side) return;
      const output = connecting.side === 'out' ? connecting : hit;
      const input = connecting.side === 'out' ? hit : connecting;
      wire(input.node.id, input.port, output.node.id, output.port);
    } else if (panning && !panning.pan && Math.hypot(event.clientX - panning.x, event.clientY - panning.y) < CLICK_SLOP) {
      select(null);
    }
  }

  for (const type of ['pointerup', 'pointercancel', 'lostpointercapture']) root.addEventListener(type, finish);

  root.addEventListener('wheel', (event) => {
    event.preventDefault();
    const box = root.getBoundingClientRect();
    const before = { x: (event.clientX - box.left - view.panX) / view.zoom, y: (event.clientY - box.top - view.panY) / view.zoom };
    view.zoom = Math.max(0.3, Math.min(2.2, view.zoom * (event.deltaY < 0 ? 1.1 : 1 / 1.1)));
    view.panX = event.clientX - box.left - before.x * view.zoom;
    view.panY = event.clientY - box.top - before.y * view.zoom;
    applyView();
  }, { passive: false });

  function wire(id, port, from, output = 'rows') {
    const old = state.doc.edges.find(edge => edge.to === id && edge.to_port === port);
    if (from === id || (old?.from || '') === from) return;
    pushUndo(topology());
    if (from) connect(state.doc, from, output, id, port);
    else state.doc.edges = state.doc.edges.filter(edge => edge !== old);
    drawAll();
    select(id);
    handlers.onChange(from ? 'Connected two steps' : 'Disconnected input');
  }

  // ---- placing -------------------------------------------------------

  // place drops a new step. When a step is selected and both ends are
  // free, the new step is wired to it: connecting up is the next thing a
  // person wants, and asking for a second gesture to get it is a tax.
  function place(kindName, left, top, fields = {}) {
    const spot = clearOf(left, top);
    const node = makeNode(kindName, spot.left, spot.top);
    Object.assign(node.fields, fields);
    pushUndo(topology());
    const previous = state.selected ? nodeById(state.doc, state.selected) : lastWithFreeOutput();
    state.doc.nodes.push(node);
    const port = freeInput(state.doc, node);
    if (previous && port && hasOutput(previous)) {
      connect(state.doc, previous.id, outputPorts(previous)[0].name, node.id, port);
    }
    drawAll();
    select(node.id);
    handlers.onChange('Added ' + kindOf(kindName).label);
    return node;
  }

  // tidy lays the steps out in columns, one column per distance from a
  // source, in the order rows flow. A pipeline built by dragging ends up
  // wherever the hand went; one button puts it back in reading order,
  // and Ctrl+Z puts it back the way it was.
  function tidy() {
    if (!state.doc.nodes.length) return;
    pushUndo({ kind: 'layout', places: state.doc.nodes.map((node) =>
      ({ id: node.id, x: node.position.x, y: node.position.y })) });
    const ids = stepOrder();
    const depth = layers(ids);
    const taken = new Map();
    for (const id of ids) {
      const column = depth.get(id) || 0;
      const row = taken.get(column) || 0;
      taken.set(column, row + 1);
      const node = nodes.get(id);
      node.position.x = 60 + column * (NODE_WIDTH + 72);
      node.position.y = 60 + row * (NODE_HEIGHT + 56);
    }
    drawAll();
    fitView(); // the point of tidying is to see the whole thing
    handlers.onChange('tidied the canvas');
  }

  function layers(ids) {
    const inputs = new Map(state.doc.nodes.map((node) => [node.id, []]));
    for (const edge of state.doc.edges) {
      if (inputs.has(edge.to)) inputs.get(edge.to).push(edge.from);
    }
    const depth = new Map();
    for (const id of ids) {
      const feeding = inputs.get(id) || [];
      depth.set(id, feeding.length
        ? Math.max(...feeding.map((from) => (depth.get(from) ?? 0) + 1))
        : 0);
    }
    return depth;
  }

  // homeView puts the start of the pipeline at the top left, at full
  // size. It is what a canvas opens on: fitting a long pipeline into the
  // canvas shrinks the text past reading, and a person opening a
  // pipeline wants to read the first step, not survey the whole thing.
  // The Fit button is there for surveying.
  function homeView() {
    if (!state.doc.nodes.length) return;
    const box = root.getBoundingClientRect();
    if (box.width < 1 || box.height < 1) {
      if (!destroyed) requestAnimationFrame(homeView);
      return;
    }
    const left = Math.min(...state.doc.nodes.map((node) => node.position.x));
    const top = Math.min(...state.doc.nodes.map((node) => node.position.y));
    view.zoom = 1;
    view.panX = 40 - left;
    view.panY = 40 - top;
    applyView();
  }

  // Return from the Fit overview without making the user pinch or pan.
  function readSelection() {
    const node = nodes.get(state.selected);
    if (!node || view.zoom >= 1) return;
    view.zoom = 1;
    view.panX = (root.clientWidth - NODE_WIDTH) / 2 - node.position.x;
    view.panY = (root.clientHeight - NODE_HEIGHT) / 2 - node.position.y;
    applyView();
  }

  // fitView centres the whole pipeline in the canvas.
  function fitView() {
    if (!state.doc.nodes.length) return;
    const box = root.getBoundingClientRect();
    // A page fits its canvas while it is building it, before the router
    // has put it on screen, so the canvas has no size yet. Wait a frame
    // rather than centring on a box of nothing, which leaves every step
    // above the top edge.
    if (box.width < 1 || box.height < 1) {
      if (!destroyed) requestAnimationFrame(fitView);
      return;
    }
    const left = Math.min(...state.doc.nodes.map((node) => node.position.x));
    const right = Math.max(...state.doc.nodes.map((node) => node.position.x + NODE_WIDTH));
    const top = Math.min(...state.doc.nodes.map((node) => node.position.y));
    const bottom = Math.max(...state.doc.nodes.map((node) => node.position.y + NODE_HEIGHT));
    const zoom = Math.min(1.2,
      (box.width - 80) / Math.max(1, right - left),
      (box.height - 80) / Math.max(1, bottom - top));
    view.zoom = Math.max(0.3, zoom);
    view.panX = (box.width - (right - left) * view.zoom) / 2 - left * view.zoom;
    view.panY = (box.height - (bottom - top) * view.zoom) / 2 - top * view.zoom;
    applyView();
  }

  function clearOf(left, top) {
    const margin = 16;
    for (let tries = 0; tries <= state.doc.nodes.length; tries++) {
      const clash = state.doc.nodes.some((other) =>
        Math.abs(other.position.x - left) < NODE_WIDTH + margin &&
        Math.abs(other.position.y - top) < NODE_HEIGHT + margin);
      if (!clash) break;
      top += NODE_HEIGHT + margin;
    }
    return { left, top };
  }

  function lastWithFreeOutput() {
    const ids = stepOrder();
    for (let index = ids.length - 1; index >= 0; index--) {
      const node = nodes.get(ids[index]);
      if (node && hasOutput(node) && !incident.get(node.id)?.some(({ edge }) => edge.from === node.id)) return node;
    }
    return null;
  }

  // ---- selection, undo, keyboard -------------------------------------

  function select(id, extend = false, reveal = true) {
    if (!extend) {
      for (const key of selection) nodeParts.get(key)?.group.classList.remove('ed-selected');
      selection.clear();
    }
    if (id) {
      selection.add(id);
      nodeParts.get(id)?.group.classList.add('ed-selected');
    }
    state.selected = id;
    if (id && reveal) bringIntoView(nodes.get(id));
    handlers.onSelect(id);
  }

  // bringIntoView pans until the picked step is on screen. The panel on
  // the right edits whichever step is picked, and editing a step you
  // cannot see is editing blind.
  function bringIntoView(node) {
    const box = root.getBoundingClientRect();
    if (box.width < 1) return;
    const margin = 24;
    const left = node.position.x * view.zoom + view.panX;
    const top = node.position.y * view.zoom + view.panY;
    const right = left + NODE_WIDTH * view.zoom;
    const bottom = top + NODE_HEIGHT * view.zoom;
    let movedX = 0;
    let movedY = 0;
    if (left < margin) movedX = margin - left;
    else if (right > box.width - margin) movedX = box.width - margin - right;
    if (top < margin) movedY = margin - top;
    else if (bottom > box.height - margin) movedY = box.height - margin - bottom;
    if (!movedX && !movedY) return;
    view.panX += movedX;
    view.panY += movedY;
    applyView();
  }

  function pushUndo(entry) {
    state.undo.push(entry);
    state.redo.length = 0;
    if (state.undo.length > 200) state.undo.shift();
  }

  // Only the topology changes in a structural edit. Keep the original
  // order and references so undo restores replaced wires, including any
  // bridges made on deletion. Positions and fields have separate entries.
  function topology() {
    return { kind: 'graph', nodes: state.doc.nodes.slice(), edges: state.doc.edges.slice(),
      selected: state.selected, selection: [...selection] };
  }

  function applyInverse(entry, stack) {
    const node = nodes.get(entry.id);
    switch (entry.kind) {
      case 'move':
        stack.push({ kind: 'move', id: entry.id, ...node.position });
        node.position = { x: entry.x, y: entry.y };
        drawNode(node);
        drawEdgesOf([node.id]);
        bringIntoView(node);
        break;
      case 'graph': {
        stack.push(topology());
        const hadFocus = root.contains(document.activeElement);
        state.doc.nodes = entry.nodes;
        state.doc.edges = entry.edges;
        state.selected = entry.selected;
        selection.clear();
        for (const id of entry.selection) selection.add(id);
        drawAll();
        handlers.onSelect(state.selected);
        if (hadFocus) focus(state.selected);
        else if (state.selected) bringIntoView(nodes.get(state.selected));
        break;
      }
      case 'layout': {
        stack.push({ kind: 'layout', places: state.doc.nodes.map(node => ({ id: node.id, ...node.position })) });
        for (const place of entry.places) nodes.get(place.id).position = { x: place.x, y: place.y };
        drawAll();
        if (state.selected) bringIntoView(nodes.get(state.selected));
        else homeView();
        break;
      }
      case 'field':
        stack.push({ kind: 'field', id: entry.id, field: entry.field, value: node.fields[entry.field] });
        if (entry.value === undefined) delete node.fields[entry.field];
        else node.fields[entry.field] = entry.value;
        drawNode(node);
        handlers.onSelect(state.selected);
        break;
    }
  }

  function undo() {
    if (!state.undo.length || pointer !== null) return false;
    applyInverse(state.undo.pop(), state.redo);
    handlers.onChange('Undo');
    return true;
  }

  function redo() {
    if (!state.redo.length || pointer !== null) return false;
    applyInverse(state.redo.pop(), state.undo);
    handlers.onChange('Redo');
    return true;
  }

  function deleteSelected() {
    if (!selection.size || pointer !== null) return;
    pushUndo(topology());
    for (const id of selection) removeNode(state.doc, id, { rejoin: true });
    select(null);
    drawAll();
    root.focus({ preventScroll: true });
    handlers.onChange('Deleted selection');
  }

  let clipboard = null;
  function copy() {
    if (!selection.size) return;
    clipboard = structuredClone({
      nodes: state.doc.nodes.filter(node => selection.has(node.id)),
      edges: state.doc.edges.filter(edge => selection.has(edge.from) && selection.has(edge.to)),
    });
    handlers.onStatus?.('Copied ' + clipboard.nodes.length + (selection.size === 1 ? ' step' : ' steps'));
  }

  function paste() {
    if (!clipboard || pointer !== null) return;
    pushUndo(topology());
    const pasted = structuredClone(clipboard);
    const ids = new Map();
    selection.clear();
    for (const node of pasted.nodes) {
      const original = node.id;
      node.id = newNodeId();
      ids.set(original, node.id);
      const spot = clearOf(node.position.x + 32, node.position.y + NODE_HEIGHT + 32);
      node.position = { x: spot.left, y: spot.top };
      selection.add(node.id);
      state.doc.nodes.push(node);
    }
    for (const edge of pasted.edges) state.doc.edges.push({ ...edge, from: ids.get(edge.from), to: ids.get(edge.to) });
    state.selected = pasted.nodes[0].id;
    drawAll();
    handlers.onSelect(state.selected);
    focus(state.selected);
    handlers.onChange('Pasted selection');
  }

  function focus(id, extend = false) {
    const node = nodes.get(id);
    if (node) {
      if (state.selected !== id) select(id, extend);
      else bringIntoView(node);
    }
    (nodeParts.get(id)?.group || root).focus({ preventScroll: true });
  }

  function navigate(event) {
    const key = event.key;
    const current = nodes.get(state.selected);
    let next;
    if (key === 'Tab') {
      const ids = stepOrder();
      const at = ids.indexOf(state.selected);
      next = ids[event.shiftKey ? at - 1 : at + 1];
      if (!next) return; // let Tab leave the canvas at either end
    } else if (!current) next = stepOrder()[0];
    else if (event.altKey) {
      const distance = event.shiftKey ? 40 : 8;
      pushUndo({ kind: 'move', id: current.id, ...current.position });
      current.position.x += key === 'ArrowRight' ? distance : key === 'ArrowLeft' ? -distance : 0;
      current.position.y += key === 'ArrowDown' ? distance : key === 'ArrowUp' ? -distance : 0;
      drawEdgesOf([current.id]);
      drawNode(current);
      bringIntoView(current);
      handlers.onChange('Moved a step');
    } else if (key === 'ArrowLeft' || key === 'ArrowRight') {
      const [from, to] = key === 'ArrowRight' ? ['from', 'to'] : ['to', 'from'];
      next = incident.get(current.id)?.find(({ edge }) => edge[from] === current.id)?.edge[to];
    } else {
      const ids = stepOrder();
      const depth = depths ??= layers(ids);
      const peers = ids.filter(id => depth.get(id) === depth.get(current.id))
        .sort((left, right) => nodes.get(left).position.y - nodes.get(right).position.y);
      next = peers[peers.indexOf(current.id) + (key === 'ArrowUp' ? -1 : 1)];
    }
    event.preventDefault();
    if (next) focus(next, event.shiftKey && key !== 'Tab');
  }

  root.addEventListener('keydown', event => {
    if (pointer !== null) return;
    if (event.code === 'Space') { event.preventDefault(); space = true; return; }
    if (event.key === 'Tab' || event.key.startsWith('Arrow')) return navigate(event);
    if (event.key === 'Enter') { event.preventDefault(); handlers.onOpenPanel(state.selected); return; }
    if (event.key === 'Escape') { select(null); focus(); return; }
    if (event.key === 'Delete' || event.key === 'Backspace') { event.preventDefault(); deleteSelected(); return; }
    if (event.ctrlKey || event.metaKey) {
      const command = { c: copy, v: paste, z: event.shiftKey ? redo : undo }[event.key.toLowerCase()];
      if (command) { event.preventDefault(); command(); }
    }
  });

  return {
    state,
    root,
    draw: drawAll,
    drawNode, drawEdgesOf, applyView,
    select,
    place,
    undo,
    redo,
    deleteSelected,
    focus, wire, copy, paste,
    // Follow the same order as Tab without scanning a large graph on each click.
    adjacent(offset) {
      const ids = stepOrder();
      positions ??= new Map(ids.map((id, index) => [id, index]));
      return ids[(positions.get(state.selected) ?? -1) + offset];
    },
    destroy() { destroyed = true; resize.disconnect(); },
    setDecisions(decisions) {
      const previous = state.decisions;
      state.decisions = decisions;
      for (const { node } of nodeParts.values()) {
        if (previous.has(node.id) || decisions.has(node.id)) drawNode(node);
      }
    },
    setValidation(result) {
      state.validation = result;
      problems.clear();
      for (const problem of result?.problems || []) {
        if (!problems.has(problem.node)) problems.set(problem.node, []);
        problems.get(problem.node).push(problem);
      }
      for (const { node } of nodeParts.values()) drawNode(node);
    },
    setDocument(next) {
      state.doc = next;
      selection.clear();
      state.validation = null;
      problems.clear();
      state.decisions.clear();
      state.selected = null;
      state.undo.length = 0;
      state.redo.length = 0;
      drawAll();
    },
    changeOutput(id, kind) {
      const current = nodes.get(id);
      const outputs = ['streaming_table', 'materialized_view'];
      if (!outputs.includes(current?.kind) || !outputs.includes(kind) || current.kind === kind || !kindOf(kind)) return;
      pushUndo(topology());
      state.doc.nodes = state.doc.nodes.map(step => step === current ? { ...current, kind } : step);
      drawAll();
      select(id);
      handlers.onChange('Changed output to ' + kindOf(kind).label);
    },
    recordField(id, field, previousValue, isolated = false) {
      const last = state.undo.at(-1);
      const now = performance.now();
      if (!isolated && !last?.isolated && last?.kind === 'field' && last.id === id && last.field === field && now - last.time < 400 && !state.redo.length) {
        last.time = now;
      } else pushUndo({ kind: 'field', id, field, value: previousValue, isolated, time: now });
    },
    readSelection,
    fit: fitView,
    home: homeView,
    tidy,
  };
}

function clip(text, max) {
  const value = String(text == null ? '' : text);
  return value.length <= max ? value : value.slice(0, max - 1) + '…';
}
