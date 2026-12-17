// The canvas: one <g> per step, one <path> per connection, one transform
// for pan and zoom. SVG, for the reasons the design gives (§13.2): a step
// has to be a real element so it can take keyboard focus and announce its
// own errors, and the dashboard already draws its graphs this way.

import { s, label, DECISION_LABEL } from '../util.js';
import {
  NODE_WIDTH, NODE_HEIGHT, PORT_RADIUS, kindOf, inputPorts, outputPorts,
  portPosition, edgePoints, curve, hitTest, nodeById, summary, order,
  connect, removeNode, makeNode, freeInput, hasOutput, edgeId,
} from './model.js';

const CLICK_SLOP = 4; // pixels of movement that still count as a click

export function createCanvas(host, doc, handlers) {
  const view = { panX: 40, panY: 20, zoom: 1 };
  const nodeParts = new Map();
  const edgeParts = new Map();
  const state = {
    doc,
    view,
    selected: null,
    dragging: null,
    connecting: null,
    panning: null,
    placing: null,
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
      s('path', { d: 'M0 0 L8 4 L0 8 z', fill: 'var(--border-strong)' })));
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
    const group = s('g', { class: 'ed-node', tabindex: '0', role: 'button',
      'data-node': node.id, 'data-kind': node.kind });
    group.addEventListener('focus', () => select(node.id));
    const box = s('rect', { class: 'ed-box', width: NODE_WIDTH, height: NODE_HEIGHT, rx: 9 });
    const stripe = s('rect', { class: 'ed-stripe ed-group-' + kind.group, width: 4, height: NODE_HEIGHT, rx: 2 });
    const title = s('text', { class: 'ed-title', x: 16, y: 23 });
    const detail = s('text', { class: 'ed-detail', x: 16, y: 41 });
    const badge = s('text', { class: 'ed-badge', x: 16, y: 59 });
    group.append(box, stripe, title, detail, badge);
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
    nodeParts.set(node.id, { group, title, detail, badge, inputs });
    return group;
  }

  function drawAll() {
    nodeParts.clear();
    edgeParts.clear();
    const edges = document.createDocumentFragment();
    for (const edge of state.doc.edges) {
      const points = edgePoints(state.doc, edge);
      if (!points) continue;
      const path = s('path', { class: 'ed-edge', d: curve(points), 'marker-end': 'url(#ed-arrow)' });
      edgeParts.set(edge.from + ':' + edge.from_port + '->' + edge.to + ':' + edge.to_port, path);
      edges.append(path);
    }
    edgeLayer.replaceChildren(edges);
    const nodes = document.createDocumentFragment();
    for (const node of state.doc.nodes) nodes.append(buildNode(node));
    nodeLayer.replaceChildren(nodes);
    for (const node of state.doc.nodes) drawNode(node);
    applyView();
  }

  function drawNode(node) {
    let parts = nodeParts.get(node.id);
    if (!parts) { nodeLayer.append(buildNode(node)); parts = nodeParts.get(node.id); }
    const kind = kindOf(node.kind) || { label: node.kind };
    parts.group.setAttribute('transform', `translate(${node.position.x} ${node.position.y})`);
    parts.title.textContent = kind.label;
    parts.detail.textContent = clip(summary(node), 26);
    const found = state.validation && state.validation.nodes[node.id];
    const problem = firstProblem(node.id);
    const classes = ['ed-node'];
    if (node.id === state.selected) classes.push('ed-selected');
    if (found) classes.push('ed-state-' + found.state);
    parts.group.setAttribute('class', classes.join(' '));
    // An open port on a step with several inputs is drawn as waiting for
    // a line; with one input the step's own state already says so.
    for (const { port, circle } of parts.inputs) {
      const open = parts.inputs.length > 1 &&
        !state.doc.edges.some((edge) => edge.to === node.id && edge.to_port === port.name);
      circle.setAttribute('class', 'ed-port ed-port-in' + (open ? ' ed-port-open' : ''));
    }
    const decision = state.decisions.get(node.id);
    const changed = decision && decision !== 'unchanged' && !problem && found?.state !== 'blocked';
    parts.badge.setAttribute('class', changed ? 'ed-badge ed-decision dec-' + decision : 'ed-badge');
    if (problem) {
      parts.badge.textContent = (problem.severity === 'error' ? '▲ ' : '● ') + clip(problem.message, 28);
    } else if (found && found.state === 'blocked') {
      parts.badge.textContent = 'waiting for an earlier step';
    } else if (changed) {
      parts.badge.textContent = label(DECISION_LABEL, decision);
    } else if (found && found.state === 'ok') {
      parts.badge.textContent = found.columns.length + ' columns';
    } else {
      parts.badge.textContent = '';
    }
    parts.group.setAttribute('aria-label', ariaLabel(node, kind, found, problem));
  }

  function ariaLabel(node, kind, found, problem) {
    const parts = [kind.label, summary(node)];
    if (problem) parts.push('1 problem: ' + problem.message);
    else if (found && found.state === 'ok') parts.push(found.columns.length + ' columns out');
    else if (found && found.state === 'blocked') parts.push('blocked by an earlier step');
    const decision = state.decisions.get(node.id);
    if (decision) parts.push(label(DECISION_LABEL, decision));
    return parts.join(', ');
  }

  function firstProblem(id) {
    if (!state.validation) return null;
    return state.validation.problems.find((problem) => problem.node === id) || null;
  }

  function drawEdgesOf(ids) {
    for (const edge of state.doc.edges) {
      if (!ids.includes(edge.from) && !ids.includes(edge.to)) continue;
      const path = edgeParts.get(edge.from + ':' + edge.from_port + '->' + edge.to + ':' + edge.to_port);
      const points = edgePoints(state.doc, edge);
      if (path && points) path.setAttribute('d', curve(points));
    }
  }

  function applyView() {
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

  root.addEventListener('pointerdown', (event) => {
    root.focus({ preventScroll: true });
    const point = docPoint(event);
    if (state.placing) { place(state.placing, point.x - NODE_WIDTH / 2, point.y - NODE_HEIGHT / 2); return; }
    const hit = hitTest(state.doc, point.x, point.y);
    if (!hit) {
      select(null);
      state.panning = { x: event.clientX, y: event.clientY, panX: view.panX, panY: view.panY };
      capture(event);
      return;
    }
    if (hit.port) {
      state.connecting = { node: hit.node, port: hit.port, side: hit.side, x: point.x, y: point.y };
      capture(event);
      return;
    }
    select(hit.node.id);
    state.dragging = { node: hit.node, dx: point.x - hit.node.position.x, dy: point.y - hit.node.position.y,
      startX: hit.node.position.x, startY: hit.node.position.y };
    capture(event);
  });

  root.addEventListener('pointermove', (event) => {
    if (state.dragging) {
      const point = docPoint(event);
      const node = state.dragging.node;
      node.position.x = point.x - state.dragging.dx;
      node.position.y = point.y - state.dragging.dy;
      drawNode(node);
      drawEdgesOf([node.id]);
      return;
    }
    if (state.connecting) {
      const point = docPoint(event);
      state.connecting.x = point.x;
      state.connecting.y = point.y;
      drawOverlay();
      return;
    }
    if (state.panning) {
      view.panX = state.panning.panX + (event.clientX - state.panning.x);
      view.panY = state.panning.panY + (event.clientY - state.panning.y);
      applyView();
    }
  });

  root.addEventListener('pointerup', (event) => {
    if (state.dragging) {
      const node = state.dragging.node;
      const moved = Math.abs(node.position.x - state.dragging.startX) > CLICK_SLOP ||
        Math.abs(node.position.y - state.dragging.startY) > CLICK_SLOP;
      if (moved) {
        pushUndo({ kind: 'move', id: node.id, x: state.dragging.startX, y: state.dragging.startY });
        handlers.onChange('moved a step');
      }
      state.dragging = null;
    } else if (state.connecting) {
      const point = docPoint(event);
      const hit = hitTest(state.doc, point.x, point.y);
      if (hit && hit.node.id !== state.connecting.node.id) wire(state.connecting, hit);
      state.connecting = null;
      drawOverlay();
    }
    state.panning = null;
  });

  root.addEventListener('wheel', (event) => {
    event.preventDefault();
    const box = root.getBoundingClientRect();
    const before = { x: (event.clientX - box.left - view.panX) / view.zoom, y: (event.clientY - box.top - view.panY) / view.zoom };
    view.zoom = Math.max(0.3, Math.min(2.2, view.zoom * (event.deltaY < 0 ? 1.1 : 1 / 1.1)));
    view.panX = event.clientX - box.left - before.x * view.zoom;
    view.panY = event.clientY - box.top - before.y * view.zoom;
    applyView();
  }, { passive: false });

  function capture(event) {
    try { root.setPointerCapture(event.pointerId); } catch { /* a synthetic pointer has nothing to capture */ }
  }

  function wire(from, hit) {
    const outSide = from.side === 'out' ? from : hit;
    const inSide = from.side === 'out' ? hit : from;
    if (!outSide.port || !inSide.port || outSide.side === inSide.side) return;
    const edge = connect(state.doc, outSide.node.id, outSide.port, inSide.node.id, inSide.port);
    if (!edge) return;
    pushUndo({ kind: 'connect', edge });
    drawAll();
    handlers.onChange('connected two steps');
  }

  // ---- placing -------------------------------------------------------

  // place drops a new step. When a step is selected and both ends are
  // free, the new step is wired to it: connecting up is the next thing a
  // person wants, and asking for a second gesture to get it is a tax.
  function place(kindName, left, top) {
    const spot = clearOf(left, top);
    const node = makeNode(kindName, spot.left, spot.top);
    state.doc.nodes.push(node);
    const previous = state.selected ? nodeById(state.doc, state.selected) : lastWithFreeOutput();
    let autoWired = null;
    const port = freeInput(state.doc, node);
    if (previous && port && hasOutput(previous)) {
      autoWired = connect(state.doc, previous.id, outputPorts(previous)[0].name, node.id, port);
    }
    pushUndo({ kind: 'add', node, edge: autoWired });
    state.placing = null;
    drawAll();
    select(node.id);
    handlers.onChange('added a ' + (kindOf(kindName) || {}).label);
    return node;
  }

  // clearOf slides a dropped step down until it is not on top of one
  // that is already there. Dropping a step onto another hides both, and
  // the person who did it cannot see what they have made.
  // tidy lays the steps out in columns, one column per distance from a
  // source, in the order rows flow. A pipeline built by dragging ends up
  // wherever the hand went; one button puts it back in reading order,
  // and Ctrl+Z puts it back the way it was.
  function tidy() {
    if (!state.doc.nodes.length) return;
    pushUndo({ kind: 'layout', places: state.doc.nodes.map((node) =>
      ({ id: node.id, x: node.position.x, y: node.position.y })) });
    const inputs = new Map(state.doc.nodes.map((node) => [node.id, []]));
    for (const edge of state.doc.edges) {
      if (inputs.has(edge.to)) inputs.get(edge.to).push(edge.from);
    }
    const depth = new Map();
    for (const id of order(state.doc)) {
      const feeding = inputs.get(id) || [];
      depth.set(id, feeding.length
        ? Math.max(...feeding.map((from) => (depth.get(from) ?? 0) + 1))
        : 0);
    }
    const taken = new Map();
    for (const id of order(state.doc)) {
      const column = depth.get(id) || 0;
      const row = taken.get(column) || 0;
      taken.set(column, row + 1);
      const node = nodeById(state.doc, id);
      node.position.x = 60 + column * (NODE_WIDTH + 72);
      node.position.y = 60 + row * (NODE_HEIGHT + 56);
    }
    drawAll();
    fitView(); // the point of tidying is to see the whole thing
    handlers.onChange('tidied the canvas');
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
      requestAnimationFrame(homeView);
      return;
    }
    const left = Math.min(...state.doc.nodes.map((node) => node.position.x));
    const top = Math.min(...state.doc.nodes.map((node) => node.position.y));
    view.zoom = 1;
    view.panX = 40 - left;
    view.panY = 40 - top;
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
      requestAnimationFrame(fitView);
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
    for (let tries = 0; tries < 40; tries++) {
      const clash = state.doc.nodes.some((other) =>
        Math.abs(other.position.x - left) < NODE_WIDTH + margin &&
        Math.abs(other.position.y - top) < NODE_HEIGHT + margin);
      if (!clash) break;
      top += NODE_HEIGHT + margin;
    }
    return { left, top };
  }

  function lastWithFreeOutput() {
    const ids = order(state.doc);
    for (let index = ids.length - 1; index >= 0; index--) {
      const node = nodeById(state.doc, ids[index]);
      if (node && hasOutput(node) && !state.doc.edges.some((edge) => edge.from === node.id)) return node;
    }
    return null;
  }

  // ---- selection, undo, keyboard -------------------------------------

  function select(id) {
    const previous = state.selected;
    state.selected = id;
    if (previous) { const node = nodeById(state.doc, previous); if (node) drawNode(node); }
    if (id) {
      const node = nodeById(state.doc, id);
      if (node) { drawNode(node); bringIntoView(node); }
    }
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

  function applyInverse(entry, stack) {
    switch (entry.kind) {
      case 'move': {
        const node = nodeById(state.doc, entry.id);
        if (!node) return;
        stack.push({ kind: 'move', id: entry.id, x: node.position.x, y: node.position.y });
        node.position.x = entry.x; node.position.y = entry.y;
        drawNode(node); drawEdgesOf([node.id]);
        break;
      }
      case 'add': {
        const taken = removeNode(state.doc, entry.node.id, { rejoin: !!entry.rejoin });
        stack.push({ kind: 'delete', node: entry.node, edges: taken.edges, bridged: taken.bridged });
        if (state.selected === entry.node.id) select(null);
        drawAll();
        break;
      }
      case 'delete': {
        const bridged = entry.bridged || [];
        state.doc.edges = state.doc.edges.filter((edge) => !bridged.some((added) => edgeId(added) === edgeId(edge)));
        state.doc.nodes.push(entry.node);
        for (const edge of entry.edges) state.doc.edges.push(edge);
        stack.push({ kind: 'add', node: entry.node, rejoin: bridged.length > 0 });
        drawAll();
        break;
      }
      case 'connect': {
        state.doc.edges = state.doc.edges.filter((edge) =>
          !(edge.from === entry.edge.from && edge.to === entry.edge.to && edge.to_port === entry.edge.to_port));
        stack.push({ kind: 'disconnect', edge: entry.edge });
        drawAll();
        break;
      }
      case 'disconnect': {
        state.doc.edges.push(entry.edge);
        stack.push({ kind: 'connect', edge: entry.edge });
        drawAll();
        break;
      }
      case 'layout': {
        stack.push({ kind: 'layout', places: state.doc.nodes.map((node) =>
          ({ id: node.id, x: node.position.x, y: node.position.y })) });
        for (const place of entry.places) {
          const node = nodeById(state.doc, place.id);
          if (node) { node.position.x = place.x; node.position.y = place.y; }
        }
        drawAll();
        break;
      }
      case 'field': {
        const node = nodeById(state.doc, entry.id);
        if (!node) return;
        stack.push({ kind: 'field', id: entry.id, field: entry.field, value: node.fields[entry.field] || '' });
        node.fields[entry.field] = entry.value;
        drawNode(node);
        handlers.onSelect(state.selected);
        break;
      }
    }
  }

  function undo() {
    const entry = state.undo.pop();
    if (!entry) return false;
    applyInverse(entry, state.redo);
    handlers.onChange('undo');
    return true;
  }

  function redo() {
    const entry = state.redo.pop();
    if (!entry) return false;
    applyInverse(entry, state.undo);
    handlers.onChange('redo');
    return true;
  }

  function deleteSelected() {
    if (!state.selected) return;
    const taken = removeNode(state.doc, state.selected, { rejoin: true });
    if (!taken.node) return;
    pushUndo({ kind: 'delete', node: taken.node, edges: taken.edges, bridged: taken.bridged });
    // The step being deleted usually holds the focus, and taking it off
    // the page drops the focus onto the page itself, where Ctrl+Z, the
    // next key a person presses, does nothing. Keep it on the canvas.
    const hadFocus = root.contains(document.activeElement);
    select(null);
    drawAll();
    if (hadFocus) root.focus({ preventScroll: true });
    handlers.onChange(taken.bridged.length ? 'deleted a step and joined the steps either side of it' : 'deleted a step');
  }

  function step(delta) {
    const ids = order(state.doc);
    if (!ids.length) return;
    const at = ids.indexOf(state.selected);
    const next = ids[(at + delta + ids.length + (at < 0 ? 1 : 0)) % ids.length];
    nodeParts.get(next)?.group.focus({ preventScroll: true });
  }

  root.addEventListener('keydown', (event) => {
    if (['ArrowLeft', 'ArrowUp', 'ArrowRight', 'ArrowDown'].includes(event.key)) {
      event.preventDefault();
      step(event.key === 'ArrowLeft' || event.key === 'ArrowUp' ? -1 : 1);
      return;
    }
    if (event.key === 'Enter') { event.preventDefault(); handlers.onOpenPanel(state.selected); return; }
    if (event.key === 'Delete' || event.key === 'Backspace') { event.preventDefault(); deleteSelected(); return; }
    if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === 'z') {
      event.preventDefault();
      if (event.shiftKey) redo(); else undo();
    }
  });

  return {
    state,
    root,
    draw: drawAll,
    drawNode,
    select,
    arm(kindName) { state.placing = kindName; },
    place,
    undo,
    redo,
    deleteSelected,
    focus(id) { (nodeParts.get(id)?.group || root).focus({ preventScroll: true }); },
    setDecisions(decisions) {
      const previous = state.decisions;
      state.decisions = decisions;
      for (const node of state.doc.nodes) {
        if (previous.has(node.id) || decisions.has(node.id)) drawNode(node);
      }
    },
    setValidation(result) {
      state.validation = result;
      for (const node of state.doc.nodes) drawNode(node);
    },
    setDocument(next) {
      state.doc = next;
      doc = next;
      state.selected = null;
      state.undo.length = 0;
      state.redo.length = 0;
      drawAll();
    },
    recordField(id, field, previousValue) { pushUndo({ kind: 'field', id, field, value: previousValue }); },
    fit: fitView,
    home: homeView,
    tidy,
  };
}

function clip(text, max) {
  const value = String(text == null ? '' : text);
  return value.length <= max ? value : value.slice(0, max - 1) + '…';
}
