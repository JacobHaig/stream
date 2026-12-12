// The shell the three canvas prototypes share: the toolbar, the
// configuration panel, and every pointer and keyboard interaction. Only
// drawing differs between prototypes, so everything here is written once
// and each renderer is handed the same events.
//
// A renderer must provide:
//   mount(host, graph, viewport)   build whatever it draws into
//   renderAll()                    draw the whole graph
//   renderNode(node)               one node moved, changed or was selected
//   renderEdges(nodeIds)           the edges touching these nodes moved
//   renderOverlay(state)           the in-progress connection, if any
//   setViewport(viewport)          pan and zoom changed
//   hitTest(graphX, graphY)        {node, port, side} or null
//   destroy()

import { NODE_KINDS, makeGraph, makeNode, makeEdge, nodeById, validate, validateNode } from './model.js';

// capture and release ignore a pointer id the browser does not know about,
// which is what a synthetic event from the self-test has.
function capture(host, event) {
  try {
    host.setPointerCapture(event.pointerId);
  } catch (ignored) {
    // a synthetic pointer: there is nothing to capture
  }
}

function release(host, event) {
  try {
    release(host, event);
  } catch (ignored) {
    // as above
  }
}

export function startApp(renderer, options = {}) {
  const host = document.getElementById('canvas-host');
  const panel = document.getElementById('panel');
  const status = document.getElementById('status');
  const viewport = { panX: 0, panY: 0, zoom: 1 };
  const graph = makeGraph(options.nodes || 24);

  const state = {
    graph,
    viewport,
    renderer,
    selected: null,
    dragging: null,
    connecting: null,
    placing: null,
    undoStack: [],
    redoStack: [],
  };

  renderer.mount(host, graph, viewport);
  renderer.renderAll();
  updateStatus();

  // ---------------------------------------------------------------- pointer

  function graphPoint(event) {
    const box = host.getBoundingClientRect();
    return {
      x: (event.clientX - box.left - viewport.panX) / viewport.zoom,
      y: (event.clientY - box.top - viewport.panY) / viewport.zoom,
    };
  }

  host.addEventListener('pointerdown', (event) => {
    const point = graphPoint(event);
    if (state.placing) {
      const node = makeNode(state.placing, point.x - 94, point.y - 32, {});
      pushUndo({ kind: 'add', node });
      graph.nodes.push(node);
      validateNode(graph, node);
      state.placing = null;
      renderer.renderAll();
      select(node);
      updateStatus();
      return;
    }
    const hit = renderer.hitTest(point.x, point.y);
    if (!hit) {
      state.panning = { x: event.clientX, y: event.clientY, panX: viewport.panX, panY: viewport.panY };
      capture(host, event);
      return;
    }
    if (hit.port) {
      state.connecting = { node: hit.node, port: hit.port, side: hit.side, x: point.x, y: point.y };
      capture(host, event);
      return;
    }
    select(hit.node);
    state.dragging = { node: hit.node, dx: point.x - hit.node.x, dy: point.y - hit.node.y, startX: hit.node.x, startY: hit.node.y };
    capture(host, event);
  });

  host.addEventListener('pointermove', (event) => {
    if (state.dragging) {
      const point = graphPoint(event);
      moveNode(state.dragging.node, point.x - state.dragging.dx, point.y - state.dragging.dy);
      return;
    }
    if (state.connecting) {
      const point = graphPoint(event);
      state.connecting.x = point.x;
      state.connecting.y = point.y;
      renderer.renderOverlay(state.connecting);
      return;
    }
    if (state.panning) {
      viewport.panX = state.panning.panX + (event.clientX - state.panning.x);
      viewport.panY = state.panning.panY + (event.clientY - state.panning.y);
      renderer.setViewport(viewport);
    }
  });

  host.addEventListener('pointerup', (event) => {
    if (state.dragging) {
      const node = state.dragging.node;
      // A click that did not move the node is a selection, not an edit, so
      // it does not go on the undo stack.
      if (node.x !== state.dragging.startX || node.y !== state.dragging.startY) {
        pushUndo({ kind: 'move', id: node.id, x: state.dragging.startX, y: state.dragging.startY });
      }
      state.dragging = null;
    } else if (state.connecting) {
      const point = graphPoint(event);
      const hit = renderer.hitTest(point.x, point.y);
      if (hit && hit.node !== state.connecting.node) connect(state.connecting, hit);
      state.connecting = null;
      renderer.renderOverlay(null);
    }
    state.panning = null;
    release(host, event);
  });

  host.addEventListener('wheel', (event) => {
    event.preventDefault();
    const box = host.getBoundingClientRect();
    const before = { x: (event.clientX - box.left - viewport.panX) / viewport.zoom, y: (event.clientY - box.top - viewport.panY) / viewport.zoom };
    viewport.zoom = Math.max(0.15, Math.min(2.5, viewport.zoom * (event.deltaY < 0 ? 1.1 : 1 / 1.1)));
    viewport.panX = event.clientX - box.left - before.x * viewport.zoom;
    viewport.panY = event.clientY - box.top - before.y * viewport.zoom;
    renderer.setViewport(viewport);
  }, { passive: false });

  function moveNode(node, x, y) {
    node.x = x;
    node.y = y;
    renderer.renderNode(node);
    renderer.renderEdges([node.id]);
  }

  function connect(from, hit) {
    const outputSide = from.side === 'out' ? from : hit;
    const inputSide = from.side === 'out' ? hit : from;
    if (!outputSide || !inputSide || outputSide.side === inputSide.side) return;
    const edge = makeEdge(outputSide.node.id, outputSide.port || 'rows', inputSide.node.id, inputSide.port || NODE_KINDS[inputSide.node.kind].inputs[0]);
    if (graph.edges.some((existing) => existing.id === edge.id)) return;
    pushUndo({ kind: 'connect', edge });
    graph.edges.push(edge);
    validateNode(graph, inputSide.node);
    // A new edge is not in the renderer's node-to-edge index yet, so the
    // whole graph is drawn again. At the sizes this costs anything, a real
    // editor would add the edge to the index instead.
    renderer.renderAll();
    updateStatus();
  }

  // ------------------------------------------------------------------ panel

  function select(node) {
    if (state.selected) {
      state.selected.selected = false;
      renderer.renderNode(state.selected);
    }
    state.selected = node;
    if (node) {
      node.selected = true;
      renderer.renderNode(node);
    }
    drawPanel();
  }

  function drawPanel() {
    const node = state.selected;
    panel.replaceChildren();
    if (!node) {
      panel.append(element('p', { class: 'hint' }, 'Select a step to configure it.'));
      return;
    }
    const spec = NODE_KINDS[node.kind];
    panel.append(element('h2', {}, spec.label));
    panel.append(element('p', { class: 'hint' }, node.id + ' · ' + node.kind));
    const upstream = graph.edges.filter((edge) => edge.to === node.id).map((edge) => nodeById(graph, edge.from));
    const columns = upstream.length ? 'id, amount, kind, seq' : '(no input yet)';
    panel.append(element('p', { class: 'hint' }, 'Columns in: ' + columns));
    for (const field of spec.fields) {
      const row = element('label', { class: 'field' });
      row.append(element('span', {}, field.label + (field.required ? ' *' : '')));
      let input;
      if (field.type === 'choice') {
        input = element('select', {});
        for (const choice of field.choices) input.append(element('option', { value: choice }, choice));
        input.value = node.fields[field.name] ?? field.choices[0];
      } else if (field.type === 'boolean') {
        input = element('input', { type: 'checkbox' });
        input.checked = Boolean(node.fields[field.name]);
      } else {
        input = element('input', { type: field.type === 'number' ? 'number' : 'text' });
        input.value = node.fields[field.name] ?? '';
      }
      input.addEventListener('input', () => {
        node.fields[field.name] = field.type === 'boolean' ? input.checked : input.value;
        validateNode(graph, node);
        renderer.renderNode(node);
        drawFieldErrors();
        updateStatus();
      });
      row.append(input);
      row.append(element('span', { class: 'field-error', 'data-field': field.name }, ''));
      panel.append(row);
    }
    drawFieldErrors();
  }

  function drawFieldErrors() {
    const node = state.selected;
    if (!node) return;
    for (const slot of panel.querySelectorAll('.field-error')) slot.textContent = '';
    const general = [];
    for (const error of node.errors) {
      if (!error.field) {
        general.push(error.message);
        continue;
      }
      const slot = panel.querySelector('.field-error[data-field="' + error.field + '"]');
      if (slot) slot.textContent = error.message;
    }
    let box = panel.querySelector('.node-error');
    if (!box) {
      box = element('p', { class: 'node-error' }, '');
      panel.append(box);
    }
    box.textContent = general.join('; ');
  }

  // ------------------------------------------------------------- undo, keys

  function pushUndo(entry) {
    state.undoStack.push(entry);
    state.redoStack.length = 0;
    if (state.undoStack.length > 500) state.undoStack.shift();
  }

  function undo() {
    const entry = state.undoStack.pop();
    if (!entry) return;
    if (entry.kind === 'move') {
      const node = nodeById(graph, entry.id);
      state.redoStack.push({ kind: 'move', id: node.id, x: node.x, y: node.y });
      node.x = entry.x;
      node.y = entry.y;
      renderer.renderNode(node);
      renderer.renderEdges([node.id]);
    } else if (entry.kind === 'add') {
      graph.nodes = graph.nodes.filter((node) => node !== entry.node);
      state.redoStack.push(entry);
      renderer.renderAll();
    } else if (entry.kind === 'connect') {
      graph.edges = graph.edges.filter((edge) => edge.id !== entry.edge.id);
      state.redoStack.push(entry);
      validate(graph);
      renderer.renderAll();
    }
    updateStatus();
  }

  window.addEventListener('keydown', (event) => {
    if (event.target.tagName === 'INPUT' || event.target.tagName === 'SELECT') return;
    if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === 'z') {
      event.preventDefault();
      undo();
      return;
    }
    if (event.key === 'Delete' && state.selected) {
      const node = state.selected;
      graph.nodes = graph.nodes.filter((other) => other !== node);
      graph.edges = graph.edges.filter((edge) => edge.from !== node.id && edge.to !== node.id);
      select(null);
      validate(graph);
      renderer.renderAll();
      updateStatus();
    }
  });

  // ---------------------------------------------------------------- toolbar

  const palette = document.getElementById('palette');
  if (palette) {
    for (const [kind, spec] of Object.entries(NODE_KINDS)) {
      const button = element('button', { class: 'chip' }, spec.label);
      button.addEventListener('click', () => {
        state.placing = kind;
        status.textContent = 'click the canvas to place a ' + spec.label;
      });
      palette.append(button);
    }
  }

  function updateStatus() {
    validate(graph);
    status.textContent = graph.nodes.length + ' nodes · ' + graph.edges.length + ' edges · ' + graph.errorCount + ' with errors';
  }

  state.select = select;
  state.moveNode = moveNode;
  state.updateStatus = updateStatus;
  window.editorState = state;
  return state;
}

export function element(tag, attributes, text) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes || {})) {
    if (name === 'class') node.className = value;
    else node.setAttribute(name, value);
  }
  if (text !== undefined) node.textContent = text;
  return node;
}
