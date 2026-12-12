// Proof that each prototype really does the four things the brief asks
// for — place, drag, connect, configure — and really shows an error on the
// node, driven through the same pointer and input events a person makes.
//
// The benchmark only calls the renderer. This calls the page.

import { NODE_KINDS, nodeById } from './model.js';

export async function runSelfTest(renderer, state) {
  const host = document.getElementById('canvas-host');
  const checks = [];
  const check = (name, passed, detail) => checks.push({ name, passed: Boolean(passed), detail: detail || '' });

  // ---------------------------------------------------------------- place
  const before = state.graph.nodes.length;
  const palette = document.getElementById('palette');
  const filterButton = [...palette.querySelectorAll('button')].find((button) => button.textContent === NODE_KINDS.filter.label);
  filterButton.click();
  await pointerClick(host, state, 520, 420);
  const placed = state.graph.nodes[state.graph.nodes.length - 1];
  check('place a node from the palette', state.graph.nodes.length === before + 1 && placed.kind === 'filter',
    state.graph.nodes.length + ' nodes, last is ' + (placed && placed.kind));

  // ----------------------------------------------------------------- drag
  const startX = placed.x;
  const startY = placed.y;
  await pointerDrag(host, state, placed.x + 40, placed.y + 20, placed.x + 240, placed.y + 140);
  check('drag the node', Math.abs(placed.x - (startX + 200)) < 2 && Math.abs(placed.y - (startY + 120)) < 2,
    'moved to ' + Math.round(placed.x) + ',' + Math.round(placed.y) + ' from ' + Math.round(startX) + ',' + Math.round(startY));

  // -------------------------------------------------------------- connect
  const upstream = state.graph.nodes.find((node) => NODE_KINDS[node.kind].outputs.length && node !== placed);
  const edgesBefore = state.graph.edges.length;
  const outPort = { x: upstream.x + upstream.width, y: upstream.y + upstream.height / 2 };
  await pointerDrag(host, state, outPort.x, outPort.y, placed.x + 1, placed.y + placed.height / 2);
  const madeEdge = state.graph.edges.find((edge) => edge.from === upstream.id && edge.to === placed.id);
  check('connect a port to a port', state.graph.edges.length === edgesBefore + 1 && Boolean(madeEdge),
    state.graph.edges.length + ' edges, new edge ' + (madeEdge && madeEdge.id));

  // ------------------------------------------------------------ configure
  await pointerClick(host, state, placed.x + 40, placed.y + 20);
  const panel = document.getElementById('panel');
  const input = panel.querySelector('.field input[type="text"]');
  input.value = 'amount > 500';
  input.dispatchEvent(new Event('input', { bubbles: true }));
  check('configure a field from the panel', nodeById(state.graph, placed.id).fields.condition === 'amount > 500',
    'condition is ' + JSON.stringify(placed.fields.condition));
  check('a connected, configured node has no errors', placed.errors.length === 0, JSON.stringify(placed.errors));

  // ----------------------------------------------- an error, on the node
  // Draw first: the canvas prototype draws on an animation frame, so a
  // sample taken before one shows the state before the last edit.
  await nextFrame();
  if (renderer.drawNow) renderer.drawNow();
  const pixelsBefore = sampleNode(host, state, placed);
  input.value = '';
  input.dispatchEvent(new Event('input', { bubbles: true }));
  await nextFrame();
  if (renderer.drawNow) renderer.drawNow();
  const message = placed.errors.length ? placed.errors[0].message : '';
  check('clearing a required field makes an error', placed.errors.some((entry) => /required/.test(entry.message)), message);

  const fieldError = panel.querySelector('.field-error[data-field="condition"]');
  check('the error shows on the field', fieldError && /required/.test(fieldError.textContent), fieldError && fieldError.textContent);

  if (renderer.name === 'canvas') {
    const pixelsAfter = sampleNode(host, state, placed);
    check('the error shows on the node', pixelsBefore !== null && pixelsAfter !== null && pixelsBefore !== pixelsAfter,
      'canvas pixels over the node changed: ' + pixelsBefore + ' -> ' + pixelsAfter);
  } else {
    const drawn = [...host.querySelectorAll('.node-badge, .dnode-badge')].map((element) => element.textContent).join(' ');
    check('the error shows on the node', /required/.test(drawn), drawn.slice(0, 120));
  }

  // --------------------------------------------------------------- undo
  // The last change on the undo stack is the connection: moves are pushed
  // on pointerup and field edits are not undoable in the prototype.
  const edgesBeforeUndo = state.graph.edges.length;
  window.dispatchEvent(new KeyboardEvent('keydown', { key: 'z', ctrlKey: true, bubbles: true }));
  check('ctrl+z undoes the connection', state.graph.edges.length === edgesBeforeUndo - 1,
    edgesBeforeUndo + ' edges before, ' + state.graph.edges.length + ' after');

  return { prototype: renderer.name, selftest: checks, passed: checks.every((entry) => entry.passed) };
}

// sampleNode returns a cheap fingerprint of the pixels over a node, so the
// canvas prototype can prove it drew something different.
function sampleNode(host, state, node) {
  const canvas = host.querySelector('canvas');
  if (!canvas) return null;
  const box = host.getBoundingClientRect();
  const view = state.viewport;
  const left = Math.round(((node.x * view.zoom + view.panX) * canvas.width) / box.width);
  const top = Math.round(((node.y * view.zoom + view.panY) * canvas.height) / box.height);
  const width = Math.max(1, Math.round((node.width * view.zoom * canvas.width) / box.width));
  const height = Math.max(1, Math.round((node.height * view.zoom * canvas.height) / box.height));
  if (left < 0 || top < 0 || left + width > canvas.width || top + height > canvas.height) return null;
  const data = canvas.getContext('2d').getImageData(left, top, width, height).data;
  let sum = 0;
  for (let index = 0; index < data.length; index += 4) sum = (sum * 31 + data[index] + data[index + 1] * 3) % 2147483647;
  return sum;
}

function clientPoint(host, state, graphX, graphY) {
  const box = host.getBoundingClientRect();
  return {
    clientX: box.left + graphX * state.viewport.zoom + state.viewport.panX,
    clientY: box.top + graphY * state.viewport.zoom + state.viewport.panY,
  };
}

function send(host, type, at) {
  host.dispatchEvent(new PointerEvent(type, {
    bubbles: true, cancelable: true, pointerId: 1, pointerType: 'mouse', isPrimary: true,
    clientX: at.clientX, clientY: at.clientY, buttons: type === 'pointerup' ? 0 : 1,
  }));
}

async function pointerClick(host, state, graphX, graphY) {
  const at = clientPoint(host, state, graphX, graphY);
  send(host, 'pointerdown', at);
  send(host, 'pointerup', at);
  await nextFrame();
}

async function pointerDrag(host, state, fromX, fromY, toX, toY) {
  const from = clientPoint(host, state, fromX, fromY);
  send(host, 'pointerdown', from);
  for (let step = 1; step <= 6; step++) {
    send(host, 'pointermove', clientPoint(host, state, fromX + ((toX - fromX) * step) / 6, fromY + ((toY - fromY) * step) / 6));
    await nextFrame();
  }
  send(host, 'pointerup', clientPoint(host, state, toX, toY));
  await nextFrame();
}

function nextFrame() {
  return new Promise((resolve) => requestAnimationFrame(() => resolve()));
}
