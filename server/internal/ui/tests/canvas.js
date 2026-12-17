// Drive the actual page with a local catalog. No project or engine needed.
import { mount } from '../js/pages/editor.js';
import { createCanvas } from '../js/editor/canvas.js';

const find = selector => document.querySelector(selector);
const rows = [{ name: 'rows', label: 'Rows' }];
const kinds = [
  { name: 'source', label: 'Source', group: 'source', inputs: [], summary: '{folder}',
    fields: [{ name: 'folder', type: 'folder', label: 'Folder' }] },
  { name: 'filter', label: 'Filter', group: 'transform', inputs: rows, summary: '{condition}',
    fields: [{ name: 'condition', type: 'expression', label: 'Condition' }] },
  { name: 'output', label: 'Table', group: 'sink', inputs: rows, summary: '{name}',
    fields: [{ name: 'name', type: 'table_name', label: 'Name' }] },
].map(kind => ({ ...kind, outputs: rows }));
const pipeline = 'sample';
let previews = 0;
let checked;
const sample = value => ({ columns: [{ name: 'value', type: 'int' }], rows: [{ values: [value], weight: 1 }], total: 1, shown: 1 });
window.fetch = async (path, options) => {
  if (path === '/api/editor/catalog') return Response.json({ kinds });
  if (path === '/api/editor/document/sample') return Response.json({ pipeline, schema_version: 1, nodes: [], edges: [] });
  if (path === '/api/editor/validate') return Response.json({ nodes: {}, problems: [], sql: '', took_ms: 0 });
  if (path === '/api/editor/changes') {
    checked = JSON.parse(options.body).document;
    return Response.json({ changes: [] });
  }
  if (path === '/api/editor/preview') {
    previews++;
    return Response.json({ focus: 8, sources: [{ files: 1, rows: 3 }], steps: [
      { node: 3, sample: sample(123) }, { node: 5, sample: sample(456) },
      { node: 8, inputs: [3, 5], rows_in: 2, rows_out: 1, sample: sample(789) },
    ] });
  }
  throw Error('Unexpected request ' + path);
};

function assert(value, message) {
  if (!value) throw Error(message);
}
function press(key, ctrlKey = false, shiftKey = false) {
  document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { key, ctrlKey, shiftKey, bubbles: true, cancelable: true }));
}
function type(value) {
  const control = document.activeElement;
  assert(control.matches('textarea, input'), 'Expected a field for ' + value);
  control.value = value;
  control.dispatchEvent(new Event('input', { bubbles: true }));
}
function command(label) {
  press('k', true);
  type(label);
  press('Enter');
}
const tick = () => new Promise(resolve => requestAnimationFrame(resolve));

async function walkthrough() {
  const page = await mount({ args: { pipeline }, setCrumbs() {} });
  find('main').replaceChildren(page.el);
  await tick();
  for (const [kind, value] of [['Source', 'landing'], ['Filter', 'amount > 0'], ['Table', 'orders']]) {
    command('Add ' + kind);
    press('Enter');
    type(value);
    press('Escape');
  }
  press('Tab', false, true);
  assert(document.activeElement.dataset.kind === 'filter', 'Tab follows graph order');
  press('Enter');
  type('amount > 50');
  type('amount > 500');
  press('z', true);
  assert(document.activeElement.value === 'amount > 0', 'Undo a burst of typing');
  press('z', true, true);
  assert(document.activeElement.value === 'amount > 500', 'Redo field');
  press('Escape');
  press('ArrowRight', false, true);
  press('c', true);
  press('v', true);
  assert(document.querySelectorAll('.ed-selected').length === 2, 'Copy both steps');
  assert(document.querySelectorAll('.ed-edge').length === 3, 'Copy only the internal connection');
  press('z', true);
  press('ArrowLeft');
  press('Delete');
  press('Enter', true);
  await tick();
  assert(checked.nodes.length === 2 && checked.edges[0].from === checked.nodes[0].id, 'Bridge deletion');
  press('z', true);
  command('Connect rows');
  type('landing');
  press('Enter');
  command('Show rows');
  await tick();
  [...document.querySelectorAll('.inspector button')].find(button => button.textContent === 'Compare').click();
  const compared = find('.insp-compare').innerText;
  assert(previews === 1 && ['123', '456', '789'].every(value => compared.includes(value)), 'Compare both inputs from one sample');
  press('f', true);
  type('orders');
  press('Enter');
  command('Connect rows');
  type('landing');
  press('Enter');
  find('#ed-undo-btn').click();
  find('#ed-check-btn').click();
  await tick();
  assert(checked.edges[1].from === checked.nodes[1].id && checked.edges[1].to === checked.nodes[2].id, 'Restore replaced edge');
  find('#ed-tab-rows').click();
  assert(!find('.insp-compare'), 'Editing clears the old sample');
  page.destroy();
}

function largeGraph(size) {
  const nodes = Array.from({ length: size }, (_, index) => ({
    id: 'step_' + index, kind: 'filter', position: { x: index * 300, y: 50 }, fields: { condition: 'value > ' + index },
  }));
  const edges = nodes.slice(1).map((node, index) => ({
    from: nodes[index].id, from_port: 'rows', to: node.id, to_port: 'rows',
  }));
  const host = document.createElement('div');
  host.style.cssText = 'width:600px;height:400px';
  find('main').replaceChildren(host);
  const canvas = createCanvas(host, { nodes: nodes.toReversed(), edges }, { onSelect() {}, onChange() {} });
  canvas.draw();
  canvas.focus(nodes.at(-1).id);
  press('Tab', false, true);
  assert(document.activeElement.dataset.node === nodes.at(-2).id, 'Focus virtualized predecessor');
  assert(host.querySelectorAll('.ed-node').length < 12 && host.querySelectorAll('.ed-edge').length < 12, 'Bound mounted SVG');
  press('ArrowRight');
  assert(document.activeElement.dataset.node === nodes.at(-1).id, 'Follow an indexed outgoing edge');
  canvas.wire(nodes.at(-1).id, 'rows', '');
  press('Tab');
  assert(document.activeElement.dataset.node === nodes[0].id, 'Refresh traversal order after disconnect');
  canvas.undo();
  press('Tab', false, true);
  assert(document.activeElement.dataset.node === nodes.at(-2).id, 'Refresh traversal order after undo');
  canvas.destroy();
}

try {
  await walkthrough();
  for (const size of [300, 3000]) largeGraph(size);
  find('#result').textContent = 'PASS';
} catch (error) {
  find('#result').textContent = 'FAIL ' + error.message;
  throw error;
}
