// Exercise the mounted page, including the real JSON client and SSE parser.
// No fixture requests leave the page.
import { mount } from '../js/pages/editor.js';
import { startLive } from '../js/api.js';

const find = selector => document.querySelector(selector);
const result = find('#result');
const pipeline = 'orders';
const table = 'orders_by_country';
const catalog = { editable: true, kinds: [{
  name: 'table', group: 'sink', label: 'Streaming table', help: 'Store the output.',
  fields: [{ name: 'name', label: 'Name' }], inputs: [{ name: 'in' }], outputs: [],
}] };
const draft = { pipeline, revision: 'original', schema_version: 1, edges: [], nodes: [
  { id: 'output', kind: 'table', fields: { name: table }, position: { x: 40, y: 40 } },
] };
const saved = { pipeline, path: 'orders/orders.sql', sql: 'SELECT country FROM orders', revision: 'deployed' };
const calls = [];
let comparison = { changes: [{ table, decision: 'recompute', reason: 'Filter changed' }] };
const accepted = { ...saved, update_id: '10' };
let deploy = () => Response.json(accepted);
let detail = { pipeline, id: '10', state: 'completed' };
const lookups = [];
window.fetch = async (path, options) => {
  const body = options.body && JSON.parse(options.body);
  switch (path.split('?')[0]) {
    case '/api/editor/catalog': return Response.json(catalog);
    case '/api/editor/document/orders': return Response.json(draft);
    case '/api/editor/validate': return Response.json({ nodes: {}, problems: [], took_ms: 1, sql: saved.sql });
    case '/api/editor/changes': return Response.json(await comparison);
    case '/api/editor/save':
    case '/api/editor/deploy':
      calls.push({ path, body });
      return path.endsWith('/save') ? Response.json({ ...saved, revision: 'saved' }) : deploy();
    default:
      lookups.push(path);
      if (!path.startsWith('/api/pipelines/orders/updates/')) throw Error('Unexpected request ' + path);
      return Response.json(await detail);
  }
};

const streams = new Map();
window.EventSource = class extends EventTarget {
  constructor(path) { super(); streams.set(path, this); }
  close() {}
};
function emit(type, data) {
  const stream = streams.get(type === 'saved' ? '/api/editor/events' : '/api/events');
  stream.dispatchEvent(new MessageEvent(type, { data: JSON.stringify({ pipeline, ...data }) }));
}
startLive();

let page;
async function open(deployable) {
  page?.destroy();
  catalog.deployable = deployable;
  page = await mount({ args: { pipeline }, setCrumbs() {} });
  find('main').replaceChildren(page.el);
  await until(() => find('#ed-tab-changes'));
  calls.length = 0;
  lookups.length = 0;
}
function assert(ok, message) {
  if (!ok) throw Error(message);
}
const tick = () => new Promise(resolve => setTimeout(resolve, 0));
async function until(condition) {
  for (let i = 0; i < 100; i++) {
    if (condition()) return;
    await tick();
  }
  throw Error('Timed out waiting for ' + condition);
}
const button = () => find('#ed-deploy-btn');
const changes = () => find('#ed-changes');
const check = async () => {
  find('#ed-check-btn').click();
  await until(() => !find('#ed-check-btn').disabled);
};
function edit(value) {
  find('.ed-node').focus();
  const input = find('input[data-field=name]');
  input.value = value;
  input.dispatchEvent(new Event('input'));
}

async function test() {
  for (const capability of [undefined, false, 'true']) {
    await open(capability);
    await check();
    assert(!button(), 'Require explicit deploy capability');
  }
  await open(true);
  find('#ed-tab-changes').click();
  assert(button().disabled, 'Require Check changes');
  const valid = comparison;
  for (const decision of ['breaking', 'unknown']) {
    comparison = { changes: [{ table, decision, reason: 'Dropped a column' }] };
    await check();
    assert(button().disabled, 'Block ' + decision);
  }
  const pending = Promise.withResolvers();
  comparison = pending.promise;
  find('#ed-check-btn').click();
  edit('edited');
  pending.resolve(valid);
  await tick();
  assert(button().disabled, 'Discard late comparisons');
  comparison = valid;
  const field = find('input[data-field=name]');
  field.focus();
  field.addEventListener('blur', () => field.dispatchEvent(new Event('change')), { once: true });
  field.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', ctrlKey: true, bubbles: true }));
  await until(() => !find('#ed-check-btn').disabled);
  assert(document.activeElement === changes() && !button().disabled, 'Keyboard review');
  assert(changes().textContent.includes('edited'), 'Review field edits');
  assert(changes().scrollWidth <= changes().clientWidth, 'Review fits the panel');
  edit(table);
  assert(button().disabled, 'Invalidate on edit');
  await check();
  find('#ed-save-btn').click();
  await until(() => !find('#ed-save-btn').disabled);
  assert(button().disabled, 'Invalidate on Save as SQL');
  await check();
  const response = Promise.withResolvers();
  deploy = () => response.promise;
  button().click();
  button().click();
  find('#ed-save-btn').click();
  await until(() => calls.length === 2);
  assert(calls.length === 2 && calls[1].path === '/api/editor/deploy', 'Serialize writes');
  const { revision, ...expected } = draft;
  assert(JSON.stringify(calls[1].body) === JSON.stringify({ document: expected, base_revision: 'saved' }), 'Send current revision and draft');
  emit('saved', saved);
  emit('update', { id: '9', state: 'completed' });
  emit('update', { pipeline: 'other', id: '10', state: 'completed' });
  emit('update', { id: '10', state: 'running' });
  emit('event', { type: 'table_decision', update_id: '10', table, decision: 'schema_grew' });
  assert(!lookups.length, 'No history lookup before deployment');
  detail = { pipeline, id: '10', state: 'running', flows: [{ table, decision: { kind: 'schema_grew' } }] };
  response.resolve(Response.json(accepted));
  await until(() => !find('#ed-check-btn').disabled);
  await until(() => find('.ed-node .dec-schema_grew'));
  assert(changes().textContent.includes('Running') && lookups.join() === '/api/pipelines/orders/updates/10', 'Capture fast updates');
  emit('update', { id: '10', state: 'failed', error: 'Read failed' });
  emit('update', { id: '11', state: 'completed' });
  assert(changes().textContent.includes('Read failed') && button().disabled, 'Keep the observed outcome');
  await check();
  deploy = () => Response.json({ error: 'Column removed' }, { status: 409 });
  button().click();
  await until(() => !find('#ed-check-btn').disabled);
  assert(calls.at(-1).body.base_revision === 'deployed', 'Use accepted revision');
  assert(button().disabled && changes().textContent.includes('Column removed'), 'Show deployment refusal');
  await check();
  deploy = () => Response.json({ error: 'Stale' }, { status: 412 });
  button().click();
  await until(() => !find('#ed-check-btn').disabled);
  assert(!find('.warn-box').hidden && find('#ed-save-btn').disabled, 'Offer conflict recovery');
  assert(document.activeElement.textContent === 'Download draft', 'Focus draft recovery');
  assert(document.documentElement.scrollWidth <= innerWidth, 'Conflict recovery fits the screen');
  await check();
  assert(button().disabled, 'Rechecking does not resolve a conflict');
  await open(true);
  await check();
  emit('saved', { revision: 'other' });
  assert(button().disabled && find('#ed-save-btn').disabled, 'Invalidate on external save');
  await open(true);
  await check();
  deploy = () => Response.json(accepted);
  detail = { pipeline, id: '10', state: 'completed' };
  button().click();
  await tick();
  await until(() => changes().textContent.includes('Completed'));
  await check();
  const late = Promise.withResolvers();
  deploy = () => late.promise;
  button().click();
  await until(() => calls.length === 2);
  edit('during_post');
  detail = { pipeline, id: '12', state: 'running' };
  late.resolve(Response.json({ ...saved, update_id: '12' }));
  await until(() => !find('#ed-check-btn').disabled);
  emit('update', { id: '12', state: 'running' });
  assert(changes().textContent.includes('Running') && !find('.ed-decision'), 'Follow the update without stale badges');
  assert(find('#ed-status').textContent.includes('unsaved') && button().disabled, 'Keep newer edits dirty');
  await check();
  deploy = () => { throw Error('Offline'); };
  button().click();
  await until(() => !find('#ed-check-btn').disabled);
  assert(button().disabled && changes().textContent.includes('Offline'), 'Report an uncertain outcome');
  page.destroy();
}

try {
  if (location.search === '?manual') {
    await open(true);
    result.textContent = 'Fixture · Ctrl+Enter to check';
  } else {
    await test();
    result.textContent = 'PASS';
  }
} catch (error) {
  result.textContent = 'FAIL ' + error.message;
  throw error;
}
