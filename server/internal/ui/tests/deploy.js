// Exercise the mounted page, including the real JSON client and SSE parser.
// No fixture requests leave the page.
import { compareSteps } from '../js/editor/conflicts.js';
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
let onDisk = draft;
let saveReply;
const saved = { pipeline, path: 'orders/orders.sql', sql: 'SELECT country FROM orders', revision: 'deployed' };
const calls = [];
let comparison = { changes: [{ table, decision: 'recompute', reason: 'Filter changed' }] };
const accepted = { ...saved, update_id: '10' };
let deploy = () => Response.json(accepted);
let validatedSQL = null;
let detail = { pipeline, id: '10', state: 'completed' };
const lookups = [];
const withheld = new Map();
window.fetch = async (path, options) => {
  const pending = withheld.get(path);
  if (pending) {
    pending.signal = options.signal;
    return pending.promise;
  }
  const body = options.body && JSON.parse(options.body);
  switch (path.split('?')[0]) {
    case '/api/editor/catalog': return Response.json(catalog);
    case '/api/editor/document/orders': return onDisk instanceof Response ? onDisk : Response.json(onDisk);
    case '/api/editor/validate': return Response.json({ nodes: {}, problems: [], took_ms: 1, sql: validatedSQL ?? saved.sql });
    case '/api/editor/changes': return Response.json(await comparison);
    case '/api/editor/save':
    case '/api/editor/deploy':
      calls.push({ path, body });
      return path.endsWith('/save') ? saveReply || Response.json({ ...saved, revision: 'saved' }) : deploy();
    default:
      lookups.push(path);
      if (!path.startsWith('/api/pipelines/orders/updates/')) throw Error('Unexpected request ' + path);
      return detail instanceof Response ? detail : Response.json(await detail);
  }
};

const streams = new Map();
window.EventSource = class extends EventTarget {
  static CLOSED = 2;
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
async function until(condition, timeout = 2000) {
  const deadline = performance.now() + timeout;
  while (performance.now() < deadline) {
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

async function submit(reply, snapshot) {
  await check();
  deploy = () => Response.json(reply);
  detail = snapshot;
  button().click();
  await until(() => !find('#ed-check-btn').disabled);
}

async function outcomes() {
  await open(true);
  for (const reply of [{ ...accepted, pipeline: 'other' },
    ...[undefined, Number('9007199254740993'), '0', '-1', '1e2', '01'].map(update_id => ({ ...saved, update_id }))]) {
    await submit(reply);
    assert(button().disabled && changes().textContent.includes('Unexpected response'), 'Require an exact deployment identity');
    assert(!lookups.length && calls.at(-1).body.base_revision === 'original', 'Do not guess or advance the revision');
  }

  for (const [id, state, label] of [['20', 'completed', 'Completed'], ['21', 'canceled', 'Canceled'],
    ['22', 'failed', 'Failed'], ['23', 'waiting', 'Waiting']]) {
    const error = state === 'failed' ? 'Source missing' : '';
    await submit({ ...saved, update_id: id }, { pipeline, id, state, error,
      flows: [{ table, decision: { kind: 'unchanged', reason: 'From detail' } }] });
    await until(() => changes().textContent.includes('From detail'));
    assert(changes().textContent.includes(label) && changes().textContent.includes(error), 'Already ' + state);
    assert(changes().textContent.includes('Deployed ' + saved.path), 'Keep deployment separate from run status');
    assert(lookups.at(-1) === '/api/pipelines/orders/updates/' + id, 'Read the returned update directly');
  }
}

// references: SQL with a secret reference opens, checks and deploys with
// the reference as it is. The server binds the value; the page never
// holds it.
async function references() {
  validatedSQL = "SELECT country FROM orders WHERE token = '{{secret:api_token}}'";
  await open(true);
  await check();
  find('#ed-tab-sql').click();
  const shown = find('#ed-sql').textContent;
  assert(shown.includes('{{secret:api_token}}'), 'Show the secret reference: ' + shown);
  find('#ed-tab-changes').click();
  await submit({ ...saved, sql: validatedSQL, update_id: '30' }, { pipeline, id: '30', state: 'completed', flows: [] });
  assert(calls.at(-1).path === '/api/editor/deploy' && !JSON.stringify(calls.at(-1).body).includes('tok-'), 'Send no secret value');
  find('#ed-tab-sql').click();
  assert(find('#ed-sql').textContent.includes('{{secret:api_token}}'), 'Keep the reference after deploy');
  assert(!document.body.textContent.includes('tok-'), 'Show no secret value');
  validatedSQL = null;
}

// A kept table (an indirectly non-breaking change) is accepted, shows its
// category, and does not count as a table that changes.
async function categories() {
  await open(true);
  comparison = { changes: [{ table, decision: 'keep', category: 'indirectly_non_breaking', reason: 'An input changed (orders), but not the rows this table reads' }] };
  await check();
  const chip = find('#ed-changes .chip.category');
  assert(chip && chip.textContent === 'Indirectly non-breaking' && chip.title.includes('not the rows it reads'), 'Show the category of the change');
  assert(changes().textContent.includes('No table changes'), 'A kept table does not change');
  assert(!changes().textContent.includes('incomplete'), 'Accept the keep decision');
  comparison = { changes: [{ table, decision: 'recompute', reason: 'Filter changed' }] };
}

async function recovery() {
  await open(true);
  const id = '9007199254740993';
  const neighbor = '9007199254740992';
  const slow = Promise.withResolvers();
  await submit({ ...saved, update_id: id }, slow.promise);
  assert(lookups.join() === '/api/pipelines/orders/updates/' + id, 'Do not round the detail URL');
  assert(find('#ed-changes a').hash === '#/pipelines/orders/updates/' + id, 'Link the exact update before detail arrives');
  emit('update', { id, state: 'running' });
  emit('update', { id, state: 'queued' });
  emit('event', { type: 'table_decision', update_id: id, table, decision: 'schema_grew' });
  for (const other of [{ pipeline: 'other', id }, { pipeline, id: neighbor }, { pipeline, id: '9007199254740994' }]) {
    emit('update', { ...other, cause: 'schedule', state: 'completed' });
    emit('event', { type: 'table_decision', pipeline: other.pipeline, update_id: other.id, table, decision: 'breaking' });
  }
  await until(() => find('.ed-node .dec-schema_grew'));
  assert(changes().textContent.includes('Running') && lookups.length === 1, 'Ignore competing runs and replayed starts');
  assert(changes().scrollWidth <= changes().clientWidth, 'Large ID fits the panel');

  detail = { pipeline, id: neighbor, state: 'completed' };
  emit('reset', {});
  await tick();
  assert(lookups.length === 2 && changes().textContent.includes('Running'), 'Reject detail for another update');
  detail = { pipeline: 'other', id, state: 'completed' };
  emit('reset', {});
  await tick();
  assert(changes().textContent.includes('Running'), 'Reject detail for another pipeline');

  const stream = streams.get('/api/events');
  stream.onerror();
  detail = { pipeline, id, state: 'canceled', flows: [{ table, decision: { kind: 'new', reason: 'Missed decision' } }] };
  stream.onopen();
  await until(() => changes().textContent.includes('Missed decision'));
  slow.resolve({ pipeline, id, state: 'running', flows: [{ table, decision: { kind: 'breaking' } }] });
  await tick();
  await new Promise(requestAnimationFrame);
  assert(changes().textContent.includes('Canceled') && find('.ed-node .dec-new'), 'Reconnect beats late detail');

  await submit(accepted, Response.json({ error: 'Unavailable' }, { status: 503 }));
  await until(() => changes().textContent.includes('Retrying'));
  assert(changes().textContent.includes('Deployed ' + saved.path), 'A failed lookup does not undo deployment');
  stream.readyState = EventSource.CLOSED;
  stream.onerror();
  await until(() => streams.get('/api/events') !== stream, 4000);
  detail = { pipeline, id: '10', state: 'failed', error: 'Lost final event' };
  streams.get('/api/events').onopen();
  await until(() => changes().textContent.includes('Lost final event'));

  const stale = Promise.withResolvers();
  await submit({ ...saved, update_id: '11' }, stale.promise);
  await check();
  stale.resolve({ pipeline, id: '11', state: 'failed', error: 'Stale failure',
    flows: [{ table, decision: { kind: 'breaking' } }] });
  await tick();
  await new Promise(requestAnimationFrame);
  assert(!changes().textContent.includes('Stale failure') && find('.ed-node .dec-recompute'), 'New comparison replaces the watch');

  await submit({ ...saved, update_id: '12' }, { pipeline, id: '12', state: 'running' });
  await until(() => changes().textContent.includes('Running'));
  detail = { pipeline, id: '12', state: 'completed' };
  await until(() => changes().textContent.includes('Completed'), 10000);
}

function mergeChecks() {
  const base = { nodes: ['left', 'right', 'join'].map(id => ({ ...structuredClone(draft.nodes[0]), id })),
    edges: ['left', 'right'].map(from => ({ from, from_port: 'rows', to: 'join', to_port: from })) };
  const mine = structuredClone(base), other = structuredClone(base);
  mine.nodes[0].fields.name = 'first';
  other.nodes[1].fields.name = 'second';
  const mixed = compareSteps(base, mine, other).resolve(new Map());
  assert(mixed.nodes[0].fields.name === 'first' && mixed.nodes[1].fields.name === 'second', 'Combine two independent edits');
  assert(!compareSteps(base, mine, mine).conflicts.length, 'Identical replay');
  mine.edges[0].from = 'right';
  other.edges[1].from = 'left';
  const ports = compareSteps(base, mine, other);
  assert(ports.conflicts.length === 1 && ports.conflicts[0].id === 'join', 'Inputs belong to the join');
  assert(ports.resolve(new Map([['join', 'mine']])).edges.every(edge => edge.from === 'right'), 'Keep both chosen ports');
  other.nodes.shift();
  other.edges = [];
  assert(compareSteps(base, mine, other).conflicts.some(step => step.id === 'left'), 'Deletion versus edit');
  const removed = compareSteps(base, mine, { nodes: [], edges: [] });
  assert(removed.resolve(new Map([['pipeline', 'mine']])) === mine, 'Recover a deleted pipeline as a complete draft');
}

async function replacedDraft() {
  await open(true);
  const requests = ['validate', 'changes', 'preview'].map(name => {
    const pending = Promise.withResolvers();
    withheld.set('/api/editor/' + name, pending);
    return pending;
  });
  emit('saved', { revision: 'newer' });
  edit('pending');
  find('#ed-preview-btn').click();
  find('#ed-check-btn').click();
  await until(() => requests.every(item => item.signal));
  withheld.clear();
  find('#ed-compare-btn').click();
  await until(() => find('.ed-merge .primary'));
  find('.ed-merge .primary').click();
  await until(() => find('.warn-box').hidden);
  assert(requests.every(item => item.signal.aborted), 'Abort validation, comparison and preview on replacement');
  for (const pending of requests) pending.resolve(Response.json({ error: 'Obsolete response' }, { status: 500 }));
  await tick();
  find('#ed-tab-rows').click();
  assert(!page.el.textContent.includes('Obsolete response'), 'Ignore late checks on the old document');
}

async function interruptedSave() {
  await open(true);
  edit('in_flight');
  const delayed = Promise.withResolvers();
  saveReply = delayed.promise;
  find('#ed-save-btn').click();
  await until(() => calls.length === 1);
  edit('typed_during_save');
  delayed.reject(Error('Lost connection'));
  await until(() => find('.warn-box').textContent.includes('Save not confirmed'));
  saveReply = null;
  onDisk = { ...calls[0].body.document, revision: 'written' };
  find('#ed-compare-btn').click();
  await until(() => find('.ed-merge[open]'));
  assert(find('.ed-merge').textContent.includes('typed_during_save'), 'Keep edits made after an interrupted save');
  find('input[value=mine]').click();
  find('.ed-merge .primary').click();
  await until(() => find('.warn-box').hidden);
  assert(calls.length === 1, 'Recovery never retries a write');
  find('#ed-save-btn').click();
  await until(() => calls.length === 2);
  assert(calls[1].body.base_revision === 'written' && calls[1].body.document.nodes[0].fields.name === 'typed_during_save',
    'Retry with the latest revision and all later edits');
  onDisk = draft;
}

async function conflicts() {
  await open(true);
  edit('my_output');
  saveReply = Response.json({ error: 'changed' }, { status: 412 });
  find('#ed-save-btn').click();
  await until(() => !find('.warn-box').hidden);
  saveReply = null;
  const compare = () => find('#ed-compare-btn').click();
  const apply = () => find('.ed-merge .primary');
  const value = () => find('input[data-field=name]').value;
  onDisk = Response.json({ error: 'Unsupported SQL' }, { status: 422 });
  compare();
  await until(() => find('.warn-box').textContent.includes('Unsupported SQL'));
  assert(value() === 'my_output', 'A broken file cannot replace the draft');
  onDisk = structuredClone(draft);
  onDisk.revision = 'other';
  onDisk.nodes[0].fields.name = 'saved_output';
  compare();
  await until(apply);
  const dialog = find('.ed-merge');
  assert(dialog.querySelector('legend').textContent === 'Streaming table · Step 1', 'Identify conflicting steps by kind and number');
  assert(dialog.scrollWidth <= dialog.clientWidth && document.documentElement.scrollWidth <= innerWidth, 'Choices fit the screen');
  assert(apply().disabled && dialog.textContent.includes('saved_output') && dialog.textContent.includes('my_output'), 'Show both values');
  find('input[value=theirs]').click();
  onDisk.revision = 'newer';
  apply().click();
  await until(() => dialog.textContent.includes('changed again'));
  dialog.close();
  await until(() => !find('.ed-merge'));
  assert(value() === 'my_output' && calls.length === 1, 'Keep edits when the comparison goes stale');
  compare();
  await until(apply);
  find('input[value=theirs]').click();
  apply().click();
  await until(() => find('.warn-box').hidden && !find('.ed-merge'));
  find('#ed-undo-btn').click();
  assert(value() === 'saved_output' && calls.length === 1, 'Refresh selection and clear undo without saving');
  edit('edited_again');
  onDisk.revision = 'latest';
  onDisk.nodes[0].fields.name = 'saved_again';
  emit('saved', onDisk);
  compare();
  await until(apply);
  find('input[value=mine]').click();
  apply().click();
  await until(() => find('.warn-box').hidden && !find('.ed-merge'));
  find('#ed-tab-changes').click();
  assert(value() === 'edited_again' && button().disabled, 'Keep mine requires fresh review');
  await check();
  assert(changes().textContent.includes('saved_again') && changes().textContent.includes('edited_again'), 'Review against latest disk');
  detail = { pipeline, id: '10', state: 'running' };
  deploy = () => Response.json(accepted);
  button().click();
  await until(() => find('#ed-changes a'));
  assert(calls.at(-1).body.base_revision === 'latest', 'Deploy only against the reviewed revision');
  emit('saved', { revision: 'later' });
  emit('update', { id: '10', state: 'failed', error: 'Original update failed' });
  await until(() => changes().textContent.includes('Original update failed'));
  assert(find('#ed-changes a').hash === '#/pipelines/orders/updates/10', 'A disk conflict preserves the exact accepted update');
  onDisk = draft;
}

async function test() {
  catalog.editable = false;
  await open(true);
  assert(!button() && find('#ed-save-btn').disabled, 'Deployment also requires editing');
  catalog.editable = true;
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
  detail = { pipeline, id: '10', state: 'failed', error: 'Read failed',
    flows: [{ table, decision: { kind: 'recompute', reason: 'From final detail' } }] };
  emit('update', { id: '10', state: 'failed', error: 'Read failed' });
  emit('update', { id: '11', state: 'completed' });
  await until(() => changes().textContent.includes('From final detail'));
  assert(changes().textContent.includes('Read failed') && button().disabled, 'Keep the observed outcome');
  await check();
  deploy = () => Response.json({ error: 'Column removed' }, { status: 409 });
  button().click();
  await until(() => !find('#ed-check-btn').disabled);
  assert(calls.at(-1).body.base_revision === 'deployed', 'Use accepted revision');
  assert(button().disabled && changes().textContent.includes('Column removed'), 'Show deployment refusal');
  await check();
  deploy = () => Response.json({ error: 'Rollback failed. Check orders.sql before retrying.' }, { status: 500 });
  button().click();
  await until(() => !find('#ed-check-btn').disabled);
  assert(button().disabled && changes().textContent.includes('Rollback failed'), 'Preserve rollback errors');
  await check();
  deploy = () => Response.json({ error: 'Stale' }, { status: 412 });
  button().click();
  await until(() => !find('#ed-check-btn').disabled);
  assert(!find('.warn-box').hidden && find('#ed-save-btn').disabled, 'Offer conflict recovery');
  assert(changes().textContent.includes('Stale'), 'Show the conflict reason');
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
  detail = { pipeline, id: '12', state: 'running', flows: [{ table, decision: { kind: 'new' } }] };
  late.resolve(Response.json({ ...saved, update_id: '12' }));
  await until(() => !find('#ed-check-btn').disabled);
  emit('update', { id: '12', state: 'running' });
  await new Promise(requestAnimationFrame);
  assert(changes().textContent.includes('Running') && !find('.ed-decision') && !find('#ed-changes li'),
    'Follow the update without stale badges');
  assert(find('#ed-status').textContent.includes('unsaved') && button().disabled, 'Keep newer edits dirty');
  await check();
  deploy = () => { throw Error('Offline'); };
  button().click();
  await until(() => !find('#ed-check-btn').disabled);
  assert(calls.at(-1).body.document.nodes[0].fields.name === 'during_post', 'Keep edits made during deployment');
  assert(button().disabled && changes().textContent.includes('Offline'), 'Report an uncertain outcome');
  await outcomes();
  await references();
  await categories();
  await recovery();
  mergeChecks();
  await replacedDraft();
  await interruptedSave();
  await conflicts();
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
