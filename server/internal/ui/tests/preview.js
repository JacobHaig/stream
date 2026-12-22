// Exercise a mounted draft. The fake reader deliberately ignores aborts so
// stale replies can arrive after a newer selection or edit.
import { mount } from '../js/pages/editor.js';

const find = selector => document.querySelector(selector);
const pipeline = 'preview';
const port = [{ name: 'rows', label: 'Rows' }];
const kinds = [
  { name: 'source', label: 'Source', group: 'source', inputs: [], fields: [] },
  { name: 'filter', label: 'Filter', group: 'transform', inputs: port, summary: '{condition}',
    fields: [{ name: 'condition', label: 'Condition', type: 'expression' }] },
  { name: 'output', label: 'Table', group: 'sink', inputs: port, fields: [] },
].map(kind => ({ ...kind, outputs: port }));
const nodes = kinds.map(({ name }, index) => ({ id: name, kind: name, position: { x: index * 290, y: 10 },
  fields: name === 'filter' ? { condition: 'cost > 0' } : { name } }));
const edges = nodes.slice(1).map((node, index) => ({ from: nodes[index].id, to: node.id, from_port: 'rows', to_port: 'rows' }));
const requests = [];
const unexpected = [];
window.fetch = async (path, options) => {
  switch (path) {
    case '/api/editor/catalog': return Response.json({ kinds });
    case '/api/editor/document/preview': return Response.json({ pipeline, schema_version: 1, nodes, edges });
    case '/api/editor/validate': return Response.json({ nodes: {}, problems: [], sql: 'SELECT cost FROM orders', took_ms: 1 });
    case '/api/editor/preview': {
      const pending = Promise.withResolvers();
      requests.push({ ...JSON.parse(options.body), signal: options.signal, reply: pending.resolve });
      return pending.promise;
    }
    default: unexpected.push(path); throw Error(path);
  }
};

function sample(count, value) {
  const rows = Array.from({ length: count }, () => ({ values: [value], weight: 1 }));
  return Response.json({ step_sql: 'SELECT ' + value, focus: 2, sources: [{ files: 1, rows: 100 }], steps: [{ node: 2, rows_out: count,
    sample: { total: count, shown: count, columns: [{ name: 'cost', type: 'int' }], rows } }] });
}
function assert(ok, message) { if (!ok) throw Error(message); }
const tick = () => new Promise(requestAnimationFrame);
async function until(condition) {
  const deadline = performance.now() + 3000;
  while (!condition() && performance.now() < deadline) await tick();
  assert(condition(), 'Timed out waiting for ' + condition);
}
const select = kind => find('.ed-node[data-kind=' + kind + ']').focus({ preventScroll: true });
const content = () => find('#ed-rows').textContent;
const count = () => document.querySelectorAll('#ed-rows tbody tr').length;

async function run() {
  const page = await mount({ args: { pipeline }, setCrumbs() {} });
  find('main').replaceChildren(page.el);
  await until(() => find('#ed-tab-sql'));
  find('#ed-fit-btn').click();
  const shortcut = find('#ed-panel .ed-shortcut');
  assert(shortcut.textContent.includes('Source'), 'Offer the source before a step is selected');
  shortcut.click();
  assert(!find('#ed-panel .ed-shortcut'), 'Replace shortcuts with step settings');
  await until(() => requests.length === 1);
  const first = requests[0];
  assert(first.node === 'source' && first.view === 'report' && first.limit === 10 && first.auto, 'Default automatic sample');
  assert(content().includes('Loading preview'), 'Announce loading');
  select('filter');
  assert(first.signal.aborted, 'Cancel on selection');
  await until(() => requests.length === 2);
  const field = find('#ed-field-condition');
  field.focus();
  for (const value of ['cost > 1', 'cost > 10', 'cost > 100']) {
    field.value = value;
    field.dispatchEvent(new Event('input', { bubbles: true }));
  }
  field.setSelectionRange(2, 4);
  assert(requests[1].signal.aborted, 'Cancel on edit before the debounce expires');
  await until(() => requests.length >= 3);
  const edited = requests[2];
  assert(edited.node === 'filter' && edited.auto && edited.document.nodes[1].fields.condition === field.value,
    'Send the last draft in a burst');
  const scroll = window.scrollY;
  const panelScroll = find('#ed-panel').scrollTop;
  edited.reply(sample(10, 123));
  await until(() => count() === 10);
  first.reply(sample(1, 789));
  requests[1].reply(Response.json({ error: 'Old failure' }, { status: 400 }));
  await tick();
  assert(requests.length === 3 && content().includes('123') && !content().includes('789') && !content().includes('Old failure'),
    'Ignore stale successes and failures');
  assert(document.activeElement === field && field.selectionStart === 2 && field.selectionEnd === 4 &&
    window.scrollY === scroll && find('#ed-panel').scrollTop === panelScroll, 'Keep focus, caret and scroll');
  assert(content().includes('100 source rows') && content().includes('nothing written'), 'Show sample provenance');
  assert(find('#ed-bottom').scrollWidth <= find('#ed-bottom').clientWidth, 'Keep controls within the preview');
  find('#ed-tab-step').click();
  assert(find('#ed-step-sql').textContent === 'SELECT 123', 'Only show the current step query');
  find('#ed-tab-sql').click();
  assert(find('#ed-sql').textContent === 'SELECT cost FROM orders', 'Keep the pipeline SQL separate');
  find('#ed-tab-rows').click();
  const limit = find('#ed-rows select');
  assert([...limit.options].map(option => option.value).join() === '5,10,100', 'Offer three row limits');
  limit.focus();
  for (const size of [5, 100]) {
    limit.value = String(size);
    limit.dispatchEvent(new Event('change'));
    const request = requests.at(-1);
    assert(request.limit === size && request.auto && !count(), 'Replace the previous sample');
    request.reply(sample(size, 222));
    await until(() => count() === size);
    assert(document.activeElement === limit, 'Keep row limit focus');
  }
  select('output');
  await until(() => requests.at(-1).node === 'output');
  requests.at(-1).reply(sample(0));
  await until(() => content().includes('No rows'));
  find('#ed-preview-btn').click();
  const retry = requests.at(-1);
  assert(!retry.auto && retry.limit === 100 && retry.node === 'output', 'Manual retry retains the display limit');
  retry.reply(Response.json({ error: 'Missing input' }, { status: 400 }));
  await until(() => content().includes('Missing input'));
  find('.ed-preview-controls button').click();
  const late = requests.at(-1);
  find('#ed-tab-sql').click();
  late.reply(sample(1, 456));
  await tick();
  assert(find('#ed-sql'), 'A reply never changes tabs');
  find('#ed-tab-rows').click();
  assert(content().includes('456'), 'Keep the result for a return to Rows');
  select('source');
  await until(() => requests.at(-1).node === 'source');
  const canceled = requests.at(-1);
  document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
  assert(canceled.signal.aborted && content().includes('Select a step'), 'Clear the preview on deselection');
  canceled.reply(sample(1, 789));
  await tick();
  assert(!count(), 'Keep the preview empty after deselection');
  select('filter');
  await until(() => requests.at(-1).node === 'filter');
  page.destroy();
  assert(requests.at(-1).signal.aborted && !unexpected.length, 'Stop on teardown and never write or run');
}

run().then(() => { find('#result').textContent = 'PASS'; })
  .catch(error => { find('#result').textContent = 'FAIL ' + error.message; throw error; });
