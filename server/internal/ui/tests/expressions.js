// Mount the real editor with a small registry and planner answers.
// Open ?manual to try typing, tapping and scrolling without a server.
import { mount } from '../js/pages/editor.js';

const find = selector => document.querySelector(selector);
const pipeline = 'regions';
const rows = [{ name: 'rows', label: 'Rows' }];
const kinds = [
  { name: 'source', label: 'Source', group: 'source', inputs: [], fields: [{ name: 'name', label: 'Name' }] },
  { name: 'join', label: 'Join', group: 'transform', inputs: [{ name: 'left', label: 'Left' }, { name: 'right', label: 'Right' }],
    fields: [{ name: 'kind', type: 'choice', choices: ['inner', 'left'], label: 'Join type' },
      { name: 'on', type: 'expression', label: 'Matching rows where' }], summary: '{kind} on {on}' },
  { name: 'project', label: 'SQL expressions', group: 'transform', inputs: rows, summary: '{projections}',
    help: 'Choose columns and compute new ones with SQL expressions.',
    fields: [{ name: 'projections', type: 'projections', label: 'Columns and expressions', required: true,
      placeholder: 'country, amount * rate AS amount_usd', help: 'Separate items with commas. Use AS to name a result.' }] },
  { name: 'distinct', label: 'Remove duplicates', group: 'transform', inputs: rows, summary: 'Unique rows',
    help: 'Keep one copy of each row across all columns.', fields: [] },
  { name: 'aggregate', label: 'Group and total', group: 'transform', inputs: rows,
    fields: [{ name: 'aggregates', label: 'Totals', type: 'aggregates' }] },
  { name: 'output', label: 'Materialized view', group: 'sink', inputs: rows,
    fields: [{ name: 'name', label: 'Name' }, { name: 'expectations', type: 'expectations', label: 'Expectations' }] },
].map(kind => ({ ...kind, outputs: rows }));
const functions = [
  { name: 'abs', signature: 'abs(value)', class: 'scalar', returns: 'number' },
  { name: 'coalesce', signature: 'coalesce(value, ...)', class: 'scalar', returns: 'common type' },
  { name: 'sum', signature: 'sum(value)', class: 'aggregate', returns: 'number', doc: 'Adds the values in a group.' },
];
const condition = 'left_rows.customer_id = right_rows.buyer_id';
const nodes = [
  { id: 'orders', kind: 'source', fields: { name: 'orders' }, position: { x: 0, y: 0 } },
  { id: 'buyers', kind: 'source', fields: { name: 'buyers' }, position: { x: 0, y: 120 } },
  { id: 'joined', kind: 'join', fields: { kind: 'inner', on: condition }, position: { x: 290, y: 60 } },
  { id: 'output', kind: 'output', position: { x: 580, y: 60 }, fields: { name: 'regional_orders',
    expectations: "CONSTRAINT positive EXPECT (amount > 0) ON VIOLATION DROP ROW, -- not 'CONSTRAINT x'\n  CONSTRAINT `known rows` GATE (row_count() > 0)" } },
];
const edges = [['orders', 'joined', 'left'], ['buyers', 'joined', 'right'], ['joined', 'output', 'rows']]
  .map(([from, to, port]) => ({ from, to, from_port: 'rows', to_port: port }));
const orders = ['customer_id', 'amount', 'country'].map(name => ({ name, type: name === 'country' ? 'string' : 'int' }));
const buyers = [{ name: 'buyer_id', type: 'int' }, { name: 'region', type: 'string' }];
let draft;
window.fetch = async (path, options) => {
  if (path === '/api/editor/catalog') return Response.json({ kinds, functions });
  if (path === '/api/editor/document/regions') return Response.json({ pipeline, schema_version: 1, nodes, edges });
  if (path !== '/api/editor/validate') throw Error(path);
  draft = JSON.parse(options.body).document;
  const result = {};
  for (const node of draft.nodes) {
    const columns = node.id === 'orders' ? orders : node.id === 'buyers' ? buyers : [...orders, ...buyers];
    result[node.id] = { columns, input_columns: columns, state: 'ok' };
  }
  const wrong = draft.nodes.find(node => node.fields.projections === 'country, amunt');
  const problems = wrong ? [{ node: wrong.id, field: 'projections', severity: 'error', message: 'Unknown column amunt',
    span: [9, 14], column: 'amunt', suggestion: 'amount' }] : [];
  return Response.json({ nodes: result, problems, took_ms: 1, sql: 'SELECT * FROM orders' });
};

function assert(value, message) { if (!value) throw Error(message); }
function press(key, ctrlKey = false) {
  document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { key, ctrlKey, bubbles: true, cancelable: true }));
}
function type(text, caret = text.length) {
  const input = document.activeElement;
  input.value = text;
  input.setSelectionRange(caret, caret);
  input.dispatchEvent(new Event('input', { bubbles: true }));
}
function command(text) {
  press('k', true);
  type(text);
  press('Enter');
}
async function until(check) {
  const deadline = performance.now() + 3000;
  while (!check() && performance.now() < deadline) await new Promise(requestAnimationFrame);
  assert(check(), 'Timed out waiting for ' + check);
}
const options = () => [...document.querySelectorAll('.typeahead-item')].map(item => item.dataset.value);

async function run() {
  const page = await mount({ args: { pipeline }, setCrumbs() {} });
  find('main').replaceChildren(page.el);
  await until(() => find('#ed-tab-sql'));
  if (location.search === '?manual') { find('#result').textContent = 'Ready'; return; }
  find('#ed-fit-btn').click();
  const narrow = matchMedia('(max-width: 1050px)').matches;
  if (narrow) find('#ed-find-step').click(); else press('f', true);
  type('regional_orders');
  press('Enter');
  assert(document.activeElement.dataset.node === 'output', 'Find the output from the overview');
  assert(find('[data-node=output] .ed-rules').textContent === '\u2713 2' &&
    find('[data-node=output]').getAttribute('aria-label').includes('2 expectations: positive, known rows'), 'Count the rules of an output');
  if (!narrow) {
    const rules = [...document.querySelectorAll('.ed-rule-list li')].map(item => item.textContent);
    assert(rules.join() === 'positive expect · drop row,known rows gate · keep the row and count it', 'List the rules: ' + rules);
    assert(find('#ed-field-expectations').rows >= 4, 'Edit expectations as text');
  }
  find('#ed-fit-btn').click();
  command('inner on');
  if (narrow) {
    const edit = find('#ed-edit-step');
    assert(edit.textContent === 'Edit Join' && edit.offsetWidth, 'Offer editing beside the selected step');
    edit.click();
    const box = find('#ed-field-on').getBoundingClientRect();
    assert(document.activeElement.id === 'ed-field-on' && box.top >= 0 && box.bottom <= innerHeight, 'Show Join condition');
    find('.ed-back').click();
    const card = find('.ed-selected .ed-box').getBoundingClientRect();
    assert(document.activeElement.dataset.node === 'joined' && card.width >= 208 &&
      card.top >= 0 && card.bottom <= innerHeight, 'Return to the same step at readable size');
  }
  const field = find('#ed-field-on');
  field.focus();
  for (const key of ['Enter', 'Tab', 'click']) {
    type(condition, 40);
    press(' ', true);
    assert(options().join() === 'buyer_id', 'Complete only the right column');
    if (key === 'click') find('.typeahead-item').click(); else press(key);
    assert(field.value === condition, 'Replace the suffix with ' + key);
  }
  type(condition, 35);
  press(' ', true);
  assert(options().join() === 'buyer_id,region', 'Both right columns after a dot');
  field.setSelectionRange(11, 11);
  await until(() => options().includes('customer_id'));
  assert(!options().includes('coalesce('), 'No qualified functions');
  press('Enter');
  assert(field.value === condition, 'Follow the caret with the list open');
  type('right_rows.a');
  press(' ', true);
  assert(!options().length, 'Exclude functions and columns from the other input');
  for (const text of ["right_rows.region = 'co'", '"co"', " 'it''s co'", '-- co ', '/* nested /* */ co ']) {
    type(text, text.length - 1);
    press(' ', true);
    press('Tab');
    assert(!options().length && field.value === text, 'No edits in ' + text);
  }
  type('');
  find('[data-port=left] button.chip').click();
  find('[data-port=right] button.chip').click();
  assert(field.value === condition, 'Build a qualified pair by tapping columns');
  buyers.push({ name: 'country', type: 'string' });
  await until(() => find('[data-port=right] .ed-chips').children.length === 3);
  type('country');
  press(' ', true);
  assert(options().join() === 'left_rows.country,right_rows.country', 'Disambiguate shared names');
  press('Escape');
  command('Add SQL expressions');
  press('Enter');
  const project = find('#ed-field-projections');
  assert(project.required && document.activeElement === project && project.rows >= 4, 'Focus multiline SQL');
  press(' ', true);
  assert(options().includes('abs(') && !options().includes('sum('), 'Only scalar functions from an empty projection');
  press('Escape');
  type('country, am');
  await until(() => find('.ed-columns-out') && !find('#ed-health').textContent.includes('Checking'));
  assert(document.activeElement === project && options().includes('amount'), 'Keep completion through validation');
  press('Tab');
  assert(project.value === 'country, amount', 'Complete a projection');
  type('country, amunt');
  await until(() => find('.ed-fix'));
  assert(find('.ed-span u').textContent === 'amunt' && project.getAttribute('aria-invalid') === 'true', 'Mark a bad projection');
  find('.ed-fix').click();
  assert(project.value === 'country, amount', 'Apply planner suggestion');
  await until(() => !find('.ed-fix'));
  assert(project.getAttribute('aria-invalid') === 'false', 'Clear resolved projection error');
  type('country, amount * 2 AS doubled');
  command('Add distinct');
  press('Enter');
  assert(document.activeElement.id === 'ed-preview-btn', 'Enter on a fieldless step offers preview');
  assert(find('.ed-selected .ed-detail').textContent === 'Unique rows', 'Display distinct summary');
  await until(() => draft.nodes.at(-1).kind === 'distinct' && find('.ed-columns-out'));
  assert(document.activeElement.id === 'ed-preview-btn', 'Keep fieldless step focus after validation');
  assert(draft.nodes.at(-2).fields.projections === project.value && draft.edges.at(-1).from === draft.nodes.at(-2).id,
    'Check projection text and auto-wiring');
  command('Add Group and total');
  press('Enter');
  find('[aria-label="Insert functions"]').click();
  type('sum');
  assert(options().join() === 'sum(' && find('.typeahead-list').innerText.includes('Adds the values'), 'Read aggregate help');
  assert(document.documentElement.scrollWidth <= innerWidth, 'Fit suggestions');
  press('Escape');
  assert(document.activeElement.id === 'ed-field-aggregates' && !document.activeElement.value, 'Dismiss search without editing');
  page.destroy();
  find('#result').textContent = 'PASS';
}

run().catch(error => { find('#result').textContent = 'FAIL ' + error.message; throw error; });
