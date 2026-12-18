// Open ?manual to try the real dialog and inspector with small local answers.
import { mount } from '../js/pages/editor.js';

const find = selector => document.querySelector(selector);
const rows = [{ name: 'rows', label: 'Rows' }];
const field = (name, type, label) => ({ name, type, label, required: true });
const kinds = [
  { name: 'source', label: 'Source', group: 'source', inputs: [], fields: [] },
  { name: 'join', label: 'Join', inputs: [{ name: 'left', label: 'Left' }, { name: 'right', label: 'Right' }],
    fields: [{ ...field('kind', 'choice', 'Join type'), choices: ['inner', 'left'] }, field('on', 'expression', 'Matching rows where')] },
  { name: 'project', label: 'SQL expressions', fields: [field('projections', 'projections', 'Columns and expressions')] },
  { name: 'aggregate', label: 'Group and total',
    fields: [field('keys', 'columns', 'Group by'), field('aggregates', 'aggregates', 'Totals')] },
  { name: 'filter', label: 'Filter', fields: [field('condition', 'expression', 'Keep rows where')] },
].map(kind => ({ inputs: rows, outputs: rows, group: 'transform', ...kind }));
const functions = [
  { name: 'abs', signature: 'abs(value)', class: 'scalar', returns: 'number', doc: 'Absolute value.' },
  { name: 'sum', signature: 'sum(value)', class: 'aggregate', returns: 'number', doc: 'Adds values in a group.' },
];
const pair = 'left_rows.customer_id = right_rows.buyer_id';
const nodes = [
  ['orders', 'source', {}], ['buyers', 'source', {}], ['join', 'join', { kind: 'inner', on: pair }],
  ['project', 'project', { projections: 'country, amount' }], ['filter', 'filter', { condition: 'amount > 0' }],
  ['total', 'aggregate', { keys: 'country', aggregates: 'sum(amount) AS total' }],
].map(([id, kind, fields], index) => ({ id, kind, fields: { ...fields, name: id }, position: { x: index * 230, y: 60 } }));
const edges = [['orders', 'join', 'left'], ['buyers', 'join', 'right'], ['join', 'project'], ['project', 'filter'], ['filter', 'total']]
  .map(([from, to, port]) => ({ from, to, from_port: 'rows', to_port: port || 'rows' }));
const unsafe = '<img src=x>`name';
const columns = ['customer_id', 'country', 'amount', 'select', unsafe].map(name => ({ name, type: name === 'amount' ? 'int' : 'string' }));
const previews = [];
let release;
window.fetch = async (path, options) => {
  if (path === '/api/editor/catalog') return Response.json({ kinds, functions });
  if (path === '/api/editor/document/orders') return Response.json({ pipeline: 'orders', schema_version: 1, nodes, edges });
  const body = JSON.parse(options.body);
  const project = body.document.nodes.find(step => step.id === 'project').fields.projections;
  if (path === '/api/editor/preview') {
    previews.push(body);
    const sample = { total: 1, shown: 1, columns: [{ name: 'amount', type: 'int' }], rows: [{ values: [project.includes('* 2') ? 84 : 42], weight: 1 }] };
    return Response.json({ focus: 1, sources: [{ rows: 1 }], steps: [{ node: 1, sample, rows_out: 1, label: 'Output' }] });
  }
  if (path !== '/api/editor/validate') throw Error(path);
  const result = {};
  for (const step of nodes) result[step.id] = { state: 'ok', input_columns: columns,
    columns: step.id === 'buyers' ? [{ name: 'buyer_id', type: 'int' }] : columns };
  if (project === 'slow') await new Promise(resolve => { release = resolve; });
  const problems = ['slow', 'amunt'].includes(project) ? [{ node: 'project', field: 'projections',
    message: 'Unknown ' + project, span: [0, project.length], severity: 'error' }] : [];
  return Response.json({ nodes: result, problems, took_ms: 1, sql: 'SELECT amount' });
};

function assert(value, message) { if (!value) throw Error(message); }
function press(key, ctrlKey = false, shiftKey = false) {
  document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { key, ctrlKey, shiftKey, bubbles: true, cancelable: true }));
}
function type(input, text) {
  input.focus();
  input.value = text;
  input.dispatchEvent(new Event('input', { bubbles: true }));
}
async function until(check) {
  const deadline = performance.now() + 3500;
  while (!check() && performance.now() < deadline) await new Promise(requestAnimationFrame);
  assert(check(), 'Timed out waiting for ' + check);
}
function open(name, field) {
  find('#ed-find-step').click();
  type(document.activeElement, name);
  press('Enter');
  find('.ed-form [data-field="' + field + '"] .ed-expand').click();
  const editor = find('#ed-expanded-field');
  assert(editor && document.activeElement === editor, 'Focus expanded ' + field);
  return editor;
}
const reference = text => [...document.querySelectorAll('.ed-reference-list button')].find(button => button.querySelector('code').textContent === text);
function fits() {
  for (const selector of ['.ed-expanded', '.ed-expanded-scroll', '.ed-reference-list']) {
    const el = find(selector);
    assert(el.scrollWidth <= el.clientWidth + 1, selector + ' overflows');
  }
  const rect = find('.ed-expanded .primary').getBoundingClientRect();
  assert(rect.bottom <= innerHeight && rect.right <= innerWidth, 'Apply stays visible');
}
async function run() {
  const page = await mount({ args: { pipeline: 'orders' }, setCrumbs() {} });
  find('main').replaceChildren(page.el);
  await until(() => find('#ed-health').textContent.includes('valid'));
  const project = open('SQL expressions', 'projections');
  if (location.search === '?manual') { find('#result').textContent = 'Ready'; return; }
  await until(() => find('.ed-expanded .insp-body table'));
  fits();
  assert(!find('.ed-reference img'), 'Escape names');
  find('.ed-reference [data-option=functions]').click();
  assert(!reference('sum(value)') && reference('abs(value)'), 'Only scalar calls in a projection');
  find('.ed-reference [data-option=columns]').click();
  type(project, '');
  reference('select').click();
  reference(unsafe).click();
  assert(project.value === '`select`, `<img src=x>``name`', 'Quote keywords and backticks');
  press('z', true);
  assert(project.value === '`select`', 'Undo insertion locally');
  press('z', true, true);
  assert(project.value.includes('img'), 'Redo insertion locally');
  type(project, 'slow');
  await until(() => release);
  type(project, 'amunt');
  await until(() => project.getAttribute('aria-invalid') === 'true');
  release();
  await new Promise(requestAnimationFrame);
  assert(find('#ed-expanded-check').textContent.includes('amunt'), 'Ignore late diagnosis');
  find('#ed-expanded-check button').click();
  assert(project.selectionEnd - project.selectionStart === 5, 'Locate bad name');
  type(project, 'amount * 2 AS doubled');
  await until(() => find('.ed-expanded .insp-body')?.textContent.includes('84'));
  assert(previews.some(body => body.auto && body.node === 'project' && body.limit === 10 &&
    body.document.nodes[3].fields.projections === project.value), 'Sample private draft');
  const compare = [...document.querySelectorAll('.ed-expanded .tabs button')].find(button => button.textContent === 'Compare');
  compare.click();
  assert(find('.ed-expanded .insp-compare'), 'Interactive compare');
  fits();
  assert(find('#ed-field-projections').value === 'country, amount', 'Leave panel unchanged');
  project.focus();
  press(' ', true);
  press('Escape');
  assert(find('.ed-expanded'), 'Dismiss completion first');
  press('Escape');
  assert(!find('.ed-expanded') && document.activeElement.matches('.ed-expand'), 'Cancel and restore focus');
  assert(find('#ed-field-projections').value === 'country, amount', 'Discard private draft');
  type(find('#ed-field-projections'), 'amount');
  find('.ed-expand').click();
  type(find('#ed-expanded-field'), 'am');
  press('Enter', true);
  assert(find('#ed-field-projections').value === 'am', 'Apply without accepting a suggestion');
  find('#ed-undo-btn').click();
  assert(find('#ed-field-projections').value === 'amount', 'Undo only the applied edit');
  find('#ed-redo-btn').click();
  assert(find('#ed-field-projections').value === 'am', 'Redo applied edit');
  const join = open('Join', 'on');
  type(join, '');
  reference('customer_id').click();
  reference('buyer_id').click();
  assert(join.value === pair, 'Build the join from both inputs');
  type(join, pair + ' AND ');
  reference('customer_id').click();
  reference('buyer_id').click();
  assert(join.value === pair + ' AND ' + pair, 'Match another pair after AND');
  fits();
  find('.ed-expanded .primary').click();
  const keys = open('Group and total', 'keys');
  assert(!find('.ed-reference [data-option=functions]'), 'Only columns for group keys');
  type(keys, '');
  reference('country').click();
  find('.ed-expanded .primary').click();
  const totals = open('Group and total', 'aggregates');
  type(totals, '');
  type(find('.ed-reference input'), 'sum');
  reference('sum(value)').click();
  assert(totals.value === 'sum(' && reference('amount'), 'Insert aggregate and offer its arguments');
  find('.ed-expanded footer button').click();
  const filter = open('Filter', 'condition');
  type(filter, "country = 'co'");
  filter.setSelectionRange(12, 12);
  reference('country').click();
  assert(filter.value === "country = 'co'", 'Protect quoted text');
  page.destroy();
  assert(!find('.ed-expanded'), 'Close on navigation');
  find('#result').textContent = 'PASS';
}

run().catch(error => { find('#result').textContent = 'FAIL ' + error.message; throw error; });
