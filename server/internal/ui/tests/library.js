import { h } from '../js/util.js';
import { icon } from '../js/components.js';
import { setCatalog } from '../js/editor/model.js';
import { attachLibrary } from '../js/editor/library.js';

const palette = document.querySelector('#ed-palette');
const result = document.querySelector('#result');
const find = selector => palette.querySelector(selector);
const actions = [];
let drags = 0;
let columns = [
  { name: 'order_id', type: 'int' }, { name: 'order', type: 'string' }, { name: 'last name', type: 'string' },
  { name: 'net amount', type: 'float' }, { name: 'ordered', type: 'timestamp' }, { name: 'shipped', type: 'date' },
  { name: 'ROUNDED', type: 'bool' },
];

function add(kind, fields) {
  actions.push({ kind, fields });
  document.querySelector('#placed').textContent = JSON.stringify(actions.at(-1));
}

setCatalog({ kinds: [{ name: 'join', fields: [{ name: 'kind', choices: ['inner', 'left', 'right', 'full'] }] }] });
palette.append(h('button', { class: 'btn primary', id: 'ed-add-source', onclick: () => add('picker') }, icon('plus'), 'Add source'));
const groups = {
  source: ['read_files', 'read_table', 'read_manual', 'read_kafka', 'read_delta'],
  transform: ['filter', 'with_column', 'rename_column', 'drop_columns', 'cast_column', 'fill_missing',
    'clean_text', 'date_part', 'select', 'project', 'distinct', 'aggregate', 'join', 'future_step'],
  sink: ['streaming_table', 'materialized_view'],
};
for (const [group, kinds] of Object.entries(groups)) {
  palette.append(h('div', { class: 'ed-palette-head' }, group));
  for (const kind of kinds) {
    const label = kind[0].toUpperCase() + kind.slice(1).replaceAll('_', ' ');
    const help = kind === 'filter' ? 'Keep rows that satisfy a condition.' : 'Details about ' + label;
    palette.append(h('button', { type: 'button', class: 'ed-tool ed-tool-' + group, 'data-kind': kind,
      title: help, onclick: () => add(kind), onpointerdown: () => drags++ },
    icon(group), h('b', null, label), h('i', null, help)));
  }
}

const filter = find('[data-kind=filter]');
attachLibrary(palette, { add, columns: () => columns });
const search = find('input');
function query(text) {
  search.value = text;
  search.dispatchEvent(new Event('input', { bubbles: true }));
}
function key(button, value) {
  button.dispatchEvent(new KeyboardEvent('keydown', { key: value, bubbles: true, cancelable: true }));
}
function check(condition, message) {
  if (!condition) throw Error(message);
}

function run() {
  check(palette.querySelectorAll('.ed-tool[data-kind]').length === Object.values(groups).flat().length, 'Keep all tools');
  check(find('[data-kind=future_step]').getClientRects().length, 'Unknown kinds stay visible');
  check(find('[data-kind=clean_text]').closest('details').querySelector('summary').textContent.startsWith('Columns'), 'Column grouping');
  find('#ed-add-source').click();
  filter.dispatchEvent(new PointerEvent('pointerdown'));
  filter.click();
  check(drags === 1 && actions.length === 2 && actions[0].kind === 'picker' && actions[1].kind === 'filter', 'Keep original handlers');
  const rows = filter.closest('details');
  rows.querySelector('summary').click();
  query('SATISFY  rows');
  check(rows.open && !filter.hidden && find('[data-kind=join]').hidden, 'Search hidden descriptions across closed groups');
  search.focus();
  key(search, 'ArrowDown');
  check(document.activeElement === filter, 'Focus the match');
  key(filter, 'ArrowUp');
  check(document.activeElement === search, 'Back to search');
  key(search, 'Enter');
  check(actions.length === 3 && actions.at(-1).kind === 'filter', 'Activate one result once');
  query('no-such-tool');
  key(search, 'Enter');
  check(find('[role=status]').innerText === 'No matching steps' && actions.length === 3, 'No results');
  key(search, 'Escape');
  check(search.value === '' && !rows.open && !find('[data-kind=join]').hidden, 'Restore collapsed groups');
  rows.open = true;
  const info = find('[aria-pressed]');
  info.click();
  check(filter.querySelector('i').getClientRects().length && info.getAttribute('aria-pressed') === 'true', 'Reveal help');
  check(palette.scrollWidth <= palette.clientWidth && find('.ed-library-list').scrollWidth <= find('.ed-library-list').clientWidth, 'No horizontal scroll');
  info.click();

  query('presets');
  const buttons = [...palette.querySelectorAll('.ed-library-preset')];
  check(buttons.length === 12 && buttons.every(button => button.getClientRects().length), 'Discover presets');
  for (const button of buttons) button.click();
  const added = actions.slice(3);
  check(added.length === 12, 'One action per preset');
  for (const kind of ['inner', 'left', 'right', 'full']) {
    check(added.some(step => step.kind === 'join' && step.fields.kind === kind &&
      step.fields.on === 'left_rows.order_id = right_rows.order_id'), kind + ' join');
  }
  check(added.filter(step => step.kind === 'filter').map(step => step.fields.condition).join(',') ===
    'order_id IS NULL,order_id IS NOT NULL', 'Missing-value filters');
  const computed = added.filter(step => step.kind === 'with_column').map(step => step.fields);
  for (const expected of ['CASE WHEN order_id IS NULL THEN TRUE ELSE FALSE END', "concat_ws(' ', `order`, `last name`)",
    'round(`net amount`, 2)', '`net amount` * 2', 'date_add(ordered, 7)', 'datediff(shipped, ordered)']) {
    check(computed.some(field => field.expression === expected), expected);
  }
  check(computed.some(field => field.name === 'rounded_2'), 'Avoid name collisions');
  columns = [{ name: 'cost`price', type: 'int' }];
  query('round number');
  key(search, 'Enter');
  check(actions.at(-1).fields.expression === 'round(`cost``price`, 2)', 'Use current selection and quote its name');
  columns = [{ name: 'sale_year', type: 'bigint' }, { name: 'price', type: 'bigint' }];
  query('double value');
  key(search, 'Enter');
  check(actions.at(-1).fields.expression === 'price * 2', 'Prefer measures to calendar parts');
  columns = [];
  for (const button of buttons) button.click();
  check(actions.slice(-12).every(step => Object.values(step.fields).every(value => value && !value.includes('undefined'))),
    'Editable templates without a schema');
  query('');
  result.textContent = 'PASS';
}

if (location.search === '?manual') result.textContent = 'Try the library';
else {
  try { run(); }
  catch (error) { result.textContent = 'FAIL ' + error.message; throw error; }
}
