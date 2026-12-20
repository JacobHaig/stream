// Keep the catalog buttons themselves. Their listeners handle placement,
// dragging and opening the appropriate source picker.
import { h, s } from '../util.js';
import { columnName } from './completion.js';
import { kindOf } from './model.js';

const paths = {
  read_table: 'M2 3h12v10H2zM2 6h12M6 6v7',
  read_manual: 'M2 4h12v9H2zM5 7h.1M8 7h.1M11 7h.1M5 10h6',
  read_kafka: 'M1 8h2l2-5 3 10 3-9 2 4h2',
  read_delta: 'M8 2 1 14h14zM8 8l-3 6',
  filter: 'M1 2h14L10 8v5l-4 1V8z',
  with_column: 'M2 2h6v12H2zM10 8h5m-2.5-2.5v5',
  rename_column: 'M2 11l9-9 3 3-9 9H2zM9 4l3 3',
  drop_columns: 'M2 2h6v12H2zM10 8h5',
  cast_column: 'M2 5h12l-3-3M14 11H2l3 3',
  fill_missing: 'M2 2h12v12H2zM2 8h4m4 0h4M8 6v4',
  clean_text: 'M2 13 6 3l4 10M4 9h4M11 5h4M13 3v4',
  date_part: 'M2 4h12v10H2zM2 7h12M5 2v3M11 2v3',
  select: 'M2 2h4v12H2zM10 2h4v12h-4z',
  project: 'M5 4 1 8l4 4M11 4l4 4-4 4M9 2 7 14',
  distinct: 'M10 2H2v8M6 6h8v8H6z',
  aggregate: 'M13 4V2H3l5 6-5 6h10v-2',
  join: 'M10 8a4.5 4.5 0 1 1-9 0 4.5 4.5 0 1 1 9 0M15 8a4.5 4.5 0 1 1-9 0 4.5 4.5 0 1 1 9 0',
  materialized_view: 'M1 6l7-4 7 4-7 4zM1 10l7 4 7-4',
  sql: 'M2 2h12v12H2zM5 6 3.5 8 5 10M11 6l1.5 2-1.5 2M9 5 7 11',
  sql_statement: 'M2 2h12v12H2zM4 5h8M4 8h8M4 11h5',
  info: 'M15 8A7 7 0 1 1 1 8a7 7 0 1 1 14 0M8 7v4M8 4.5v.1',
  math: 'M2 5h5M4.5 2.5v5M9 9l5 5M9 14l5-5',
};

function symbol(name) {
  return s('svg', { viewBox: '0 0 16 16', 'aria-hidden': 'true' }, s('path', { d: paths[name] }));
}

function category(button) {
  if (button.classList.contains('ed-tool-source')) return 'Sources';
  if (button.classList.contains('ed-tool-sink')) return 'Outputs';
  switch (button.dataset.kind) {
    case 'filter': case 'distinct': case 'aggregate': return 'Rows';
    case 'join': case 'union': return 'Combine';
    case 'with_column': case 'rename_column': case 'drop_columns': case 'cast_column':
    case 'fill_missing': case 'clean_text': case 'date_part': case 'select': case 'project':
      return 'Columns';
    default: return 'Transforms';
  }
}

// Templates are ordinary editable steps. Resolve inputs on click, since
// the selection and its validated schema can change while searching.
function presets(available, add, columns) {
  const buttons = [];
  function preset(kind, icon, label, help, fields) {
    if (!available.has(kind)) return;
    buttons.push(h('button', { type: 'button', class: 'ed-library-preset', title: help,
      onclick: () => add(kind, fields(columns())) }, symbol(icon), h('b', null, label), h('i', null, help)));
  }

  const choices = kindOf('join')?.fields?.find(field => field.name === 'kind')?.choices;
  for (const [kind, label, help] of [
    ['inner', 'Inner join', 'Keep only matching pairs.'],
    ['left', 'Left join', 'Keep all left rows, even without a match.'],
    ['right', 'Right join', 'Keep all right rows, even without a match.'],
    ['full', 'Full join', 'Keep matching pairs and unmatched rows from both sides.'],
  ]) {
    if (choices?.length && !choices.includes(kind)) continue;
    preset('join', 'join', label, help + ' Connect the other input and check the keys.', input => {
      const key = columnName(input.find(column => /(^|_)id$/i.test(column.name)) || input[0] || { name: 'id' });
      return { kind, on: 'left_rows.' + key + ' = right_rows.' + key };
    });
  }

  const first = input => columnName(input[0] || { name: 'value' });
  preset('filter', 'filter', 'Keep missing', 'Keep rows where the first column is null.',
    input => ({ condition: first(input) + ' IS NULL' }));
  preset('filter', 'filter', 'Drop missing', 'Remove rows where the first column is null.',
    input => ({ condition: first(input) + ' IS NOT NULL' }));

  function computed(icon, label, help, base, expression) {
    preset('with_column', icon, label, help, input => {
      const taken = new Set(input.map(column => column.name.toLowerCase()));
      let name = base;
      for (let index = 2; taken.has(name); index++) name = base + '_' + index;
      return { name, expression: expression(input) };
    });
  }
  const dates = input => input.filter(column => /^(date|timestamp)$/i.test(column.type));
  const date = input => columnName(dates(input)[0] || { name: 'start_date' });
  function number(input) {
    const numeric = input.filter(column => /^(float|double|real|int|bigint|long|integer)$/i.test(column.type));
    const values = numeric.filter(column => !/(^|[ _])(id|year|month|day|hour|minute|second)$/i.test(column.name));
    return columnName(values.find(column => /^(float|double|real)$/i.test(column.type)) ||
      values[0] || numeric[0] || { name: 'amount' });
  }

  computed('fill_missing', 'Flag missing', 'Add a conditional flag with CASE for null values.', 'is_missing',
    input => 'CASE WHEN ' + first(input) + ' IS NULL THEN TRUE ELSE FALSE END');
  computed('clean_text', 'Combine text', 'Use concat_ws to join two values with a space.', 'combined_text', input => {
    const text = input.filter(column => /^(string|text|varchar)$/i.test(column.type));
    const left = text[0] || input[0];
    const right = text[1] || input.find(column => column !== left);
    return "concat_ws(' ', " + columnName(left || { name: 'first_name' }) + ', ' +
      (right ? columnName(right) : left ? "'suffix'" : 'last_name') + ')';
  });
  computed('math', 'Round number', 'Round a number to two decimal places.', 'rounded',
    input => 'round(' + number(input) + ', 2)');
  computed('math', 'Double value', 'Multiply a number by two.', 'doubled', input => number(input) + ' * 2');
  computed('date_part', 'Add a week', 'Use date_add to shift a date by seven days.', 'next_week',
    input => 'date_add(' + date(input) + ', 7)');
  computed('date_part', 'Days between', 'Use datediff to count days from the first date to the second.', 'days_between',
    input => 'datediff(' + columnName(dates(input)[1] || { name: 'end_date' }) + ', ' + date(input) + ')');
  return buttons;
}

export function attachLibrary(palette, { add, columns = () => [] } = {}) {
  const groups = new Map();
  const available = new Set();
  for (const button of palette.querySelectorAll('.ed-tool[data-kind]')) {
    const kind = button.dataset.kind;
    available.add(kind);
    if (Object.hasOwn(paths, kind)) button.querySelector('svg')?.replaceWith(symbol(kind));
    const group = category(button);
    if (!groups.has(group)) groups.set(group, []);
    groups.get(group).push(button);
  }
  palette.querySelectorAll('.ed-palette-head').forEach(heading => heading.remove());
  palette.classList.add('ed-library');
  const search = h('input', { class: 'input', type: 'search', placeholder: 'Find steps',
    'aria-label': 'Search steps and presets', autocomplete: 'off' });
  const info = h('button', { type: 'button', class: 'btn ghost', title: 'Show descriptions',
    'aria-label': 'Show descriptions', 'aria-pressed': 'false', onclick() {
      const visible = palette.classList.toggle('ed-library-help');
      info.setAttribute('aria-pressed', String(visible));
      info.title = visible ? 'Hide descriptions' : 'Show descriptions';
    } }, symbol('info'));
  const status = h('div', { role: 'status', class: 'visually-hidden' });
  const list = h('div', { class: 'ed-library-list' });
  palette.append(h('div', { class: 'ed-library-bar' }, search, info), status, list);

  const sections = [];
  function section(label, buttons, templates = false) {
    if (!buttons.length) return;
    const count = h('span', null, buttons.length);
    const details = h('details', { open: !templates, class: templates && 'ed-library-presets' },
      h('summary', null, label, count), h('div', { class: 'ed-library-grid' }, buttons));
    list.append(details);
    const items = buttons.map(button => ({
      button, text: [label, button.dataset.kind, button.textContent, button.title].join(' ').toLowerCase(),
    }));
    sections.push({ details, count, items });
  }
  if (add) section('Presets', presets(available, add, columns), true);
  for (const [label, buttons] of groups) section(label, buttons);

  let searching = false;
  function filter() {
    const query = search.value.trim().toLowerCase();
    const terms = query.split(/\s+/);
    let total = 0;
    for (const group of sections) {
      if (!searching && query) group.expanded = group.details.open;
      if (query) group.details.open = true;
      else if (searching) group.details.open = group.expanded;
      let matches = 0;
      for (const { button, text } of group.items) {
        button.hidden = !terms.every(term => text.includes(term));
        if (!button.hidden) matches++;
      }
      group.details.hidden = !matches;
      group.count.textContent = matches;
      total += matches;
    }
    searching = !!query;
    status.classList.toggle('visually-hidden', total > 0);
    status.textContent = !total ? 'No matching steps' : query ? total + (total === 1 ? ' match' : ' matches') : '';
    list.scrollTop = 0;
  }
  search.addEventListener('input', filter);
  palette.addEventListener('keydown', event => {
    if (event.isComposing || event.ctrlKey || event.metaKey || event.altKey) return;
    if (event.key === 'Escape') {
      event.preventDefault();
      search.value = '';
      filter();
      search.focus();
      return;
    }
    if (!['ArrowDown', 'ArrowUp', 'Enter'].includes(event.key)) return;
    const buttons = [...list.querySelectorAll('details[open]:not([hidden]) button:not([hidden])')];
    if (event.key === 'Enter') {
      if (event.target !== search || !searching || !buttons.length) return;
      event.preventDefault();
      if (event.repeat) return;
      if (buttons.length === 1) buttons[0].click();
      else buttons[0].focus();
      return;
    }
    const index = buttons.indexOf(event.target);
    if (index < 0 && event.target !== search) return;
    event.preventDefault();
    const next = event.key === 'ArrowDown' ? index + 1 : index < 0 ? buttons.length - 1 : index - 1;
    (buttons[next] || search).focus();
  });
}
