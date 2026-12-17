// The catalog is scoped to the open pipeline. Only a table returned for
// that pipeline can supply a location, even when arriving from a deep link.
import { h, fill } from '../util.js';
import * as api from '../api.js';
import { field, typeTag } from '../components.js';
import { manualData } from './manual.js';
import { kindOf } from './model.js';

export function sourcePicker(host, pipeline, actions, { mode = 'catalog', search = '', editing = null } = {}) {
  const heading = editing?.kind === 'read_manual' ? 'Edit manual data' : editing ? 'Choose a table' : 'Add a source';
  const title = h('h3', { id: 'ed-source-title' }, heading);
  const body = h('div', { class: 'ed-source-body' });
  const dialog = h('dialog', { class: 'modal ed-sources', 'aria-labelledby': title.id },
    h('div', { class: 'row' }, title, h('span', { class: 'spacer' }),
      h('button', { class: 'btn sm', onclick: () => dialog.close() }, 'Close')), body);
  const controller = new AbortController();
  dialog.addEventListener('close', () => { controller.abort(); dialog.remove(); }, { once: true });
  host.append(dialog);
  dialog.showModal();
  const manual = () => manualData(editing, csv => use('read_manual', { csv }));
  if (editing?.kind === 'read_manual') {
    body.append(manual());
    body.querySelector('textarea').focus();
  } else load();

  function use(kind, fields) {
    dialog.close();
    actions.apply(kind, fields, editing);
  }

  async function load() {
    fill(body, h('div', { role: 'status' }, 'Loading sources…'));
    try {
      const data = await api.get('/api/editor/sources?pipeline=' + encodeURIComponent(pipeline),
        { signal: controller.signal });
      if (dialog.open && host.isConnected) render(data.tables || [], data.connectors || []);
    } catch (error) {
      if (!dialog.open) return;
      fill(body, h('div', { role: 'alert' }, 'Could not load sources. ', error.message),
        h('button', { class: 'btn', onclick: load }, 'Retry'));
    }
  }

  function render(tables, connectors) {
    const panes = {
      manual,
      catalog: () => tableList(tables, search, actions.output, node => {
        dialog.close();
        actions.focus(node);
      }, location => use('read_table', { location })),
      local: () => h('button', { class: 'btn primary', onclick: () => use('read_files', {}) }, 'Add step and browse folders'),
      s3: () => cloudFiles('s3://bucket/path/', use),
      adls: () => cloudFiles('abfss://container@account.dfs.core.windows.net/path/', use),
    };
    const choices = h('div', { class: 'ed-source-choices', role: 'group', 'aria-label': 'Source type' });
    const content = h('div');
    const unavailable = h('div', { class: 'ed-source-unavailable' });
    const views = new Map();
    function choose(connector) {
      for (const button of choices.children) button.setAttribute('aria-pressed', String(button.dataset.connector === connector.id));
      if (!views.has(connector.id)) views.set(connector.id, panes[connector.id]());
      fill(content, h('p', null, connector.description), views.get(connector.id));
    }
    let first;
    for (const connector of connectors) {
      if (editing && connector.id !== mode) continue;
      if (!connector.available || !Object.hasOwn(panes, connector.id)) {
        unavailable.append(h('div', null, h('b', null, connector.label + ' · '), connector.description));
        continue;
      }
      if (!first || connector.id === mode) first = connector;
      choices.append(h('button', { class: 'btn', 'data-connector': connector.id,
        onclick: () => choose(connector) }, connector.label));
    }
    fill(body, editing ? null : choices, content);
    if (unavailable.childElementCount) body.append(h('section', null, h('h4', null, 'Unavailable'), unavailable));
    if (first) choose(first);
    if (dialog.ownerDocument.activeElement === dialog.querySelector('button')) {
      (content.querySelector('input, textarea, button') || choices.firstChild)?.focus();
    }
  }
}

function tableList(tables, initial, output, focus, select) {
  const query = h('input', { class: 'input', type: 'search', placeholder: 'Table, schema or column', value: initial });
  const schemas = [...new Set(tables.map(table => table.catalog + '.' + table.schema))].sort();
  const schema = h('select', { class: 'select' }, h('option', { value: '' }, 'All schemas'),
    schemas.map(name => h('option', { value: name }, name)));
  const list = h('div', { class: 'ed-table-list' });
  const count = h('div', { class: 'help', role: 'status' });
  function draw() {
    const term = query.value.trim().toLowerCase();
    const matches = tables.filter(table => {
      const group = table.catalog + '.' + table.schema;
      return (!schema.value || group === schema.value) &&
        ((group + '.' + table.name).toLowerCase().includes(term) ||
          table.columns?.some(column => column.name.toLowerCase().includes(term)));
    });
    count.textContent = !tables.length ? 'No tables in this catalog yet.' : !matches.length
      ? 'No matching tables. Try another name or schema.' : matches.length + (matches.length === 1 ? ' table' : ' tables');
    fill(list, matches.map(table => {
      const name = [table.catalog, table.schema, table.name].join('.');
      const columns = table.columns || [];
      const node = table.same_pipeline && output(table.name);
      const action = table.same_pipeline
        ? node && h('button', { class: 'btn sm', 'aria-label': 'Focus output ' + name, onclick: () => focus(node) }, 'Focus output')
        : table.location && h('button', { class: 'btn sm primary', 'aria-label': 'Use table ' + name,
            onclick: () => select(table.location) }, 'Use table');
      return h('article', null,
        h('div', { class: 'row' }, h('div', { class: 'spacer' },
          h('b', null, name), h('div', { class: 'help' }, table.type, table.same_pipeline ? ' · This pipeline' : '')), action),
        table.same_pipeline ? h('div', { class: 'help' }, node
          ? 'Select this output, then add a transform to connect it.'
          : 'This table belongs to this pipeline. Restore its named output in the draft to use it.')
          : !table.location ? h('div', { class: 'help' }, 'No storage location available.') : null,
        columns.length ? columnDetails(columns, matches.length === 1)
          : h('div', { class: 'help' }, 'No columns reported.'));
    }));
  }
  query.addEventListener('input', draw);
  schema.addEventListener('change', draw);
  draw();
  return h('div', null, h('div', { class: 'ed-source-filters' }, field('Search catalog', query), field('Schema', schema)), count, list);
}

// Search all columns but only build the chips for tables being inspected.
function columnDetails(columns, expanded) {
  const details = h('details', { open: expanded }, h('summary', null, 'Columns (' + columns.length + ')'));
  function show() {
    details.append(h('div', { class: 'ed-chips' }, columns.map(column =>
      h('span', { class: 'chip' }, h('b', null, column.name), typeTag(column.type)))));
  }
  if (expanded) show();
  else details.addEventListener('toggle', show, { once: true });
  return details;
}

function cloudFiles(example, use) {
  const folder = h('input', { class: 'input', placeholder: example, required: true, autocomplete: 'off',
    pattern: example.split(':')[0] + '://[^\\/ ]+.*' });
  const spec = kindOf('read_files').fields.find(item => item.name === 'format');
  const format = h('select', { class: 'select' }, spec.choices.map(choice => h('option', null, choice)));
  format.value = spec.default;
  return h('form', { onsubmit(event) {
    event.preventDefault();
    use('read_files', { folder: folder.value, format: format.value });
  } }, h('div', { class: 'ed-source-filters' },
    field('Folder', folder, { help: 'Use the server’s credentials. Keep keys and tokens out of the path.' }),
    field('Format', format)), h('div', { class: 'row' }, h('button', { class: 'btn primary' }, 'Add files')));
}
