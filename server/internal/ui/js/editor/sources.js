// The catalog is scoped to the open pipeline. Only a table returned for
// that pipeline can supply a location, even when arriving from a deep link.
import { h, fill } from '../util.js';
import * as api from '../api.js';
import { field, typeTag } from '../components.js';
import { manualData } from './manual.js';
import { kindOf } from './model.js';

const loadSources = (pipeline, signal) =>
  api.get('/api/editor/sources?pipeline=' + encodeURIComponent(pipeline), { signal });
const qualifiedName = table => [table.catalog, table.schema, table.name].join('.');
const pathTail = path => path.length > 26 ? '…' + path.slice(-25) : path;

// Keep names local to this editor. History and saved drafts contain only
// the exact location checked by the server, even when the catalog changes.
export function tableInventory(pipeline, changed) {
  const names = new Map();
  let pending;

  function label(node) {
    if (node.kind !== 'read_table') return;
    const path = node.fields.location;
    return names.get(path) || pathTail(path || '?');
  }

  function replace(tables) {
    // A picker response supersedes a slower request from opening the draft.
    pending?.abort();
    names.clear();
    for (const table of tables) {
      if (table.location) names.set(table.location, qualifiedName(table));
    }
    changed();
  }

  async function refresh(doc) {
    pending?.abort();
    if (!doc.nodes.some(node => node.kind === 'read_table')) return;
    pending = new AbortController();
    const { signal } = pending;
    let inventory;
    try {
      inventory = await loadSources(pipeline, signal);
    } catch {
      // The draft remains usable offline. The picker offers a retry.
    }
    if (!signal.aborted) replace(inventory?.tables || []);
  }

  return { label, replace, refresh, destroy: () => pending?.abort() };
}

export function sourcePicker(host, pipeline, actions, { mode = 'catalog', search = '', editing = null } = {}) {
  const headings = { manual: 'Edit manual data', catalog: 'Choose a table', kafka: 'Choose Kafka profile', delta: 'Change Delta folder' };
  const title = h('h3', { id: 'ed-source-title' }, editing ? headings[mode] : 'Add a source');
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
      const data = await loadSources(pipeline, controller.signal);
      if (dialog.open && host.isConnected) render(data.tables || [], data.connectors || [], data.kafka_connections || []);
    } catch (error) {
      if (!dialog.open) return;
      fill(body, h('div', { role: 'alert' }, 'Could not load sources. ', error.message),
        h('button', { class: 'btn', onclick: load }, 'Retry'));
    }
  }

  function render(tables, connectors, profiles) {
    actions.onTables(tables);
    const panes = {
      manual,
      catalog: () => tableList(tables, search, editing, actions.output, node => {
        dialog.close();
        actions.focus(node);
      }, location => use('read_table', { location })),
      local: () => h('button', { class: 'btn primary', onclick: () => use('read_files', {}) }, 'Add step and browse folders'),
      s3: () => folderForm('s3://bucket/path/', use),
      adls: () => folderForm('abfss://container@account.dfs.core.windows.net/path/', use),
      delta: () => folderForm('lake/orders', use, true, editing),
      kafka: () => kafkaForm(profiles, use, editing),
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
        unavailable.append(h('div', null, h('b', null, connector.label + ' · '), connector.description,
          connector.id === 'kafka' && !profiles.length ? kafkaSetup() : null));
        continue;
      }
      if (connector.id === mode) first = connector;
      choices.append(h('button', { class: 'btn', 'data-connector': connector.id,
        onclick: () => choose(connector) }, connector.label));
    }
    if (!first && mode === 'catalog' && !editing) first = connectors.find(item => item.available && Object.hasOwn(panes, item.id));
    fill(body, editing ? null : choices, content);
    if (unavailable.childElementCount) body.append(h('section', null, h('h4', null, 'Unavailable'), unavailable));
    if (first) choose(first);
    if (dialog.ownerDocument.activeElement === dialog.querySelector('button')) {
      (content.querySelector('input, textarea, select, button') || choices.firstChild)?.focus();
    }
  }
}

function tableList(inventory, initial, editing, output, focus, select) {
  const tables = editing ? inventory.filter(table => !table.same_pipeline) : inventory;
  const current = editing?.fields.location;
  const unlisted = current && !tables.some(table => table.location === current);
  const empty = editing ? 'No external tables available.' : 'No tables in this catalog yet.';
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
    count.textContent = !tables.length ? empty : !matches.length
      ? 'No matching tables. Try another name or schema.' : matches.length + (matches.length === 1 ? ' table' : ' tables');
    fill(list, matches.map(table => {
      const name = qualifiedName(table);
      const columns = table.columns || [];
      const node = table.same_pipeline && output(table.name);
      const isCurrent = current && table.location === current;
      const action = isCurrent ? h('strong', null, 'Current table') : table.same_pipeline
        ? node && h('button', { class: 'btn sm', 'aria-label': 'Focus output ' + name, onclick: () => focus(node) }, 'Focus output')
        : table.location && h('button', { class: 'btn sm primary', 'aria-label': 'Use table ' + name,
            onclick: () => select(table.location) }, 'Use table');
      return h('article', { 'aria-current': isCurrent ? 'true' : null },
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
  return h('div', null,
    unlisted ? h('p', { title: current }, 'Current path ', pathTail(current), ' is not listed.') : null,
    h('div', { class: 'ed-source-filters' }, field('Search catalog', query), field('Schema', schema)), count, list);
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

function kafkaSetup() {
  return h('div', null, 'No Kafka profiles configured. Set ',
    h('code', null, 'STREAM_KAFKA_<PROFILE>_BROKERS'), ' on the server.');
}

function kafkaForm(profiles, use, editing) {
  if (!profiles.length) return kafkaSetup();
  const connection = h('select', { class: 'select', required: true },
    h('option', { value: '' }, 'Choose a profile'), profiles.map(name => h('option', { value: name }, name)));
  if (editing && profiles.includes(editing.fields.connection)) connection.value = editing.fields.connection;
  const topic = h('input', { class: 'input', placeholder: 'orders', autocomplete: 'off', required: true, pattern: '.*\\S.*' });
  return h('form', { onsubmit(event) {
    event.preventDefault();
    const fields = { connection: connection.value };
    if (!editing) fields.topic = topic.value.trim();
    use('read_kafka', fields);
  } }, h('div', { class: 'ed-source-filters' },
    field('Connection profile', connection, { help: 'Credentials stay on the server.' }),
    editing ? null : field('Topic', topic)),
    h('div', { class: 'row' }, h('button', { class: 'btn primary' }, editing ? 'Use profile' : 'Add Kafka topic')));
}

function folderForm(example, use, delta = false, editing = null) {
  const folder = h('input', { class: 'input', placeholder: example, required: true, autocomplete: 'off',
    value: editing?.fields.location || '', pattern: delta ? '.*\\S.*' : example.split(':')[0] + '://[^\\/ ]+.*' });
  const format = h('select', { class: 'select' });
  if (!delta) {
    const spec = kindOf('read_files').fields.find(item => item.name === 'format');
    for (const choice of spec.choices) format.append(h('option', null, choice));
    format.value = spec.default;
  }
  folder.addEventListener('input', () => folder.setCustomValidity(''));
  return h('form', { onsubmit(event) {
    event.preventDefault();
    const path = folder.value.trim();
    // Azure's container@account is part of the storage address.
    const url = URL.parse(path);
    if (url?.host && (url.search || url.hash || url.password || (url.username && url.protocol !== 'abfss:'))) {
      folder.setCustomValidity('Use a storage path without credentials, query parameters or fragments.');
      folder.reportValidity();
      return;
    }
    if (delta) use('read_delta', { location: path });
    else use('read_files', { folder: path, format: format.value });
  } }, h('div', { class: 'ed-source-filters' },
    field(delta ? 'Delta table folder or URL' : 'Folder', folder,
      { help: 'Use the server’s credentials. Keep keys and tokens out of the path.' }),
    delta ? null : field('Format', format)),
    h('div', { class: 'row' }, h('button', { class: 'btn primary' }, editing ? 'Use folder' : delta ? 'Add Delta table' : 'Add files')));
}
