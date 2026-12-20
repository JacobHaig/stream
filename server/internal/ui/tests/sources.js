// Mount a real editor with small, pipeline-scoped API responses.
import { mount } from '../js/pages/editor.js';

const find = selector => document.querySelector(selector);
const result = find('#result');
const pipeline = 'sales';
const outputs = [{ name: 'rows', label: 'Rows' }];
const inputs = [{ name: 'in', label: 'Input' }];
const kinds = [
  { name: 'read_files', group: 'source', label: 'Read files', inputs: [], outputs, summary: '{folder}',
    fields: [{ name: 'folder', type: 'folder', label: 'Folder' },
      { name: 'format', type: 'choice', label: 'Format', choices: ['json', 'csv'], default: 'json' }] },
  { name: 'read_manual', group: 'source', label: 'Enter rows', inputs: [], outputs, summary: 'CSV with a header',
    fields: [{ name: 'csv', type: 'manual_csv', label: 'Data' }] },
  { name: 'read_table', group: 'source', label: 'Read table', inputs: [], outputs, summary: '{location}',
    fields: [{ name: 'location', type: 'catalog_table', label: 'Location' }] },
  { name: 'read_kafka', group: 'source', label: 'Read Kafka', inputs: [], outputs, summary: '{connection} · {topic}',
    fields: [{ name: 'connection', type: 'kafka_connection', label: 'Connection' }, { name: 'topic', type: 'text', label: 'Topic' }] },
  { name: 'read_delta', group: 'source', label: 'Read Delta', inputs: [], outputs, summary: '{location}',
    fields: [{ name: 'location', type: 'text', label: 'Folder' }] },
  { name: 'filter', group: 'transform', label: 'Filter', inputs, outputs, fields: [] },
  { name: 'materialized_view', group: 'sink', label: 'Materialized view', inputs, outputs,
    fields: [{ name: 'name', label: 'Name' }] },
];
const tables = [
  { catalog: 'main', schema: 'ingest', name: 'orders', type: 'Streaming table', location: 'lake/ingest/orders',
    columns: [{ name: 'customer_id', type: 'bigint' }, { name: 'amount', type: 'double' }], same_pipeline: false },
  { catalog: 'main', schema: pipeline, name: 'totals', type: 'Materialized view', location: 'lake/sales/totals',
    columns: [{ name: 'total', type: 'double' }], same_pipeline: true },
];
const connectors = [
  ['catalog', 'Catalog', true, 'Use a table from the catalog.'],
  ['manual', 'Manual data', true, 'Enter a few rows.'],
  ['local', 'Local files', true, 'Browse folders in this project.'],
  ['s3', 'S3', true, 'Read a folder in S3.'],
  ['adls', 'ADLS', true, 'Read a folder in Azure Data Lake Storage.'],
  ['kafka', 'Kafka', false, 'Reading topics is not supported.'],
  ['delta', 'Delta Lake', false, 'Delta logs are not supported.'],
].map(([id, label, available, description]) => ({ id, label, available, description }));

const kafka = connectors.find(entry => entry.id === 'kafka');
const delta = connectors.find(entry => entry.id === 'delta');
const azure = connectors.find(entry => entry.id === 'adls');
function enableConnectors() {
  Object.assign(kafka, { available: true, description: 'Read a Kafka topic.' });
  Object.assign(delta, { available: true, description: 'Read a Delta Lake table.' });
}
let profiles = [];
let draft;
let fail = false;
window.EventSource = class extends EventTarget { close() {} };
window.fetch = async (path, options) => {
  switch (path) {
    case '/api/editor/catalog': return Response.json({ editable: true, kinds });
    case '/api/editor/document/sales': return Response.json({ schema_version: 1, pipeline, nodes: [], edges: [] });
    case '/api/editor/sources?pipeline=sales': return fail
      ? Response.json({ error: 'Catalog offline' }, { status: 503 }) : Response.json({ tables, connectors, kafka_connections: profiles });
    case '/api/editor/folders?path=': return Response.json({ top: true, folders: [], path: '' });
    case '/api/editor/validate':
      draft = JSON.parse(options.body).document;
      return Response.json({ nodes: {}, problems: [], took_ms: 1, sql: '' });
    default: throw Error('Unexpected request ' + path);
  }
};

function check(ok, detail) { if (!ok) throw Error(detail); }
async function until(test) {
  for (let attempt = 0; attempt < 100; attempt++) {
    if (test()) return;
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  throw Error('Timed out waiting for ' + test);
}
function change(selector, value) {
  const input = find(selector);
  input.value = value;
  input.dispatchEvent(new Event('input'));
}

async function run() {
  const page = await mount({ args: { pipeline }, query: new URLSearchParams(location.search), setCrumbs() {} });
  find('main').append(page.el);
  if (location.search.includes('manual')) {
    enableConnectors();
    profiles = ['events', 'production'];
    result.textContent = 'Ready';
    return;
  }
  const search = '.ed-sources input[type=search]';
  const add = '#ed-add-source';
  fail = true;
  find('.ed-start').click();
  await until(() => find('.ed-sources [role=alert]'));
  fail = false;
  find('.ed-source-body button').click();
  await until(() => find(search));
  check(find('.ed-source-unavailable').textContent.includes('Delta logs'), 'Missing connector reason');
  const schema = find('.ed-sources select');
  schema.value = 'main.sales';
  schema.dispatchEvent(new Event('change'));
  check(!find('.ed-table-list button'), 'Do not read missing output by location');
  schema.value = '';
  check(!find('[data-connector=delta]') && !find('[data-connector=kafka]'), 'Unavailable source selectable');
  change(search, 'CUSTOMER_ID');
  check(find('.ed-table-list details[open]').textContent.includes('amount'), 'Column search');
  find('.ed-table-list button').click();
  await until(() => draft.nodes.length === 1);
  check(draft.nodes[0].fields.location === tables[0].location, 'Location');
  find('#ed-undo-btn').click();
  await until(() => !draft.nodes.length);
  find('#ed-redo-btn').click();
  await until(() => draft.nodes.length === 1);
  check(draft.nodes[0].fields.location === tables[0].location, 'Redo source');
  find('.ed-tool[data-kind=materialized_view]').click();
  change('#ed-field-name', 'totals');
  find(add).click();
  await until(() => find(search));
  change(search, 'sales.totals');
  find('.ed-table-list button').click();
  find('.ed-tool[data-kind=filter]').click();
  await until(() => draft.nodes.length === 3);
  check(draft.edges[1].from === draft.nodes[1].id && draft.nodes[2].kind === 'filter', 'Reuse named output');
  for (const [connector, folder] of [['s3', 's3://bucket/orders/'], ['adls', 'abfss://data@orders.dfs.core.windows.net/path/']]) {
    find(add).click();
    await until(() => find(search));
    find('[data-connector=' + connector + ']').click();
    change('.ed-sources form input', folder);
    find('.ed-sources form button').click();
    await until(() => draft.nodes.at(-1).fields.folder === folder);
  }
  // Manual rows.
  find('.ed-tool[data-kind=read_manual]').click();
  const csv = '.ed-manual .field textarea';
  const save = '.ed-manual button.primary';
  const cell = '.ed-manual-grid [aria-label="Row 1, column 2"]';
  await until(() => find(csv));
  const clipboardData = new DataTransfer();
  clipboardData.setData('text/plain', 'id\tname\r\n1\tAda, Lee\r\n2\tLin');
  find(csv).dispatchEvent(new ClipboardEvent('paste', { clipboardData, cancelable: true }));
  check(find(cell).value === 'Ada, Lee', 'Paste spreadsheet');
  clipboardData.setData('text/plain', 'Lin\tNYC\nJay\tParis');
  find(cell).dispatchEvent(new ClipboardEvent('paste', { clipboardData, cancelable: true }));
  check(find('.ed-manual-grid [aria-label="Row 2, column 3"]').value === 'Paris', 'Extend grid on paste');
  change(csv, 'id,name\n1,"Ada, ""A""\nLee"');
  check(find(cell).value === 'Ada, "A"\nLee', 'Quoted line break');
  change(cell, 'Lin, "L"');
  const expected = 'id,name\n1,"Lin, ""L"""';
  check(find(csv).value === expected, 'Serialize grid');
  find(save).click();
  await until(() => draft.nodes.at(-1).fields.csv === expected);
  check(find('.ed-node[data-kind=read_manual]').getAttribute('aria-label').includes('id,name'), 'Identify the manual source by its header');
  find('.ed-form button').click();
  check(find(csv).value === expected, 'Reopen data');
  for (const invalid of ['id,name', 'id,\n1,Ada', 'id,name\n1', 'id,name\n1,"Lin', 'id\n' + 'é'.repeat(32767)]) {
    change(csv, invalid);
    check(find(save).disabled, 'Invalid CSV accepted');
  }
  change(csv, 'id\n' + 'x'.repeat(65533));
  check(!find(save).disabled, '64 KiB boundary');
  find('.ed-manual details button').click();
  find(save).click();
  await until(() => draft.nodes.at(-1).fields.csv.startsWith('order_id'));
  find('#ed-undo-btn').click();
  await until(() => draft.nodes.at(-1).fields.csv === expected);
  enableConnectors();
  azure.available = false;
  azure.description = 'Azure access is disabled.';
  find('.ed-tool[data-kind=read_kafka]').click();
  await until(() => find('.ed-source-body code'));
  check(find('.ed-source-body code').textContent === 'STREAM_KAFKA_<PROFILE>_BROKERS', 'Profile setup');
  check(!find('[data-connector=adls]') && find('.ed-source-unavailable').textContent.includes('Azure access'), 'ADLS unavailable');
  find('.ed-sources button').click();
  profiles = ['events', 'production'];
  find('.ed-tool[data-kind=read_kafka]').click();
  await until(() => find('.ed-sources form select'));
  const profile = '.ed-sources form select';
  const submit = '.ed-sources form button';
  change(profile, 'events');
  change('.ed-sources form input', 'orders');
  find(submit).click();
  await until(() => draft.nodes.at(-1).kind === 'read_kafka');
  check(JSON.stringify(draft.nodes.at(-1).fields) === '{"connection":"events","topic":"orders"}', 'Kafka fields');
  find('.ed-form button').click();
  await until(() => find(profile));
  check(find(profile).value === 'events', 'Current profile');
  change(profile, 'production');
  find(submit).click();
  await until(() => draft.nodes.at(-1).fields.connection === 'production');
  check(draft.nodes.at(-1).fields.topic === 'orders', 'Profile change preserves topic');
  find('.ed-tool[data-kind=read_delta]').click();
  await until(() => find(submit));
  change('.ed-sources form input', 's3://bucket/table?token=example');
  find(submit).click();
  check(!find('.ed-sources form').checkValidity(), 'Signed URL accepted');
  change('.ed-sources form input', 's3://bucket/table');
  find(submit).click();
  await until(() => draft.nodes.at(-1).kind === 'read_delta');
  check(draft.nodes.at(-1).fields.location === 's3://bucket/table', 'Delta URL');
  find('.ed-form button').click();
  await until(() => find(submit));
  change('.ed-sources form input', 'local/orders');
  find(submit).click();
  await until(() => draft.nodes.at(-1).fields.location === 'local/orders');
  result.textContent = 'PASS';
}
run().catch(error => { result.textContent = 'FAIL ' + error.message; throw error; });
