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
  { name: 'read_table', group: 'source', label: 'Read table', inputs: [], outputs, summary: '{location}',
    fields: [{ name: 'location', type: 'catalog_table', label: 'Location' }] },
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
  ['local', 'Local files', true, 'Browse folders in this project.'],
  ['s3', 'S3', true, 'Read a folder in S3.'],
  ['adls', 'ADLS', true, 'Read a folder in Azure Data Lake Storage.'],
  ['kafka', 'Kafka', false, 'Reading topics is not supported.'],
  ['delta', 'Delta Lake', false, 'Delta logs are not supported.'],
].map(([id, label, available, description]) => ({ id, label, available, description }));

let draft;
let fail = false;
window.EventSource = class extends EventTarget { close() {} };
window.fetch = async (path, options) => {
  switch (path) {
    case '/api/editor/catalog': return Response.json({ editable: true, kinds });
    case '/api/editor/document/sales': return Response.json({ schema_version: 1, pipeline, nodes: [], edges: [] });
    case '/api/editor/sources?pipeline=sales': return fail
      ? Response.json({ error: 'Catalog offline' }, { status: 503 }) : Response.json({ tables, connectors });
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
  if (location.search.includes('manual')) { result.textContent = 'Ready'; return; }
  const search = '.ed-sources input[type=search]';
  const add = '#ed-add-source';
  fail = true;
  find('.ed-start').click();
  await until(() => find('.ed-sources [role=alert]'));
  fail = false;
  find('.ed-source-body button').click();
  await until(() => find(search));
  check(find('.ed-source-unavailable').textContent.includes('Delta logs'), 'Missing connector reason');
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
  result.textContent = 'Passed';
}
run().catch(error => { result.textContent = error.message; throw error; });
