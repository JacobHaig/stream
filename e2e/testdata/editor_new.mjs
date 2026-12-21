// TestServeEditorNewPipelinesBrowser supplies a disposable project and browser profile.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const [, , base, profile, project] = process.argv;
assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
assert(Number(new URL(base).port) > 8081 && profile && project);
const browser = spawn(process.env.STREAM_CHROMIUM, [
  '--headless', '--remote-debugging-pipe', '--no-first-run', '--disable-background-networking',
  '--user-data-dir=' + profile, 'about:blank',
], { stdio: ['ignore', 'ignore', 'inherit', 'pipe', 'pipe'] });

// One tab, one command at a time over Chromium's debugging pipe.
let serial = 0, sessionId;
async function* replies() {
  let buffer = '';
  for await (const data of browser.stdio[4].setEncoding('utf8')) {
    const messages = (buffer + data).split('\0');
    buffer = messages.pop();
    for (const message of messages) {
      const reply = JSON.parse(message);
      if (reply.id) yield reply;
    }
  }
}
const responses = replies();
async function call(method, params = {}) {
  browser.stdio[3].write(JSON.stringify({ id: ++serial, method, params, sessionId }) + '\0');
  const { value } = await responses.next();
  assert.equal(value?.id, serial, method);
  if (value.error) throw Error(value.error.message);
  return value.result;
}

async function read(expression) {
  const { result, exceptionDetails } = await call('Runtime.evaluate', {
    expression: '((find) => (' + expression + '))(selector => document.querySelector(selector))',
    returnByValue: true, awaitPromise: true,
  });
  if (exceptionDetails) throw Error(exceptionDetails.exception.description);
  return result.value;
}

async function wait(expression) {
  const end = Date.now() + 10000;
  do {
    const result = await read(expression);
    if (result) return result;
    await delay(40);
  } while (Date.now() < end);
  throw Error(expression + '\n' + await read('document.body.innerText'));
}

async function click(selector) {
  // Let layout settle and wait for any toast covering the target to clear.
  const point = await wait(`(async () => {
    const element = find(${JSON.stringify(selector)});
    if (!element?.getClientRects().length || element.disabled) return;
    element.scrollIntoView({ block: 'center', behavior: 'instant' });
    await new Promise(requestAnimationFrame);
    const box = element.getBoundingClientRect();
    const point = { x: box.left + box.width / 2, y: box.top + box.height / 2 };
    if (element.contains(document.elementFromPoint(point.x, point.y))) return point;
  })()`);
  for (const type of ['mousePressed', 'mouseReleased']) {
    await call('Input.dispatchMouseEvent', { type, ...point, button: 'left', clickCount: 1 });
  }
}

async function fill(selector, text) {
  await click(selector);
  await read(`find('${selector}').select()`);
  await call('Input.insertText', { text });
  await wait(`find('${selector}')?.value === ${JSON.stringify(text)}`);
}

async function choose(selector, value) {
  await read(`find('${selector}').focus()`);
  for (const key of value) {
    await call('Input.dispatchKeyEvent', { type: 'keyDown', key, text: key });
    await call('Input.dispatchKeyEvent', { type: 'keyUp', key });
  }
  await wait(`find('${selector}').value === '${value}'`);
}

// Deploy against an offline profile. The server accepts the definition
// and starts an update without needing Kafka for schema discovery.
async function kafkaWorkflow() {
  await click('a[href="#/editor"]');
  await fill('#ed-new-name', 'events');
  await click('#ed-new-btn');
  await click('.ed-tool[data-kind=read_kafka]');
  await wait("find('.ed-sources form select option[value=editortest]')");
  await choose('.ed-sources form select', 'editortest');
  await fill('.ed-sources form input', 'orders');
  await click('.ed-sources form button.primary');
  await wait("find('#ed-field-max_records')?.placeholder === '100000'");
  assert.equal(await read("find('#ed-field-max_bytes').placeholder"), '32 MiB');
  assert.equal(await read("find('#ed-field-include_headers').selectedOptions[0].text"), 'Default (false)');
  await fill('#ed-field-max_records', '1023');
  await wait("find('#ed-health')?.title.includes('1024')");
  await fill('#ed-field-max_records', '4096');
  await fill('#ed-field-max_bytes', '8 MiB');
  await choose('#ed-field-include_headers', 'true');
  await click('.ed-tool[data-kind=streaming_table]');
  await fill('#ed-field-name', 'messages');
  await wait("find('#ed-health').textContent === '2 valid steps'");
  const options = "maxRecordsPerEpoch => 4096, maxBytesPerEpoch => '8 MiB', includeHeaders => true";
  await click('#ed-tab-sql');
  await wait(`find('#ed-sql')?.textContent.includes(${JSON.stringify(options)})`);
  await click('#ed-save-btn');
  await wait("find('#ed-status').innerText.includes('Saved events/events.sql')");
  const path = join(project, 'events/events.sql');
  const saved = await readFile(path, 'utf8');
  assert(saved.includes(options), saved);
  await click('#ed-check-btn');
  await wait("find('#ed-changes .dec-new')");
  await click('#ed-deploy-btn:enabled');
  await wait(`find('#ed-changes a[href^="#/pipelines/events/updates/"]')`);
  assert.equal(await readFile(path, 'utf8'), saved);
  await click('a[href="#/editor"]');
  await click('#ed-index-list a[href="#/editor/events"]');
  await wait("find('#ed-health')?.textContent === '2 valid steps'");
  await click('#ed-fit-btn');
  await click('.ed-node[data-kind=read_kafka]');
  for (const [name, value] of Object.entries({ connection: 'editortest', topic: 'orders',
    max_records: '4096', max_bytes: '8 MiB', include_headers: 'true' })) {
    await wait(`find('#ed-field-${name}')?.value === '${value}'`);
  }
}

const cases = [
  { pipeline: 'sales', folder: 'orders', table: 'large_orders',
    condition: 'amount >= 50', keep: row => row.amount >= 50,
    edit: 'amount > 80', revised: row => row.amount > 80 },
  { pipeline: 'traffic', folder: 'views', table: 'selected_views',
    condition: "page = '/cart'", keep: row => row.page === '/cart',
    edit: "page = '/home'", revised: row => row.page === '/home' },
];

async function create({ pipeline, folder, table, condition }) {
  await fill('#ed-new-name', pipeline);
  await click('#ed-new-btn');
  await click('#ed-add-source');
  await click('[data-connector=local]');
  await click('dialog[open] .primary');
  await click(`.ed-folder-item[data-path="${folder}"]`);
  await click('#ed-folder-use');
  await click('.ed-tool[data-kind=filter]');
  await fill('#ed-field-condition', 'missing_amount > 0');
  await click('.ed-tool[data-kind=materialized_view]');
  await fill('#ed-field-name', table);
  await click('#ed-tidy-btn');
  await wait("find('#ed-health')?.title.includes('missing_amount')");
  console.log(pipeline, await read("find('#ed-health').title"));
  const before = await read("find('#ed-status').innerText");
  await click('#ed-save-btn');
  const failure = await wait(`find('#ed-save-btn:enabled') && find('#ed-status').innerText !== ${JSON.stringify(before)}
    && find('#ed-status').innerText`);
  assert.match(failure, /missing_amount/);
  console.log('Save rejected:', failure);
  await assert.rejects(readFile(join(project, pipeline, pipeline + '.sql')), { code: 'ENOENT' });
  await click('#ed-health');
  await wait("find('#ed-field-condition:focus')");
  await fill('#ed-field-condition', condition);
  await wait("find('#ed-health').textContent === '3 valid steps'");
}

async function inspectRows(selector, expected, draft) {
  await wait(`find('${selector} tbody tr')`);
  const { columns, rows } = await read(`(() => {
    const table = find('${selector}');
    const columns = ${draft}
      ? [...table.querySelectorAll('.insp-col > span:first-child')].map(cell => cell.textContent)
      : [...table.querySelectorAll('th')].map(cell => cell.firstChild.textContent);
    const rows = [...table.tBodies[0].rows].map(row =>
      [...row.cells].slice(${draft ? 2 : 0}).map(cell => cell.textContent));
    return { columns, rows };
  })()`);
  assert.deepEqual([...columns].sort(), [...new Set(expected.flatMap(Object.keys))].sort());
  assert.deepEqual(rows.sort(), expected.map(row => columns.map(name => String(row[name] ?? null))).sort());
  if (!draft) console.log('Committed', columns, rows);
}

async function preview(kind, expected) {
  await click('#ed-fit-btn');
  await click(`.ed-node[data-kind=${kind}]`);
  // Read the automatic sample on selection, then request a fresh one.
  await wait("find('.insp-prov')?.innerText.includes('nothing written')");
  await inspectRows('.insp-body table', expected, true);
  await click('#ed-preview-btn');
  await wait("find('.insp-prov')?.innerText.includes('nothing written')");
  await inspectRows('.insp-body table', expected, true);
}

async function reopen(pipeline) {
  await click(`#ed-index-list a[href="#/editor/${pipeline}"]`);
  await wait("find('#ed-health')?.textContent === '3 valid steps'");
}

async function deploy({ pipeline, table }, output, decision) {
  await click('#ed-check-btn');
  await wait(`find('#ed-changes .dec-${decision}')`);
  await click('#ed-deploy-btn:enabled');
  const result = await wait("find('#ed-changes .ed-breaking')?.innerText || (find('#ed-changes')?.innerText.includes('Completed') && 'Completed')");
  assert.equal(result, 'Completed');
  const link = `#ed-changes a[href^="#/pipelines/${pipeline}/updates/"]`;
  const update = await wait(`find('${link}')?.hash`);
  console.log(update, decision);
  await click(link);
  await click(`a[href="#/pipelines/${pipeline}/tables/${table}"]`);
  await wait("find('.tabs button:nth-child(2)')?.innerText === 'Data preview'");
  await click('.tabs button:nth-child(2)');
  await inspectRows('.preview-grid table', output, false);
  return BigInt(update.split('/').pop());
}

async function workflow(test) {
  const { pipeline, folder, keep } = test;
  const input = (await readFile(join(project, folder, 'data.json'), 'utf8')).trim().split('\n').map(JSON.parse);
  const output = input.filter(keep);
  await click('a[href="#/editor"]');
  await create(test);
  await preview('read_files', input);
  await click('#ed-tab-step');
  await wait("find('#ed-step-sql')?.textContent.includes('read_files')");
  assert(!await read("find('#ed-step-sql').textContent.includes('WHERE')"));
  await click('[aria-label="Next step"]');
  await wait("find('#ed-step-sql')?.textContent.includes('WHERE')");
  await click('#ed-tab-rows');
  await inspectRows('.insp-body table', output, true);
  await preview('materialized_view', output);
  await click('#ed-save-btn');
  await wait(`find('#ed-status').innerText.includes('Saved ${pipeline}/${pipeline}.sql')`);
  const sqlPath = join(project, pipeline, pipeline + '.sql');
  const saved = await readFile(sqlPath, 'utf8');
  assert(saved.includes(test.condition), saved);
  const first = await deploy(test, output, 'new');

  await click('a[href="#/editor"]');
  await reopen(pipeline);
  await click('#ed-fit-btn');
  await click('.ed-node[data-kind=filter]');
  assert.equal(await read("find('#ed-field-condition').value"), test.condition);
  await fill('#ed-field-condition', test.edit);
  await wait("find('#ed-health').textContent === '3 valid steps'");
  const revised = input.filter(test.revised);
  await preview('materialized_view', revised);
  const next = await deploy(test, revised, 'recompute');
  assert(next > first, 'replacement must link to a new update');
  assert.equal(await readFile(sqlPath, 'utf8'), saved.replace(test.condition, test.edit));
}

// Exercise the column library and verify the deployed values from the table page.
async function columnWorkflow() {
  await click('a[href="#/editor"]');
  await fill('#ed-new-name', 'regional');
  await click('#ed-new-btn');
  const add = kind => click(`.ed-tool[data-kind=${kind}]`);
  await add('read_manual');
  await fill('.ed-manual .field textarea', 'city,amount,day_text,notes\nOslo,120,2025-03-04,x\nBerlin,,2024-04-01,y');
  await click('.ed-manual button.primary');
  async function step(kind, fields) {
    await add(kind);
    for (const [name, value] of Object.entries(fields)) {
      const selector = '#ed-field-' + name;
      if (await read(`find('${selector}')?.tagName === 'SELECT'`)) {
        await choose(selector, value);
      } else await fill(selector, value);
    }
    await wait("find('#ed-rows .insp-body table tbody tr')");
  }
  await step('clean_text', { column: 'city', operation: 'upper' });
  await step('fill_missing', { column: 'amount', value: '99' });
  await step('cast_column', { column: 'day_text', type: 'date' });
  await step('date_part', { column: 'day_text', part: 'year', name: 'sale_year' });
  await step('rename_column', { column: 'amount', name: 'price' });
  await step('drop_columns', { columns: 'notes, day_text' });
  const search = '#ed-palette input[type=search]';
  await fill(search, 'Double value');
  await click('.ed-library-preset:not([hidden])');
  await wait("find('#ed-field-expression')?.value === 'price * 2'");
  await fill(search, 'Materialized view');
  await step('materialized_view', { name: 'regional_sales' });
  const expected = [
    { city: 'OSLO', sale_year: 2025, price: 120, doubled: 240 },
    { city: 'BERLIN', sale_year: 2024, price: 99, doubled: 198 },
  ];
  await inspectRows('#ed-rows .insp-body table', expected, true);
  await click('#ed-tab-step');
  await wait("find('#ed-step-sql')?.textContent.includes('price * 2')");
  await click('#ed-save-btn');
  await wait("find('#ed-status').innerText.includes('Saved regional/regional.sql')");
  await deploy({ pipeline: 'regional', table: 'regional_sales' }, expected, 'new');
}

try {
  const { targetId } = await call('Target.createTarget', { url: 'about:blank' });
  sessionId = (await call('Target.attachToTarget', { targetId, flatten: true })).sessionId;
  await call('Emulation.setDeviceMetricsOverride', { width: 1600, height: 1000, deviceScaleFactor: 1, mobile: false });
  await call('Page.navigate', { url: base });
  for (const test of cases) await workflow(test);
  await columnWorkflow();
  await kafkaWorkflow();
} finally {
  sessionId = undefined;
  await call('Browser.close');
}
