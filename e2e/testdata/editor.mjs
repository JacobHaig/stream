// Run by TestServeEditorBrowser against its private stream serve process.
// Chromium's debugging pipe needs no packages, shared profile or open port.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { spawn } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';

const [, , base, profile, sqlPath] = process.argv;
assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
assert(Number(new URL(base).port) > 8081 && profile && sqlPath);
const browser = spawn(process.env.STREAM_CHROMIUM, [
  '--headless', '--remote-debugging-pipe', '--no-first-run', '--disable-background-networking',
  '--user-data-dir=' + profile, 'about:blank',
], { stdio: ['ignore', 'ignore', 'inherit', 'pipe', 'pipe'] });

let serial = 0, buffer = '';
const pending = new Map();
const responses = new Map();
function send(method, params = {}, sessionId) {
  return new Promise((resolve, reject) => {
    const id = ++serial;
    pending.set(id, { resolve, reject });
    browser.stdio[3].write(JSON.stringify({ id, method, params, sessionId }) + '\0');
  });
}
browser.stdio[4].setEncoding('utf8').on('data', data => {
  const messages = (buffer + data).split('\0');
  buffer = messages.pop();
  for (const message of messages) {
    const { id, result, error, method, params, sessionId } = JSON.parse(message);
    if (method === 'Network.responseReceived' && params.response.url === base + '/api/editor/deploy') {
      responses.set(sessionId, params.requestId);
    }
    if (!id) continue;
    const request = pending.get(id);
    pending.delete(id);
    if (error) request.reject(Error(error.message));
    else request.resolve(result);
  }
});

async function tab(width, height, mobile) {
  const { targetId } = await send('Target.createTarget', { url: 'about:blank' });
  const { sessionId } = await send('Target.attachToTarget', { targetId, flatten: true });
  const call = (method, params) => send(method, params, sessionId);
  await call('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile });
  if (mobile) await call('Emulation.setTouchEmulationEnabled', { enabled: true });
  await call('Network.enable');
  await call('Page.navigate', { url: base + '/#/editor/medallion' });

  async function read(expression) {
    const { result, exceptionDetails } = await call('Runtime.evaluate', {
      expression: '((find) => (' + expression + '))(selector => document.querySelector(selector))',
      returnByValue: true,
    });
    if (exceptionDetails) throw Error(exceptionDetails.exception.description);
    return result.value;
  }
  async function wait(expression) {
    const end = Date.now() + 8000;
    do {
      const value = await read(expression);
      if (value) return value;
      await delay(40);
    } while (Date.now() < end);
    throw Error(expression + '\n' + await read('document.body.innerText'));
  }
  async function point(selector, fraction = 0.5) {
    const target = 'find(' + JSON.stringify(selector) + ')';
    await wait(target + '?.getClientRects().length');
    return read(`(() => {
      const element = ${target};
      element.scrollIntoView({block:'center',inline:'center',behavior:'instant'});
      const box = element.getBoundingClientRect();
      return { x: box.left + box.width * ${fraction}, y: box.top + box.height / 2 };
    })()`);
  }
  async function click(selector, drop) {
    const start = await point(selector);
    if (mobile) {
      await call('Input.dispatchTouchEvent', { type: 'touchStart', touchPoints: [start] });
      await call('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] });
      return;
    }
    const mouse = (type, point) => call('Input.dispatchMouseEvent', { type, ...point, button: 'left', clickCount: 1 });
    await mouse('mousePressed', start);
    if (drop) await mouse('mouseMoved', drop);
    await mouse('mouseReleased', drop || start);
  }
  async function key(key, modifiers = 0) {
    for (const type of ['rawKeyDown', 'keyUp']) await call('Input.dispatchKeyEvent', { type, key, modifiers });
  }
  async function field(name, text) {
    const selector = '[data-owner][data-field=' + name + ']';
    await wait(`find('${selector}')?.getClientRects().length`);
    await read(`find('${selector}').select()`);
    await call('Input.insertText', { text });
    await wait(`find('${selector}')?.value === ${JSON.stringify(text)}`);
  }
  await wait("find('#ed-health')?.textContent === '3 valid steps'");
  return { click, point, key, field, wait, read, call, sessionId };
}

const node = kind => '.ed-node[data-kind=' + kind + ']';
const deployments = [];

async function saved(threshold) {
  const document = await (await fetch(base + '/api/editor/document/medallion')).json();
  assert.deepEqual(document.nodes.map(node => [node.kind, node.fields]), [
    ['read_files', { folder: 'landing', format: 'json' }],
    ['filter', { condition: 'amount > ' + threshold }],
    ['materialized_view', { name: 'orders' }],
  ]);
  return document.revision;
}

async function deploy(page, threshold) {
  await page.wait("find('#ed-deploy-btn:enabled') && find('#ed-changes .dec-recompute')");
  assert.equal(await page.read('document.documentElement.scrollWidth'), await page.read('innerWidth'));
  await page.click('#ed-deploy-btn');
  await page.wait("find('#ed-changes')?.innerText.includes('Completed')");
  const link = await page.read("find('#ed-changes a').hash");
  assert.match(link, /^#\/pipelines\/medallion\/updates\/[1-9]\d*$/);
  const requestId = responses.get(page.sessionId);
  const result = JSON.parse((await page.call('Network.getResponseBody', { requestId })).body);
  assert.equal(result.update_id, link.split('/').pop());
  assert.equal(result.revision, await saved(threshold));
  assert.equal(await readFile(sqlPath, 'utf8'), result.sql);
  await page.click('#ed-tab-sql');
  assert.equal(await page.wait("find('#ed-sql')?.textContent"), result.sql);
  deployments.push(result);
  console.error('Completed', link, result.sql);
}

async function sample(page, output, inputs, dropped) {
  await page.click('#ed-preview-btn');
  await page.wait("find('.insp-body table') && find('.insp-prov').innerText.includes('nothing written')");
  const rows = () => page.read(`[...document.querySelectorAll('.insp-body table')].map(table =>
    [...table.querySelectorAll('tbody tr')].map(row => Number(row.lastElementChild.innerText)).sort())`);
  assert.deepEqual(await rows(), [output]);
  if (!inputs) return;
  await page.click('.insp-bar .tabs button:nth-child(2)');
  await page.wait("find('.insp-counts')");
  assert.deepEqual(await rows(), dropped ? [inputs, output, dropped] : [inputs, output]);
}

async function workflow() {
  const desktop = await tab(1440, 960, false);
  const { click, point, key, field, wait } = desktop;
  for (const kind of ['materialized_view', 'filter', 'read_files']) {
    await click('#ed-fit-btn');
    await click(node(kind));
    await key('Delete');
    await wait(`!find('${node(kind)}')`);
  }
  // Leave each field focused when dragging the next tool. Its change
  // event can fire after the panel has switched to the newly dropped step.
  for (const [kind, name, value, position] of [
    ['read_files', 'folder', 'landing', 0.17],
    ['filter', 'condition', 'amount > 500', 0.5],
    ['materialized_view', 'name', 'orders', 0.83],
  ]) {
    await click('.ed-tool[data-kind=' + kind + ']', await point('#ed-canvas', position));
    await field(name, value);
  }
  await wait("find('#ed-health').textContent === '3 valid steps' && document.querySelectorAll('.ed-edge').length === 2");
  await click('#ed-fit-btn');
  await click(node('read_files'));
  await sample(desktop, [100, 700, 900]);
  await click('#ed-fit-btn');
  await click(node('materialized_view'));
  await sample(desktop, [700, 900], [700, 900]);
  await click('#ed-fit-btn');
  await click(node('filter'));
  await wait("find('#ed-panel').innerText.includes('boolean')");
  await sample(desktop, [700, 900], [100, 700, 900], [100]);
  // Find and edit via the keyboard, undo and redo, then check with Ctrl+Enter.
  const control = 2;
  await key('f', control);
  await wait("find('dialog[open] input:focus')");
  await desktop.call('Input.insertText', { text: 'Filter' });
  await key('Enter');
  await wait("document.activeElement.dataset.kind === 'filter'");
  await key('Enter');
  await wait("document.activeElement.dataset.field === 'condition'");
  await desktop.call('Input.insertText', { text: 'amount > 550' });
  await key('z', control);
  await wait("find('#ed-field-condition').value === 'amount > 500'");
  await key('z', control | 8); // Shift
  await wait("find('#ed-field-condition').value === 'amount > 550'");
  await key('z', control);
  await wait("find('#ed-field-condition').value === 'amount > 500'");
  await key('Escape');
  await key('Enter', control);
  await deploy(desktop, 500);

  const phone = await tab(320, 800, true);
  for (const [choice, threshold] of [['theirs', 600], ['mine', 650]]) {
    await phone.click('#ed-fit-btn');
    await phone.click(node('filter'));
    await phone.field('condition', 'amount > 800');
    await phone.wait("find('#ed-health').textContent === '3 valid steps'");
    await click(node('filter'));
    await field('condition', 'amount > ' + threshold);
    await click('#ed-save-btn');
    await phone.wait("find('#ed-compare-btn').getClientRects().length");
    assert(await phone.read("find('#ed-save-btn').disabled"));
    const before = await saved(threshold);
    const savedSQL = await readFile(sqlPath, 'utf8');
    assert(savedSQL.includes('amount > ' + threshold));
    await phone.click('#ed-compare-btn');
    await phone.click('.ed-merge input[value=' + choice + ']');
    await phone.click('.ed-merge button.primary:enabled');
    await phone.wait("!find('.ed-merge') && find('#ed-health').textContent === '3 valid steps'");
    assert.equal(await phone.read("find('#ed-field-condition').value"), 'amount > ' + (choice === 'mine' ? 800 : threshold));
    assert.equal(await saved(threshold), before);
    assert.equal(await readFile(sqlPath, 'utf8'), savedSQL);
    console.error('Resolved conflict', choice, threshold);
  }
  await sample(phone, [900], [100, 700, 900], [100, 700]);
  await phone.click('#ed-check-btn');
  await deploy(phone, 800);

  // The other pipeline owns this name. The failed swap must leave the
  // deployed SQL and its saved layout intact.
  await phone.click('#ed-fit-btn');
  await phone.click(node('materialized_view'));
  await phone.field('name', 'taken');
  await phone.click('#ed-check-btn');
  await phone.click('#ed-deploy-btn:enabled');
  await phone.wait("find('#ed-changes')?.innerText.includes('table names must be unique across pipelines')");
  assert.equal(await saved(800), deployments[1].revision);
}

try {
  await workflow();
  console.log(JSON.stringify(deployments));
} finally {
  await send('Browser.close');
}
