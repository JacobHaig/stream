// Serve server/internal/ui locally and open tests/dashboard.html. Only static
// assets are read. For comparisons, use the same test files on both revisions.
// The numbers include layout through offsetHeight, but exclude network and paint.
import { layout } from '../js/dag.js';

const result = document.querySelector('#result');
const times = {};
function check(condition, message) {
  if (!condition) throw Error(message);
}

async function measure(name, action) {
  const start = performance.now();
  await action();
  void document.body.offsetHeight;
  times[name] = Math.round((performance.now() - start) * 10) / 10;
}

function until(ready) {
  if (ready()) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const observer = new MutationObserver(() => {
      if (!ready()) return;
      observer.disconnect();
      clearTimeout(timer);
      resolve();
    });
    const timer = setTimeout(() => {
      observer.disconnect();
      reject(Error('Timed out waiting for ' + ready));
    }, 5000);
    observer.observe(document.body, { childList: true, subtree: true });
  });
}

async function run() {
  history.replaceState(null, '', '#/pipelines');
  const html = await fetch('../index.html').then(response => response.text());
  const shell = new DOMParser().parseFromString(html, 'text/html');
  document.body.append(shell.querySelector('#menu'), shell.querySelector('.app'));
  const data = new Map();
  await Promise.all(['info', 'pipelines', 'pipelines/ingest', 'pipelines/ingest/updates',
    'pipelines/ingest/updates/23', 'tables/ingest/bronze_events', 'log', 'workloads', 'compute'].map(async path => {
    const response = await fetch('../fixtures/api/' + path + '.json');
    data.set('/api/' + path, await response.json());
  }));
  const directory = data.get('/api/pipelines');
  const original = directory.pipelines;
  directory.pipelines = Array.from({ length: 100 }, (_, index) => index < original.length ? original[index]
    : { ...original[1], name: 'sales_' + index, upstreams: ['ingest'] });
  const log = data.get('/api/log');
  const sample = log.events;
  log.events = Array.from({ length: 500 }, (_, index) => ({ ...sample[index % sample.length], seq: 500 - index }));
  data.get('/api/pipelines/ingest/updates/23').events = log.events.slice(0, 100);
  const table = data.get('/api/tables/ingest/bronze_events');
  const versions = table.versions;
  table.versions = Array.from({ length: 100 }, (_, index) => ({ ...versions[index % versions.length], version: 100 - index }));

  let feed, lists = 0;
  window.EventSource = class extends EventTarget {
    constructor() { super(); feed = this; }
  };
  window.fetch = async (url, options) => {
    const path = url.split('?')[0];
    check(!options?.method && data.has(path), 'Unexpected request ' + url);
    if (path === '/api/pipelines') lists++;
    return Response.json(data.get(path));
  };
  await import('../js/app.js');
  const content = document.querySelector('#content');
  const count = selector => content.querySelectorAll(selector).length;
  await until(() => count('tbody tr') === 100);
  times.initialListRequests = lists;
  check(count('.dag .nodes > g') === 100, 'Missing pipeline nodes');
  const search = content.querySelector('input[type=search]');
  search.focus();
  await measure('filter', () => {
    for (const value of ['sales', 'sales_4', 'absent', '']) {
      search.value = value;
      search.dispatchEvent(new Event('input'));
      const visible = [...content.querySelectorAll('tbody tr')].filter(row => row.offsetHeight);
      check(visible.length === directory.pipelines.filter(pipe => pipe.name.includes(value)).length, 'Wrong matches for ' + value);
    }
    check(document.activeElement === search, 'Filter lost focus');
  });
  await measure('versions', async () => {
    location.hash = '#/table/ingest/bronze_events?tab=history';
    await until(() => content.querySelector('tbody tr b')?.textContent === 'v100');
    check(count('tbody tr') === 100, 'Missing history');
  });
  await measure('run', async () => {
    location.hash = '#/update/ingest/23';
    await until(() => count('[aria-label^="Show flow details"]') && count('tbody tr') >= 100);
    check(count('.dag .nodes > g') === 5, 'Missing flow graph');
  });
  await measure('events', async () => {
    document.querySelector('#nav-main a[href="#/events"]').click();
    await until(() => count('[data-event]') === 500);
  });
  content.querySelector('[data-event="490"] a').focus();
  log.events.unshift({ ...sample[0], seq: 501, message: 'New arrival' });
  log.events.pop();
  await measure('live', async () => {
    feed.dispatchEvent(new MessageEvent('event', { data: '{}' }));
    await until(() => content.querySelector('[data-event="501"]'));
    check(document.activeElement.closest('tr')?.dataset.event === '490', 'Live focus moved');
    check(count('[data-event]') === 500 && !count('[data-event="1"]'), 'Wrong live window');
  });
  await measure('updates', async () => {
    document.querySelector('#nav-main a[href="#/updates"]').click();
    await until(() => content.querySelector('h1')?.textContent === 'Updates');
    check(count('tbody tr') >= 10 && !count('[data-event]'), 'Wrong update results');
  });
  await measure('overview', async () => {
    document.querySelector('#nav-main a[href="#/"]').click();
    await until(() => count('.health-tile') && content.querySelector('h1')?.textContent === 'Overview');
    const tiles = content.querySelectorAll('.health-tile');
    const total = [...tiles].find(tile => tile.dataset.health === 'running');
    check(total && !count('.dag'), 'Overview is missing its tiles or draws a graph');
  });
  // The sidebar shows at most ten pipelines, failed and running first.
  const sidebar = document.querySelectorAll('#nav-pipelines a.pl[data-p]');
  check(sidebar.length === 10, 'Sidebar lists ' + sidebar.length + ' pipelines');
  check(document.querySelector('#nav-pipelines .pl-more')?.textContent === 'All 100 pipelines', 'Sidebar has no link to all pipelines');

  // A fan-out with shared consumers. Include edges with common endpoints.
  const nodes = Array.from({ length: 160 }, (_, index) => ({ id: index }));
  const edges = Array.from({ length: 400 }, (_, index) => ({
    from: index % 80, to: 80 + (index * 17 + Math.floor(index / 80) * 11) % 80,
  }));
  let graph;
  await measure('layout', () => { graph = layout(nodes, edges); });
  const order = graph.nodes.map(node => node.y);
  let crossings = 0;
  for (const [index, edge] of edges.entries()) {
    for (const other of edges.slice(index + 1)) {
      if ((order[edge.from] - order[other.from]) * (order[edge.to] - order[other.to]) < 0) crossings++;
    }
  }
  check(graph.crossings === crossings, 'Wrong crossing count');

  // ?compare runs only checks that also held before these optimizations.
  if (new URLSearchParams(location.search).has('compare')) return;
  check(times.initialListRequests === 1, 'Sidebar did not share the pipeline list');
  const read = window.fetch;
  let release;
  const delayed = new Promise(resolve => { release = resolve; });
  let started;
  const pending = new Promise(resolve => { started = resolve; });
  window.fetch = async (url, options) => {
    const response = await read(url, options);
    if (url.startsWith('/api/log?')) {
      started();
      await delayed;
    }
    return response;
  };
  const notify = () => feed.dispatchEvent(new MessageEvent('event', { data: '{}' }));
  notify();
  location.hash = '#/events';
  await pending;
  log.events[0].message = 'Correction during navigation';
  notify();
  release();
  await until(() => content.querySelector('[data-event="501"]')?.textContent.includes('Correction during navigation'));
  const pause = [...content.querySelectorAll('button')].find(button => button.textContent === 'Pause live');
  pause.click();
  log.events[0].message = 'Reused sequence number';
  notify();
  pause.click();
  await until(() => content.querySelector('[data-event="501"]')?.textContent.includes('Reused sequence number'));
  check(count('[data-event]') === 500, 'Correction duplicated rows');
  // The scheduler emits an idle status even when only next_check changed.
  // Only actual updates should refresh history before the periodic timer.
  const { mount } = await import('../js/pages/metrics.js');
  let reads = 0;
  const previousFetch = window.fetch;
  window.fetch = async url => {
    if (url.startsWith('/api/metrics?')) {
      reads++;
      return Response.json({ runtime: [{ t: new Date().toISOString(), cpu_pct: reads / 10 }] });
    }
    if (url.split('?')[0] === '/api/pipelines') return Response.json({ pipelines: [] });
    return previousFetch(url);
  };
  const page = await mount({ setCrumbs() {}, query: new URLSearchParams() });
  try {
    page.onLive({ type: 'pipeline', data: { state: 'idle', name: 'ingest' } });
    await new Promise(resolve => setTimeout(resolve, 25));
    check(reads === 1, 'Idle check reloaded metrics history');
    page.onLive({ type: 'update', data: { state: 'completed' } });
    document.body.append(page.el);
    await until(() => page.el.textContent.includes('0.20'));
    check(reads === 2, 'Update did not reload metrics once');
  } finally {
    page.destroy();
    page.el.remove();
    window.fetch = previousFetch;
  }

}

try {
  await run();
  result.textContent = 'PASS ' + JSON.stringify(times);
} catch (error) {
  result.textContent = 'FAIL ' + error.message;
  throw error;
}
