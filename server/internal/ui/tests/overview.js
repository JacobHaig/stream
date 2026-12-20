// Serve server/internal/ui locally and open tests/overview.html. The
// Overview is the home page: it shows jobs and health, never a graph or a
// list of pipelines. Its tiles agree with the hand-made fixtures, and each
// tile opens the Pipelines page filtered to the same pipelines.

const result = document.querySelector('#result');
function check(condition, message) {
  if (!condition) throw Error(message);
}

function until(ready, what) {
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
      reject(Error('Timed out waiting for ' + what));
    }, 5000);
    observer.observe(document.body, { childList: true, subtree: true, characterData: true, attributes: true });
  });
}

// What fixtures/api/pipelines.json holds: ingest runs; analytics is queued
// and has a stale table; billing is paused by its budget; customer_360
// waits for input; payments failed.
const TILES = {
  running: ['ingest'], queued: ['analytics'], waiting: ['customer_360'], failed: ['payments'],
  late: ['analytics'], paused: ['billing'], held: ['billing'], healthy: ['ingest'],
};

async function run() {
  history.replaceState(null, '', '#/');
  const html = await fetch('../index.html').then(response => response.text());
  const shell = new DOMParser().parseFromString(html, 'text/html');
  document.body.append(shell.querySelector('#menu'), shell.querySelector('.app'));
  const read = window.fetch;
  window.EventSource = class extends EventTarget { close() {} };
  window.fetch = async (url, options) => {
    const path = url.split('?')[0];
    check(!options?.method || options.method === 'GET', 'Unexpected write ' + url);
    if (!path.startsWith('/api/')) return read(url, options);
    return read('../fixtures/api/' + path.slice(5).replace(/\/$/, '') + '.json');
  };
  await import('../js/app.js');
  const content = document.querySelector('#content');

  // The empty address opens the Overview, and the sidebar starts with it.
  await until(() => content.querySelectorAll('.health-tile').length && content.querySelector('.attention-list'), 'the Overview');
  check(content.querySelector('h1').textContent === 'Overview', 'The home page is not the Overview');
  const first = document.querySelector('#nav-main a[data-id]');
  check(first.dataset.id === 'overview' && first.getAttribute('aria-current') === 'page', 'Overview is not the first, current sidebar link');

  // Tiles: one per health group, with the right count and link.
  const tiles = [...content.querySelectorAll('.health-tile')];
  check(JSON.stringify(tiles.map(tile => tile.dataset.health)) === JSON.stringify(Object.keys(TILES)), 'Tiles ' + tiles.map(tile => tile.dataset.health));
  for (const tile of tiles) {
    const want = TILES[tile.dataset.health];
    check(tile.querySelector('.v').textContent === String(want.length), `Tile ${tile.dataset.health} shows ${tile.querySelector('.v').textContent}`);
    check(tile.querySelector('.d').textContent === want.join(', '), `Tile ${tile.dataset.health} names ${tile.querySelector('.d').textContent}`);
    check(tile.getAttribute('href') === '#/pipelines?state=' + tile.dataset.health, 'Tile link ' + tile.getAttribute('href'));
    check(tile.getAttribute('aria-label').startsWith(tile.querySelector('.k').textContent + ': '), 'Tile has no spoken count');
  }

  // No pipeline graph and no table of pipelines on the home page.
  check(!content.querySelector('.dag, .dag-svg, svg[role="group"]'), 'The Overview draws a graph');
  check(![...content.querySelectorAll('.card-head h2')].some(head => /pipelines/i.test(head.textContent)), 'The Overview lists pipelines');
  for (const title of ['Needs attention', 'Running and queued', 'Coming up', 'Recent updates', 'Last hour', 'Compute pools']) {
    check([...content.querySelectorAll('.card-head h2')].some(head => head.textContent === title), 'Missing card ' + title);
  }

  // Needs attention: the failed pipeline first, with its error, then the
  // stale table; every item links to its pipeline.
  const items = [...content.querySelectorAll('.attention-item')];
  check(items[0].textContent.includes('payments') && items[0].textContent.includes('column fee not found'), 'Failed pipeline is not first');
  check(items.some(item => item.textContent.includes('views_per_day') && item.textContent.includes('Stale')), 'Late table missing');
  check(items.some(item => item.textContent.includes('billing') && item.textContent.includes('held by its budget')), 'Held budget missing');
  // A source that cannot be read is listed from the summary's count, and
  // links to the pipeline's Sources tab.
  check(items.some(item => item.textContent.includes('Source error') && item.querySelector('a[href="#/pipelines/billing/sources"]')), 'Source error missing');
  // Drift: saved settings that differ from stream.yaml for the target, a
  // count in the head and one item per pipeline that links to its settings.
  const head = content.querySelector('.page-head');
  check(head.querySelector('.target-name')?.textContent === 'target prod', 'The head does not name the target');
  check(head.querySelector('.drift-count')?.textContent === '3 pipelines with drift', 'The drift count is ' + head.querySelector('.drift-count')?.textContent);
  const drifts = items.filter(item => item.textContent.includes('Drift'));
  check(drifts.length === 3 && drifts.some(item => item.querySelector('a[href="#/pipelines/ingest/settings"]') && item.textContent.includes('2 saved settings differ from stream.yaml')),
    'Drift items: ' + drifts.map(item => item.textContent).join(' | '));
  check(items.indexOf(drifts[0]) > items.findIndex(item => item.textContent.includes('held by its budget')), 'Drift comes before what is worse');
  for (const item of items) check(item.querySelector('a.level-link[href^="#/pipelines/"]'), 'An item has no pipeline link');
  check(content.querySelector('.ov-run a[href="#/pipelines/ingest/updates/24"]'), 'Running update missing');
  check(content.textContent.includes('batch') && content.textContent.includes('0 of 2'), 'Compute pools missing');

  // The sidebar nests the pipelines inside the main navigation, failed first.
  const pipelines = document.querySelector('#nav-main #nav-pipelines');
  check(pipelines && pipelines.previousElementSibling.dataset.id === 'pipelines', 'Pipeline links are not under the Pipelines item');
  check(pipelines.querySelector('a.pl').dataset.p === 'payments', 'The failed pipeline is not first in the sidebar');
  check(!document.querySelector('.sidebar > .nav-head'), 'A second Pipelines heading is still there');
  const groups = [...document.querySelectorAll('#nav-main .nav-head')].map(head => head.textContent);
  check(JSON.stringify(groups) === '["Operate","Build","System"]', 'Sidebar groups ' + groups);

  // A tile opens the Pipelines page with the same pipelines.
  tiles.find(tile => tile.dataset.health === 'late').click();
  await until(() => content.querySelector('.state-chip[aria-pressed="true"]'), 'the filtered pipeline list');
  check(location.hash === '#/pipelines?state=late', 'Tile went to ' + location.hash);
  check(content.querySelector('.state-chip[aria-pressed="true"]').dataset.state === 'late', 'Late chip is not pressed');
  check(!content.querySelector('.kpis'), 'The Pipelines page still has workspace numbers');
  const visible = () => [...content.querySelectorAll('tbody tr')].filter(row => !row.hidden).map(row => row.querySelector('.name').textContent);
  check(JSON.stringify(visible()) === '["analytics"]', 'Late list shows ' + visible());
  content.querySelector('.state-chip[data-state="failed"]').click();
  check(JSON.stringify(visible()) === '["payments"]' && location.hash === '#/pipelines?state=failed', 'Failed chip shows ' + visible());
  content.querySelector('.state-chip[data-state="failed"]').click();
  check(visible().length === 5 && location.hash === '#/pipelines', 'Pressing a chip again does not show all');

  // Updates: the renamed Workloads page, with filters in the address.
  document.querySelector('#nav-main a[href="#/updates"]').click();
  await until(() => content.querySelector('h1')?.textContent === 'Updates', 'the Updates page');
  content.querySelector('.updates-filters [data-option="failed"]').click();
  const states = [...content.querySelectorAll('tbody .badge:not(.checks-badge)')].map(badge => badge.textContent);
  check(states.length && states.every(state => state === 'Failed'), 'Failed filter shows ' + states);
  check(location.hash === '#/updates?state=failed', 'Filter not in the address: ' + location.hash);

  // An unknown address offers the way home.
  location.hash = '#/workloads';
  await until(() => content.textContent.includes('Page not found'), 'the not-found page');
  check(content.querySelector('a[href="#/"]'), 'Not-found page does not link to the Overview');
}

try {
  await run();
  result.textContent = 'PASS';
} catch (error) {
  result.textContent = 'FAIL ' + error.message;
  throw error;
}
