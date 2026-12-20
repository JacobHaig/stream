// Serve server/internal/ui locally and open tests/routes.html. Each address
// mounts the right page at the right level against the hand-made fixtures.
// The old addresses (#/pipeline/…, #/table/…, #/update/…) are gone and show
// "Page not found". The pipeline page's tabs follow the ARIA tabs pattern,
// the tab is in the address, and ?column= opens the column panel.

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

const key = (target, name) => target.dispatchEvent(new KeyboardEvent('keydown', { key: name, bubbles: true, cancelable: true }));

// Each address, the page it mounts and the level its eyebrow names.
const ROUTES = [
  { route: '#/', page: 'overview', level: 'workspace' },
  { route: '#/pipelines', page: 'pipelines', level: 'workspace' },
  { route: '#/pipelines/ingest', page: 'pipeline', level: 'pipeline', tab: 'graph' },
  { route: '#/pipelines/ingest/updates', page: 'pipeline', level: 'pipeline', tab: 'updates' },
  { route: '#/pipelines/ingest/tables', page: 'pipeline', level: 'pipeline', tab: 'tables' },
  { route: '#/pipelines/ingest/sources', page: 'pipeline', level: 'pipeline', tab: 'sources' },
  { route: '#/pipelines/ingest/backfills', page: 'pipeline', level: 'pipeline', tab: 'backfills' },
  { route: '#/pipelines/ingest/settings', page: 'pipeline', level: 'pipeline', tab: 'settings' },
  { route: '#/pipelines/ingest/definition', page: 'pipeline', level: 'pipeline', tab: 'definition' },
  { route: '#/pipelines/ingest/updates/23', page: 'update', level: 'update' },
  { route: '#/pipelines/ingest/tables/bronze_events', page: 'table', level: 'table' },
  { route: '#/pipelines/ingest/tables/events_clean?column=user_id', page: 'table', level: 'table', column: 'user_id' },
  { route: '#/updates', page: 'updates', level: 'workspace' },
  { route: '#/catalog', page: 'catalog', level: 'workspace' },
  { route: '#/catalog/main/ingest/users', page: 'catalog-table', level: 'table' },
  { route: '#/compute', page: 'compute', level: 'workspace' },
  { route: '#/metrics', page: 'metrics', level: 'workspace' },
  { route: '#/events', page: 'events', level: 'workspace' },
  { route: '#/styleguide', page: 'styleguide', level: 'workspace' },
];

// The addresses before the nested routes. There are no redirects.
const GONE = ['#/pipeline/ingest', '#/pipeline/ingest/settings', '#/table/ingest/users', '#/table/users', '#/update/ingest/23', '#/update/23', '#/workloads', '#/pipelines/ingest/nope'];

async function run() {
  history.replaceState(null, '', '#/pipelines');
  const html = await fetch('../index.html').then(response => response.text());
  const shell = new DOMParser().parseFromString(html, 'text/html');
  document.body.append(shell.querySelector('#menu'), shell.querySelector('.app'));
  const read = window.fetch;
  window.EventSource = class extends EventTarget { close() {} };
  // When older is set, the workloads answer says more updates are older,
  // and a request with before answers that one older update.
  let older = null, olderAsked = '';
  window.fetch = async (url, options) => {
    const path = url.split('?')[0];
    check(!options?.method || options.method === 'GET', 'Unexpected write ' + url);
    if (!path.startsWith('/api/')) return read(url, options);
    if (older && path === '/api/workloads') {
      const answer = await read('../fixtures/api/workloads.json').then(response => response.json());
      const before = new URL(url, location.href).searchParams.get('before');
      if (before) olderAsked = before;
      return new Response(JSON.stringify(before ? { ...answer, recent: [older], recent_more: false } : { ...answer, recent_more: true }));
    }
    return read('../fixtures/api/' + path.slice(5).replace(/\/$/, '') + '.json');
  };
  await import('../js/app.js');
  const content = document.querySelector('#content');
  const holder = () => content.firstElementChild;

  for (const want of ROUTES) {
    location.hash = want.route;
    const where = ' on ' + want.route;
    await until(() => holder()?.dataset.page === want.page && holder().dataset.route === want.route.slice(1).split('?')[0] && holder().querySelector('.page-head .eyebrow'), want.route);
    check(holder().querySelector('.page-head .eyebrow').dataset.level === want.level, 'Wrong level' + where);
    if (want.tab) {
      const selected = holder().querySelector('[role="tab"][aria-selected="true"]');
      check(selected?.dataset.tab === want.tab, `Tab ${selected?.dataset.tab}${where}`);
      const panel = holder().querySelector('[role="tabpanel"]');
      check(panel.getAttribute('aria-labelledby') === selected.id, 'The panel is not labelled by its tab' + where);
      await until(() => panel.querySelector('.card, h2'), 'the tab panel' + where);
    }
    if (want.column) {
      await until(() => holder().querySelector('.column-panel .eyebrow[data-level="column"]'), 'the column panel' + where);
      check(holder().querySelector('.column-panel h2').textContent === want.column, 'The panel shows another column' + where);
      check(holder().querySelector('.tabs .on')?.textContent.startsWith('Schema'), 'The column panel opens on the Schema tab' + where);
    }
  }

  for (const route of GONE) {
    location.hash = route;
    await until(() => holder()?.dataset.page === 'not-found', 'not found on ' + route);
    check(holder().querySelector('a[href="#/"]'), 'Not-found page does not link to the Overview on ' + route);
  }

  // Every link the pages build uses the nested routes.
  location.hash = '#/pipelines/ingest/updates';
  await until(() => holder()?.dataset.page === 'pipeline' && holder().querySelector('#pipeline-panel .tbl'), 'the updates tab');
  const stale = [...document.querySelectorAll('a[href]')].map(link => link.getAttribute('href')).filter(href => /^#\/(pipeline|table|update)\//.test(href));
  check(!stale.length, 'Old links: ' + stale.slice(0, 3));
  check(holder().querySelector('#pipeline-panel a[href="#/pipelines/ingest/updates/23"]'), 'The Updates tab does not link an update');

  // The Updates page reads older updates from the oldest one shown.
  older = { pipeline: 'ingest', id: '2', state: 'completed', cause: 'schedule', started: '2026-12-07T13:00:00Z', ended: '2026-12-07T13:00:01.123456789Z', duration_ms: 1123 };
  // The client keeps a workloads answer for a second; let it expire.
  await new Promise(resolve => setTimeout(resolve, 1100));
  location.hash = '#/updates';
  await until(() => holder()?.dataset.page === 'updates' && holder().querySelector('[data-focus="older"]'), 'Load older updates');
  const shown = holder().querySelectorAll('tbody tr').length;
  holder().querySelector('[data-focus="older"]').click();
  await until(() => holder().querySelector('a[href="#/pipelines/ingest/updates/2"]') && !holder().querySelector('[data-focus="older"]'), 'the older update');
  check(holder().querySelectorAll('tbody tr').length > shown, 'No older update was added');
  check(/^2026-12-07T15:/.test(olderAsked), 'The cursor is not the oldest update shown: ' + olderAsked);
  older = null;

  // The pipeline tabs: one tab stop, arrows move the focus only, the
  // address opens the tab without mounting the page again.
  location.hash = '#/pipelines/ingest';
  await until(() => holder()?.dataset.route === '/pipelines/ingest' && holder().querySelector('[role="tablist"]'), 'the pipeline page');
  const page = holder();
  const tabs = [...page.querySelector('[role="tablist"]').querySelectorAll('[role="tab"]')];
  check(JSON.stringify(tabs.map(tab => tab.textContent.replace(/\d+$/, ''))) === '["Graph","Updates","Tables","Sources","Backfills","Settings","Definition"]', 'Tabs ' + tabs.map(tab => tab.textContent));
  check(tabs.filter(tab => tab.tabIndex === 0).length === 1 && tabs[0].tabIndex === 0, 'More than one tab stop');
  check(tabs.every(tab => tab.getAttribute('aria-controls') === 'pipeline-panel'), 'A tab does not control the panel');
  check(tabs.every(tab => tab.getAttribute('href') === (tab.dataset.tab === 'graph' ? '#/pipelines/ingest' : '#/pipelines/ingest/' + tab.dataset.tab)), 'A tab link is not its address');
  tabs[0].focus();
  key(tabs[0], 'ArrowRight');
  check(document.activeElement === tabs[1], 'ArrowRight does not move to the next tab');
  check(tabs[0].getAttribute('aria-selected') === 'true' && location.hash === '#/pipelines/ingest', 'An arrow opened a tab');
  key(tabs[1], 'End');
  check(document.activeElement === tabs[tabs.length - 1], 'End does not move to the last tab');
  key(tabs[tabs.length - 1], 'ArrowRight');
  check(document.activeElement === tabs[0], 'ArrowRight does not wrap to the first tab');
  key(tabs[0], 'ArrowLeft');
  check(document.activeElement === tabs[tabs.length - 1], 'ArrowLeft does not wrap to the last tab');
  key(tabs[tabs.length - 1], 'Home');
  check(document.activeElement === tabs[0], 'Home does not move to the first tab');
  key(tabs[0], 'End');
  key(tabs[tabs.length - 1], ' ');
  await until(() => location.hash === '#/pipelines/ingest/definition' && tabs[tabs.length - 1].getAttribute('aria-selected') === 'true', 'Space to open Definition');
  await until(() => [...page.querySelectorAll('#pipeline-panel .card-head h2')].some(head => head.textContent === 'Definition'), 'the Definition tab');
  check(holder() === page, 'Opening a tab mounted the page again');
  check(document.activeElement === tabs[tabs.length - 1], 'The focus left the tab');
  check(tabs[tabs.length - 1].tabIndex === 0 && tabs[0].tabIndex === -1, 'The tab stop did not move');
  check(page.querySelector('#pipeline-panel').textContent.includes('SQL'), 'Definition does not say the pipeline is SQL');
  check(page.querySelector('#pipeline-panel code, #pipeline-panel pre'), 'Definition shows no SQL');
  history.back();
  await until(() => location.hash === '#/pipelines/ingest' && tabs[0].getAttribute('aria-selected') === 'true', 'the back button to the Graph tab');
  check(holder() === page, 'The back button mounted the page again');
  tabs[2].click();
  await until(() => page.querySelectorAll('#pipeline-panel tbody tr').length === 3, 'the Tables tab');
  check(page.querySelector('#pipeline-panel a[href="#/pipelines/ingest/tables/events_clean"]'), 'The Tables tab does not link its tables');
  await until(() => /\d/.test(page.querySelector('#pipeline-panel tbody tr td:nth-child(4)')?.textContent), 'the sizes from the catalog');
  const tabOf = (id) => tabs.find((tab) => tab.dataset.tab === id);
  tabOf('backfills').click();
  await until(() => [...page.querySelectorAll('#pipeline-panel h2')].some((head) => head.textContent === 'Backfill #2'), 'the Backfills tab');
  check(page.querySelectorAll('#pipeline-panel .card.backfill tbody tr').length === 5, 'The Backfills tab does not list each value');
  tabOf('settings').click();
  await until(() => page.querySelector('#pipeline-panel h2')?.textContent === 'Settings', 'the Settings tab');
  check(!page.querySelector('#pipeline-panel h1'), 'The Settings tab has a second h1');

  // The column panel opens from the Schema tab and closes back to its link.
  location.hash = '#/pipelines/ingest/tables/events_clean?tab=schema';
  await until(() => holder()?.dataset.page === 'table' && holder().querySelector('a.name[href*="column=user_id"]'), 'the Schema tab');
  const tablePage = holder();
  tablePage.querySelector('a.name[href*="column=user_id"]').click();
  await until(() => tablePage.querySelector('.column-panel section'), 'the column lineage');
  check(holder() === tablePage, 'Opening a column mounted the page again');
  check(document.activeElement === tablePage.querySelector('.column-panel h2'), 'The focus did not move into the panel');
  const text = tablePage.querySelector('.column-panel').textContent;
  for (const part of ['BIGINT', 'Comes from', 'bronze_events.user_id', 'raw_events', 'analytics.page_views.user_id']) check(text.includes(part), 'The column panel lacks ' + part);
  check(tablePage.querySelector('.column-panel a[href="#/pipelines/analytics/tables/page_views?tab=schema&column=user_id"]'), 'A reader column does not link to its own panel');
  tablePage.querySelector('.column-panel .column-head a').click();
  await until(() => !tablePage.querySelector('.column-panel'), 'the panel to close');
  check(document.activeElement?.textContent === 'user_id', 'The focus did not go back to the column');
}

try {
  await run();
  result.textContent = 'PASS';
} catch (error) {
  result.textContent = 'FAIL ' + error.message;
  throw error;
}
