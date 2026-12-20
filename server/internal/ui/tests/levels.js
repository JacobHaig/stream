// Serve server/internal/ui locally and open tests/levels.html. Each page is
// mounted in the real shell against the hand-made fixtures. A page must say
// its level in an eyebrow above the h1, and its breadcrumb trail must start
// at the workspace, so a pipeline and a table never look alike.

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
    observer.observe(document.body, { childList: true, subtree: true, characterData: true });
  });
}

// Each route, the level its eyebrow names, words the eyebrow must hold, and
// the crumbs after the workspace as "level:label" ("" when a part has no level).
const ROUTES = [
  { route: '#/', level: 'workspace', words: ['shop'], crumbs: [':Overview'] },
  { route: '#/pipelines', level: 'workspace', crumbs: [':Pipelines'], card: 'Pipeline dependencies' },
  { route: '#/pipelines/ingest', level: 'pipeline', crumbs: [':Pipelines', 'pipeline:ingest'], card: 'Tables in ingest', title: 'ingest · Pipeline' },
  { route: '#/pipelines/ingest/tables/bronze_events', level: 'table', words: ['Streaming table', 'in pipeline', 'ingest'],
    crumbs: [':Pipelines', 'pipeline:ingest', 'table:bronze_events'], title: 'bronze_events · Table · ingest · stream' },
  { route: '#/pipelines/ingest/updates/23', level: 'update', words: ['of pipeline', 'ingest'],
    crumbs: [':Pipelines', 'pipeline:ingest', 'update:Update #23'], card: 'What update #23 did' },
  { route: '#/catalog', level: 'workspace', crumbs: [':Catalog'] },
  { route: '#/catalog/main/ingest/users', level: 'table', words: ['in catalog'], crumbs: [':Catalog', ':main.ingest', 'table:users'] },
  { route: '#/compute', level: 'workspace', crumbs: [':Compute'] },
  { route: '#/updates', level: 'workspace', words: ['every run of every pipeline'], crumbs: [':Updates'] },
  { route: '#/metrics', level: 'workspace', crumbs: [':Metrics'] },
  { route: '#/events', level: 'workspace', crumbs: [':Event log'] },
  { route: '#/styleguide?s=levels', level: 'workspace', crumbs: [':Style guide'] },
];

async function run() {
  history.replaceState(null, '', ROUTES[1].route);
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
  const crumbs = document.querySelector('#crumbs');

  for (const want of ROUTES) {
    location.hash = want.route;
    const last = want.crumbs[want.crumbs.length - 1].split(':')[1];
    await until(() => content.querySelector('.page-head .eyebrow') && crumbs.lastElementChild?.textContent.endsWith(last), want.route);
    const where = ' on ' + want.route;
    const brow = content.querySelector('.page-head .eyebrow');
    check(brow.dataset.level === want.level, `Eyebrow names ${brow.dataset.level}, not ${want.level}${where}`);
    check(brow.querySelector('svg.level-icon[aria-hidden="true"]'), 'Eyebrow has no hidden level icon' + where);
    check(brow.nextElementSibling?.tagName === 'H1', 'Eyebrow is not right above the h1' + where);
    for (const word of want.words || []) check(brow.textContent.includes(word), `Eyebrow lacks "${word}"${where}`);

    const parts = [...crumbs.children].filter(part => !part.classList.contains('sep'));
    const first = parts[0];
    check(first.tagName === 'A' && first.dataset.level === 'workspace' && first.getAttribute('href') === '#/', 'Trail does not start at the workspace' + where);
    check(first.textContent.includes('shop') && first.textContent.includes('Workspace'), 'Workspace crumb lacks its name or level' + where);
    const got = parts.slice(1).map(part => (part.dataset.level || '') + ':' + part.lastChild.textContent);
    check(JSON.stringify(got) === JSON.stringify(want.crumbs), `Crumbs ${JSON.stringify(got)}${where}`);
    for (const part of parts.slice(1)) {
      if (!part.dataset.level) continue;
      check(part.querySelector('svg.level-icon'), 'A crumb with a level has no icon' + where);
      const spoken = part.textContent;
      check(/^(Pipeline|Table|Update|Editing) /.test(spoken), `Crumb "${spoken}" does not say its level${where}`);
    }
    check(parts.at(-1).getAttribute('aria-current') === 'page', 'Last crumb is not the current page' + where);
    if (want.title) check(document.title.startsWith(want.title), `Title "${document.title}"${where}`);
    if (want.card) check([...content.querySelectorAll('.card-head h2')].some(head => head.textContent === want.card), `No card "${want.card}"${where}`);
  }

  // A pipeline and a table with the same name must not share a heading.
  location.hash = '#/pipelines/ingest/tables/bronze_events';
  await until(() => content.querySelector('.eyebrow[data-level="table"]'), 'table page');
  check(content.querySelector('.page-head .sub a.level-link, .page-head .eyebrow a.level-link'), 'Table page has no pipeline link with its icon');

  // Kinds: AUTO CDC has its own colour, and no kind wears the accent blue.
  const probe = kind => {
    const chip = document.createElement('span');
    chip.className = 'chip kind kind-' + kind;
    content.append(chip);
    const colour = getComputedStyle(chip).color;
    chip.remove();
    return colour;
  };
  const accent = (() => { const link = document.createElement('a'); link.href = '#'; content.append(link); const colour = getComputedStyle(link).color; link.remove(); return colour; })();
  check(probe('auto_cdc') !== probe('source'), 'AUTO CDC chip still wears the source colour');
  for (const kind of ['source', 'streaming_table', 'materialized_view', 'auto_cdc', 'view', 'sink', 'external']) {
    check(probe(kind) !== accent, `The ${kind} chip wears the accent colour`);
  }
  check(new Set(['view', 'external'].map(probe)).size === 2, 'View and external chips share a colour');
}

try {
  await run();
  result.textContent = 'PASS';
} catch (error) {
  result.textContent = 'FAIL ' + error.message;
  throw error;
}
