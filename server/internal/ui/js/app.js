// App shell: hash router, sidebar, top bar, theme, live status.
// Pages are modules exporting mount(ctx) → {el, onLive?(ev), destroy?()}.

import { h, s, clear, debounce, stateClass, pipelineHref, PIPELINE_TABS } from './util.js';
import * as api from './api.js';
import { hideTip } from './charts.js';
import { pageError, levelIcon, LEVEL_LABEL } from './components.js';
import * as overviewPage from './pages/overview.js';
import * as pipelinesPage from './pages/pipelines.js';
import * as pipelinePage from './pages/pipeline.js';
import * as updatePage from './pages/update.js';
import * as tablePage from './pages/table.js';
import * as catalogPage from './pages/catalog.js';
import * as catalogTablePage from './pages/catalogtable.js';
import * as computePage from './pages/compute.js';
import * as updatesPage from './pages/updates.js';
import * as metricsPage from './pages/metrics.js';
import * as eventsPage from './pages/events.js';
import * as editorPage from './pages/editor.js';
import * as editorIndexPage from './pages/editorindex.js';
import * as styleguidePage from './pages/styleguide.js';

const content = document.getElementById('content');
const crumbsEl = document.getElementById('crumbs');

// The sidebar: the Overview, then one group per job. Operate is where
// pipelines run, Build where they are written, System the machine. The
// pipeline links sit under the Pipelines item, inside it.
const NAV = [
  [null, [['overview', 'Overview', '#/', 'M1.5 7 8 1.5 14.5 7M3.5 5.5V9h9V5.5M2 11.5h12M2 14.5h12']]],
  ['Operate', [
    ['pipelines', 'Pipelines', '#/pipelines', 'M1.5 6h4v4h-4zM10.5 1.5h4v4h-4zM10.5 10.5h4v4h-4zM5.5 8H8M10.5 3.5H8v9h2.5'],
    ['updates', 'Updates', '#/updates', 'M8 1.5a6.5 6.5 0 1 0 0 13 6.5 6.5 0 0 0 0-13zM6.5 5.25v5.5L11 8z'],
    ['catalog', 'Catalog', '#/catalog', 'M3 4c0-1.1 2.2-2 5-2s5 .9 5 2-2.2 2-5 2-5-.9-5-2zM3 8c0 1.1 2.2 2 5 2s5-.9 5-2M3 4v8c0 1.1 2.2 2 5 2s5-.9 5-2V4']]],
  ['Build', [
    ['editor', 'Editor', '#/editor', 'M2 4.5h4M10 4.5h4M2 11.5h4M10 11.5h4M8 2.5v4M8 9.5v4M6 4.5a2 2 0 1 0 4 0 2 2 0 1 0-4 0M6 11.5a2 2 0 1 0 4 0 2 2 0 1 0-4 0']]],
  ['System', [
    ['compute', 'Compute', '#/compute', 'M3.5 3.5h9v9h-9zM6.5 6.5h3v3h-3zM6 1v2.5M10 1v2.5M6 12.5V15M10 12.5V15M1 6h2.5M1 10h2.5M12.5 6H15M12.5 10H15'],
    ['metrics', 'Metrics', '#/metrics', 'M1 8h3l2-6 3.5 12L12 8h3'],
    ['events', 'Event log', '#/events', 'M3 1.5h10v13H3zM5.5 5h5M5.5 8h5M5.5 11h3']]],
];

// The sidebar lists at most this many pipelines: the failed and running
// ones first, then the rest by name order. "All pipelines" opens the list.
const NAV_PIPELINES = 10;

// ROUTES maps each address to its page. Every page below a pipeline has the
// pipeline in its path (#/pipelines/{p}/tables/{t}), and the pipeline page's
// tab is the last part of its path. Each route has a name, which the content
// holder carries as data-page.
const TAB_PART = PIPELINE_TABS.slice(1).join('|');
const ROUTES = [
  [/^\/?$/, () => ({ name: 'overview', page: overviewPage, nav: 'overview' })],
  [/^\/pipelines$/, () => ({ name: 'pipelines', page: pipelinesPage, nav: 'pipelines' })],
  [new RegExp(`^/pipelines/([^/]+)(?:/(${TAB_PART}))?$`), (m) => ({ name: 'pipeline', page: pipelinePage, nav: 'pipelines', args: { pipeline: m[1], tab: m[2] || PIPELINE_TABS[0] } })],
  [/^\/pipelines\/([^/]+)\/updates\/([^/]+)$/, (m) => ({ name: 'update', page: updatePage, nav: 'pipelines', args: { pipeline: m[1], id: m[2] } })],
  [/^\/pipelines\/([^/]+)\/tables\/([^/]+)$/, (m) => ({ name: 'table', page: tablePage, nav: 'pipelines', args: { pipeline: m[1], table: m[2] } })],
  [/^\/catalog$/, () => ({ name: 'catalog', page: catalogPage, nav: 'catalog' })],
  [/^\/catalog\/([^/]+)\/([^/]+)\/([^/]+)$/, (m) => ({ name: 'catalog-table', page: catalogTablePage, nav: 'catalog', args: { catalog: m[1], schema: m[2], table: m[3] } })],
  [/^\/compute$/, () => ({ name: 'compute', page: computePage, nav: 'compute' })],
  [/^\/updates$/, () => ({ name: 'updates', page: updatesPage, nav: 'updates' })],
  [/^\/metrics$/, () => ({ name: 'metrics', page: metricsPage, nav: 'metrics' })],
  [/^\/events$/, () => ({ name: 'events', page: eventsPage, nav: 'events' })],
  [/^\/editor$/, () => ({ name: 'editor-index', page: editorIndexPage, nav: 'editor' })],
  [/^\/editor\/([^/]+)$/, (m) => ({ name: 'editor', page: editorPage, nav: 'editor', args: { pipeline: m[1] } })],
  [/^\/styleguide$/, () => ({ name: 'styleguide', page: styleguidePage, nav: 'styleguide' })],
];

let current = null; // {page, inst, route}

// titleOf names the page for the browser tab: the page, its level, then the
// parts above it, as in "orders · Table · ingest".
function titleOf(list) {
  if (!list.length) return api.INFO.name || 'workspace';
  const leaf = list[list.length - 1];
  const parents = list.slice(0, -1);
  const named = parents.some((crumb) => crumb.level) ? parents.filter((crumb) => crumb.level) : parents;
  return [leaf.label, levelWord(leaf), ...named.reverse().map((crumb) => crumb.label)].filter(Boolean).join(' · ');
}

// levelWord is the word a crumb's level adds to its name, or nothing when
// the label already says it ("Update #6").
function levelWord(crumb) {
  const word = crumb.level ? LEVEL_LABEL[crumb.level] : null;
  return word && !String(crumb.label).startsWith(word) ? word : null;
}

function parse() {
  const raw = location.hash.replace(/^#/, '') || '/';
  const [path, qs] = raw.split('?');
  for (const [re, f] of ROUTES) {
    const m = path.match(re);
    if (m) {
      const r = f(m.map((x, i) => (i ? decodeURIComponent(x) : x)));
      r.query = new URLSearchParams(qs || '');
      r.path = path;
      return r;
    }
  }
  return null;
}

// ctx given to pages
const ctx = {
  // setCrumbs draws the trail a page gives, after the workspace. Each part is
  // { label, href, level }: a part with a level shows the level's icon, and
  // its accessible name says the level ("Pipeline ingest").
  setCrumbs(list) {
    clear(crumbsEl);
    const workspace = { label: api.INFO.name || 'workspace', href: '#/', level: 'workspace' };
    const trail = [workspace, ...list];
    trail.forEach((crumb, index) => {
      if (index) crumbsEl.append(h('span', { class: 'sep', 'aria-hidden': 'true' }, '/'));
      const last = index === trail.length - 1;
      const parts = [crumb.level ? levelIcon(crumb.level) : null,
        levelWord(crumb) ? h('span', { class: 'visually-hidden' }, levelWord(crumb) + ' ') : null, crumb.label];
      crumbsEl.append(crumb.href && !last ? h('a', { href: crumb.href, 'data-level': crumb.level }, parts)
        : h('b', { 'aria-current': 'page', 'data-level': crumb.level }, parts));
    });
    document.title = titleOf(list) + ' · stream';
  },
  // setQuery updates the query part of the hash without re-mounting the page
  setQuery(q) {
    const path = location.hash.replace(/^#/, '').split('?')[0] || '/';
    const str = q.toString();
    history.replaceState(null, '', '#' + path + (str ? '?' + str : ''));
  },
};

// sameObject reports whether two routes show the same object: the same
// page for the same arguments, apart from the pipeline page's tab.
function sameObject(first, second) {
  if (!first || !second || first.page !== second.page) return false;
  const { tab: firstTab, ...firstArgs } = first.args || {};
  const { tab: secondTab, ...secondArgs } = second.args || {};
  return JSON.stringify(firstArgs) === JSON.stringify(secondArgs);
}

async function route() {
  if (locked) return; // the token form is up: no page renders behind it
  hideTip();
  const r = parse();
  // A new tab or query on the same object goes to the mounted page, which
  // keeps its data, its scroll and the focus. The back button works the same.
  if (current?.inst?.navigate && sameObject(current.route, r) && current.inst.navigate({ args: r.args || {}, query: r.query })) {
    current.route = r;
    content.firstElementChild?.setAttribute('data-route', r.path);
    return;
  }
  if (current && current.inst && current.inst.destroy) current.inst.destroy();
  current = null;
  for (const link of document.querySelectorAll('.sidebar a[data-id]')) {
    highlightLink(link, link.dataset.id === r?.nav);
  }
  window.scrollTo(0, 0);
  // The editor canvas is not the pipeline's page, so it does not light the pipeline up.
  highlightPipelineNav(r?.nav === 'pipelines' ? r.args?.pipeline : null);
  clear(content);
  if (!r) {
    ctx.setCrumbs([{ label: 'Not found' }]);
    content.append(h('div', { class: 'empty-state', 'data-page': 'not-found' }, h('h3', null, 'Page not found'),
      h('p', null, 'Nothing is at this address. The address of a pipeline, a table or an update starts with #/pipelines/.'),
      h('p', null, h('a', { href: '#/' }, 'Go to the Overview'))));
    return;
  }
  const holder = h('div', { 'data-page': r.name, 'data-route': r.path });
  content.append(holder);
  holder.append(h('div', { class: 'loading' }, 'Loading…'));
  const token = {};
  current = { route: r, token };
  try {
    // A previous route may still be resolving its pipeline or finishing a
    // debounced search. Only this route may update the shared shell.
    const inst = await r.page.mount({
      args: r.args || {}, query: r.query,
      setCrumbs(list) { if (current?.token === token) ctx.setCrumbs(list); },
      setQuery(query) { if (current?.token === token) ctx.setQuery(query); },
    });
    if (current?.token !== token) { inst && inst.destroy && inst.destroy(); return; }
    current.inst = inst;
    clear(holder);
    holder.append(inst.el);
    if (current.dirty) inst.onLive?.({ type: 'reconnected' });
  } catch (e) {
    console.error(e);
    if (current?.token !== token) return;
    clear(holder);
    holder.append(pageError(e, r.nav === 'editor' ? null : route));
  }
  content.focus({ preventScroll: true });
}

// ---- sidebar ---------------------------------------------------------------------

function highlightLink(link, active) {
  link.classList.toggle('active', active);
  if (active) link.setAttribute('aria-current', 'page');
  else link.removeAttribute('aria-current');
}

function sidebarToggle(sidebar) {
  sidebar.id = 'sidebar';
  const root = document.documentElement;
  const toggle = h('button', { class: 'icon-btn', id: 'sidebar-toggle', type: 'button', 'aria-controls': sidebar.id },
    s('svg', { viewBox: '0 0 16 16', 'aria-hidden': 'true' },
      s('rect', { x: 1, y: 2, width: 14, height: 12, rx: 2 }),
      s('path', { d: 'M6 2v12M11.5 6l-2 2 2 2' })));
  function describe() {
    const expanded = root.dataset.sidebar !== 'compact';
    toggle.title = expanded ? 'Collapse sidebar' : 'Expand sidebar';
    toggle.setAttribute('aria-label', toggle.title);
    toggle.setAttribute('aria-expanded', String(expanded));
  }
  toggle.addEventListener('click', () => {
    if (root.dataset.sidebar === 'compact') delete root.dataset.sidebar;
    else root.dataset.sidebar = 'compact';
    describe();
    try { localStorage.setItem('stream.sidebar', root.dataset.sidebar || 'expanded'); } catch { /* storage disabled */ }
  });
  describe();
  document.getElementById('menu-open').after(toggle);
}

function buildNav() {
  // Both layouts share one set of links, including live pipeline status.
  const menu = document.getElementById('menu');
  const sidebar = document.querySelector('.sidebar');
  sidebarToggle(sidebar);
  const shell = sidebar.parentElement;
  const narrow = matchMedia('(max-width: 960px)');
  document.getElementById('menu-open').addEventListener('click', () => {
    menu.append(sidebar);
    menu.showModal();
  });
  menu.addEventListener('close', () => shell.prepend(sidebar));
  menu.addEventListener('click', (event) => {
    if (event.target === menu || event.target.closest('a, #menu-close')) menu.close();
  });
  narrow.addEventListener('change', () => { if (!narrow.matches) menu.close(); });
  window.addEventListener('hashchange', () => menu.close());

  const guide = sidebar.querySelector('[data-id="styleguide"]');
  guide.setAttribute('aria-label', guide.textContent.trim());
  guide.replaceChildren(guide.querySelector('svg'), h('span', { class: 'nav-label' }, guide.textContent.trim()));
  const nav = document.getElementById('nav-main');
  for (const [group, links] of NAV) {
    if (group) nav.append(h('div', { class: 'nav-head' }, group));
    for (const [id, labelText, href, path] of links) {
      nav.append(h('a', { href, 'data-id': id, 'aria-label': labelText },
        s('svg', { viewBox: '0 0 16 16', 'aria-hidden': 'true' }, s('path', { d: path })), h('span', { class: 'nav-label' }, labelText),
        h('span', { class: 'count', id: 'nav-count-' + id, hidden: true })));
      if (id === 'pipelines') nav.append(h('div', { class: 'nav-sub', id: 'nav-pipelines', role: 'group', 'aria-label': 'Pipelines' }));
    }
  }
}

// sidebarPipelines picks the pipelines the sidebar shows: failed first,
// then running, then the rest, keeping the server's order inside each.
function sidebarPipelines(pipelines) {
  const rank = (pipeline) => (pipeline.state === 'failed' ? 0 : pipeline.current_update || pipeline.state === 'running' ? 1 : 2);
  return pipelines.map((pipeline, index) => ({ pipeline, index }))
    .sort((first, second) => rank(first.pipeline) - rank(second.pipeline) || first.index - second.index)
    .slice(0, NAV_PIPELINES).map((entry) => entry.pipeline);
}

let pipelineNames = [];
// setSidebarState recolours one pipeline's dot from a live pipeline event,
// without waiting for the next list fetch.
function setSidebarState(pipeline, link = document.querySelector(`#nav-pipelines a[data-p="${CSS.escape(pipeline.name)}"]`)) {
  if (!link) return;
  link.title = `${pipeline.name}: ${pipeline.state}`;
  link.setAttribute('aria-label', link.title);
  link.querySelector('.dot').className = 'dot st-' + stateClass(pipeline.state);
}

let sidebarRequest = 0;
async function refreshSidebar() {
  if (locked) return;
  const request = ++sidebarRequest;
  try {
    const { pipelines } = await api.pipelines();
    if (locked || request !== sidebarRequest) return;
    pipelineNames = pipelines.map((p) => p.name);
    const shown = sidebarPipelines(pipelines);
    const nav = document.getElementById('nav-pipelines');
    const links = Array.from(nav.querySelectorAll('a.pl'));
    if (links.length !== shown.length || links.some((link, index) => link.dataset.p !== shown[index].name) || !!nav.querySelector('.pl-more') !== shown.length < pipelines.length) {
      clear(nav);
      for (const { name } of shown) {
        nav.append(h('a', { class: 'pl', href: pipelineHref(name), 'data-p': name },
          h('span', { class: 'dot' }), h('span', { class: 'pl-name' }, name)));
      }
      if (shown.length < pipelines.length) nav.append(h('a', { class: 'pl pl-more', href: '#/pipelines' }, h('span', { class: 'pl-name' }, 'All pipelines')));
    }
    shown.forEach((pipeline, index) => setSidebarState(pipeline, nav.children[index]));
    const more = nav.querySelector('.pl-more .pl-name');
    if (more) more.textContent = `All ${pipelines.length} pipelines`;
    highlightPipelineNav(current?.route?.nav === 'pipelines' ? current.route.args?.pipeline : null);
    const running = pipelines.filter((p) => p.current_update || p.state === 'running').length;
    const wl = document.getElementById('nav-count-updates');
    wl.hidden = !running; wl.textContent = running;
    const failed = pipelines.filter((p) => p.state === 'failed').length;
    const pc = document.getElementById('nav-count-pipelines');
    pc.hidden = false; pc.textContent = pipelines.length;
    pc.style.color = failed ? 'var(--status-error-fg)' : '';
    pc.title = failed ? `${failed} failed` : '';
  } catch { /* the page shows the error */ }
}

function highlightPipelineNav(name) {
  for (const a of document.querySelectorAll('#nav-pipelines a')) highlightLink(a, a.dataset.p === name);
}

// ---- theme ------------------------------------------------------------------------

// Three themes in a ring: follow the system, then light, then dark. "system"
// leaves data-theme off so tokens.css follows prefers-color-scheme.
const THEMES = [
  ['system', 'Theme follows the system', 'M8 1.5a6.5 6.5 0 1 0 0 13 6.5 6.5 0 0 0 0-13zm0 0V14.5', 'M8 1.5a6.5 6.5 0 0 1 0 13z'],
  ['light', 'Light theme', 'M8 3V1.5M8 14.5V13M3 8H1.5M14.5 8H13M4.5 4.5l-1-1M12.5 12.5l-1-1M4.5 11.5l-1 1M12.5 3.5l-1 1M8 5.5a2.5 2.5 0 1 0 0 5 2.5 2.5 0 0 0 0-5z', null],
  ['dark', 'Dark theme', 'M13 9.5A5.5 5.5 0 0 1 6.5 3a5.5 5.5 0 1 0 6.5 6.5z', null],
];

function themeButton() {
  const btn = document.getElementById('theme-btn');
  const paint = () => {
    const name = document.documentElement.dataset.theme || 'system';
    const [, title, outline, fill] = THEMES.find((t) => t[0] === name) || THEMES[0];
    const svg = s('svg', { viewBox: '0 0 16 16', 'aria-hidden': 'true' }, s('path', { d: outline }));
    if (fill) svg.append(s('path', { d: fill, style: { fill: 'currentColor', stroke: 'none' } }));
    clear(btn).append(svg);
    btn.title = `${title}. Click for the next one.`;
    btn.setAttribute('aria-label', title);
  };
  btn.addEventListener('click', () => {
    const now = document.documentElement.dataset.theme || 'system';
    const next = THEMES[(THEMES.findIndex((t) => t[0] === now) + 1) % THEMES.length][0];
    if (next === 'system') delete document.documentElement.dataset.theme;
    else document.documentElement.dataset.theme = next;
    try { localStorage.setItem('stream.theme', next); } catch { /* ignore */ }
    paint();
  });
  paint();
}

// ---- live --------------------------------------------------------------------------

function liveStatus() {
  const el = document.getElementById('live');
  api.onStatus((st) => {
    el.className = 'live live-' + st;
    el.lastElementChild.textContent = st === 'live' ? 'Live' : st === 'down' ? 'Reconnecting' : st === 'off' ? 'Not connected' : 'Connecting';
    el.title = st === 'live' ? 'Receiving live updates' : st === 'off' ? 'Live updates start after the server accepts a token' : 'Live updates are not connected; data may be stale';
  });
  const refresh = debounce(refreshSidebar, 800);
  // a second, later refresh catches a state change that lands after the last event
  const settle = debounce(refreshSidebar, 3000);
  api.onLive((ev) => {
    if (ev.type === 'pipeline' && ev.data && ev.data.name) setSidebarState(api.normPipelineSummary(ev.data));
    // A known idle pipeline already updated its dot above. Its next check
    // changing does not require two more requests for the pipeline list.
    const idle = ev.type === 'pipeline' && ev.data?.state === 'idle' && pipelineNames.includes(ev.data.name);
    if (ev.type !== 'metrics' && !idle) { refresh(); settle(); }
    if (current && !current.inst && ev.type !== 'metrics') current.dirty = true;
    current?.inst?.onLive?.(ev);
  });
}

// ---- start ----------------------------------------------------------------------------

buildNav();
themeButton();
liveStatus();
if (api.FIXTURES) {
  document.getElementById('fixture-flag').hidden = false;
  document.getElementById('brand-sub').textContent = 'fixture mode';
}
document.getElementById('sidebar-foot').textContent = api.FIXTURES ? 'Recorded example data' : location.host;
window.addEventListener('hashchange', route);
// ---- token gate ------------------------------------------------------------
// A server with a token answers 401 on /api/*. Until /api/info accepts the
// token, the app shows only the token form; the token is kept in
// sessionStorage. A 401 later on (the token was rotated) brings the form back.

let locked = false, booted = false;

function applyInfo(inf) {
  if (api.FIXTURES) return;
  if (inf.name) document.getElementById('brand-sub').textContent = inf.name;
  // With tokens, the foot also says whose token this is and its role.
  const caller = inf.auth && inf.caller?.role ? ` · ${inf.caller.name} (${inf.caller.role}${inf.caller.pipelines?.length ? ' on ' + inf.caller.pipelines.join(', ') : ''})` : '';
  if (inf.version) document.getElementById('sidebar-foot').textContent = `${inf.address || location.host} · ${inf.version}${inf.read_only ? ' · read-only' : ''}${caller}`;
}

async function boot() {
  const had = !!api.token();
  try {
    applyInfo(await api.info());
  } catch (e) {
    if (e.status === 401) { showTokenForm(had ? 'wrong' : ''); return; }
  }
  locked = false; booted = true;
  refreshSidebar();
  route();
  api.startLive();
}

function showTokenForm(why) {
  locked = true;
  api.stopLive();
  if (current && current.inst && current.inst.destroy) current.inst.destroy();
  current = null;
  hideTip();
  clear(document.getElementById('nav-pipelines'));
  ctx.setCrumbs([{ label: 'Connect' }]);
  const inp = h('input', { class: 'search', type: 'password', id: 'token-input', autocomplete: 'current-password', placeholder: 'Token', 'aria-label': 'Server token', required: true });
  const msg = h('p', { class: 'token-msg', role: 'alert' }, why === 'wrong' ? 'Wrong token. Check it and try again.' : why === 'rotated' ? 'The server no longer accepts the saved token. Enter the current one.' : '');
  const btn = h('button', { class: 'btn primary', type: 'submit' }, 'Connect');
  const form = h('form', { class: 'token-form', onsubmit: async (e) => {
    e.preventDefault();
    const v = inp.value.trim();
    if (!v) return;
    btn.disabled = true; msg.textContent = '';
    api.setToken(v);
    try {
      applyInfo(await api.info());
    } catch (err) {
      btn.disabled = false;
      msg.textContent = err.status === 401 ? 'Wrong token. Check it and try again.' : 'Cannot reach the server: ' + err.message;
      inp.select();
      return;
    }
    api.invalidate('/api/');
    locked = false; booted = true;
    refreshSidebar();
    route();
    api.startLive();
  } },
    h('h1', null, 'Connect to this server'),
    h('p', { class: 'muted' }, 'This server needs its access token (the STREAM_TOKEN it was started with).'),
    h('div', { class: 'row' }, inp, btn), msg);
  const content = document.getElementById('content');
  clear(content).append(h('div', { class: 'token-gate' }, form));
  inp.focus();
}

// only a 401 after a good start means the token changed
api.onUnauthorized(() => { if (booted && !locked) showTokenForm('rotated'); });
boot();
// relative times ("12s ago") drift; refresh the sidebar now and then even when idle
setInterval(() => { if (!locked) refreshSidebar(); }, 30000);

export { pipelineNames };
