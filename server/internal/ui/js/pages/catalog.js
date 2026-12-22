// #/catalog — the Catalog Explorer: catalog > schema > table on the left,
// the chosen schema's tables on the right.
//
// The page is a function of three things: the tree it loaded, the filter
// text, and what is selected (?c= and ?s= in the hash). Selecting repaints
// the two panes in place, so the filter box keeps its focus and its text.

import { h, s, fill, fmtNum, fmtBytes, fmtAgo, fmtTime, plural, sum, KIND_LABEL, KIND_SHORT } from '../util.js';
import * as api from '../api.js';
import { kpi, card, emptyState, table, kindChip, pipelineLink, eyebrow } from '../components.js';
import { liveReloader, repaint } from './live.js';

const CARET = 'M6 4l4 4-4 4';

const caret = () => h('span', { class: 'ct-caret' }, s('svg', { viewBox: '0 0 16 16', 'aria-hidden': 'true', width: 12, height: 12 }, s('path', { d: CARET })));

const tableHref = (t) => `#/catalog/${encodeURIComponent(t.catalog)}/${encodeURIComponent(t.schema)}/${encodeURIComponent(t.name)}`;
const schemaHref = (c, sc) => `#/catalog?c=${encodeURIComponent(c)}&s=${encodeURIComponent(sc)}`;

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Catalog' }]);
  const el = h('div');
  let tree = { lake: '', error: '', catalogs: [] };
  let filter = (ctx.query.get('q') || '').trim().toLowerCase();
  let sel = { catalog: ctx.query.get('c') || '', schema: ctx.query.get('s') || '', table: ctx.query.get('t') || '' };
  const open = new Set(); // "catalog" and "catalog\u0000schema" of the expanded nodes

  const key = (c, sc) => (sc ? c + '\u0000' + sc : c);
  const isOpen = (k) => !!filter || open.has(k);

  const search = h('input', {
    class: 'search ct-filter', type: 'search', placeholder: 'Filter catalogs, schemas, tables',
    'aria-label': 'Filter the catalog', value: ctx.query.get('q') || '',
    oninput: () => {
      filter = search.value.trim().toLowerCase();
      if (filter) ctx.query.set('q', search.value);
      else ctx.query.delete('q');
      ctx.setQuery(ctx.query);
      paintTree();
      paintMain();
    },
  });
  const treeHost = h('div', { class: 'ct-tree' });
  const mainHost = h('div');

  function select(c, sc) {
    sel = { catalog: c, schema: sc, table: '' };
    if (c) open.add(key(c));
    if (c && sc) open.add(key(c, sc));
    const q = new URLSearchParams(ctx.query);
    if (c) q.set('c', c); else q.delete('c');
    if (sc) q.set('s', sc); else q.delete('s');
    q.delete('t');
    q.delete('q');
    search.value = filter = '';
    ctx.query = q;
    ctx.setQuery(q);
    paintTree();
    paintMain();
    const heading = mainHost.querySelector('h2');
    if (sc && heading) {
      heading.focus({ preventScroll: true });
      heading.scrollIntoView({ block: matchMedia('(max-width: 1100px)').matches ? 'start' : 'nearest' });
    }
  }

  // ---- the tree ------------------------------------------------------------

  const hit = (text) => String(text || '').toLowerCase().includes(filter);

  // visible applies the filter at every level: a catalog or schema that
  // matches keeps all of its children, and a table that matches keeps its
  // schema and catalog visible.
  function visible() {
    if (!filter) return tree.catalogs.map((c) => ({ c, schemas: c.schemas.map((sc) => ({ sc, tables: sc.tables })) }));
    return tree.catalogs.map((c) => {
      const cHit = hit(c.name) || hit(c.comment);
      const schemas = c.schemas.map((sc) => {
        const sHit = cHit || hit(sc.name) || hit(sc.pipeline) || hit(sc.comment);
        return { sc, hit: sHit, tables: sHit ? sc.tables : sc.tables.filter((t) => hit(`${t.catalog}.${t.schema}.${t.name}`) || hit(t.comment) || hit(t.type)) };
      }).filter((x) => x.hit || x.tables.length);
      return { c, hit: cHit, schemas };
    }).filter((x) => x.hit || x.schemas.length);
  }

  function paintTree() {
    const groups = visible();
    if (!groups.length) { fill(treeHost, h('div', { class: 'empty-state small' }, filter ? 'Nothing matches that filter.' : 'No catalogs available.')); return; }
    fill(treeHost, groups.map((g) => {
      const k = key(g.c.name);
      const openNow = isOpen(k);
      return h('div', { class: 'ct-group' },
        h('button', { class: ['ct-row', 'ct-cat', openNow && 'open'], 'data-focus': g.c.name, 'aria-expanded': String(openNow), onclick: () => { if (open.has(k)) open.delete(k); else open.add(k); repaint(treeHost, paintTree); } },
          caret(), h('span', { class: 'ct-name' }, g.c.name), h('span', { class: 'ct-count' }, g.c.tables)),
        openNow ? h('ul', { class: 'ct-list' }, g.schemas.map((x) => schemaNode(g.c, x))) : null);
    }));
  }

  function schemaNode(c, x) {
    const k = key(c.name, x.sc.name);
    const openNow = isOpen(k);
    const on = sel.catalog === c.name && sel.schema === x.sc.name;
    const row = h('a', {
      class: ['ct-row', 'ct-sch', openNow && 'open', on && !sel.table && 'on'],
      href: schemaHref(c.name, x.sc.name), 'aria-expanded': String(openNow), 'aria-current': on && !sel.table ? 'true' : null,
      onclick: (e) => {
        e.preventDefault();
        if (!filter && on && open.has(k)) { open.delete(k); repaint(treeHost, paintTree); return; } // a second click folds it away
        select(c.name, x.sc.name);
      },
    }, caret(), h('span', { class: 'ct-name' }, x.sc.name), h('span', { class: 'ct-count' }, x.sc.tables.length));
    return h('li', null, row, openNow ? h('ul', { class: 'ct-list' }, x.tables.length
      ? x.tables.map((t) => h('li', null, h('a', { class: ['ct-row', 'ct-tbl', sel.table === t.name && sel.schema === t.schema && 'on'], href: tableHref(t), title: `${t.catalog}.${t.schema}.${t.name}` },
        h('span', { class: ['chip kind ct-kind', 'kind-' + t.type], title: KIND_LABEL[t.type] || t.type,
          'aria-label': KIND_LABEL[t.type] || t.type }, KIND_SHORT[t.type] || 'TBL'), h('span', { class: 'ct-name' }, t.name))))
      : h('li', null, h('div', { class: 'ct-row ct-empty' }, 'no tables'))) : null);
  }

  // ---- the right-hand pane -------------------------------------------------

  function paintMain() {
    if (filter) {
      const matches = visible().flatMap((group) => group.schemas.flatMap((schema) => schema.tables));
      fill(mainHost, tableList(matches, 'Matching tables'));
      return;
    }
    const cat = tree.catalogs.find((entry) => entry.name === sel.catalog);
    const sch = cat?.schemas.find((entry) => entry.name === sel.schema);
    fill(mainHost, sch ? schemaPane(cat, sch) : summaryPane());
  }

  const summaryLimit = 8;
  function tableList(matches, title) {
    return card(title, table([
        { label: 'Table', render: (entry) => h('a', { class: 'name', href: tableHref(entry) }, entry.name) },
        { label: 'Schema', render: (entry) => h('a', { href: schemaHref(entry.catalog, entry.schema) }, entry.catalog + '.' + entry.schema) },
        { label: 'Type', render: (entry) => kindChip(entry.type) },
        { label: 'Rows', num: true, render: (entry) => fmtNum(entry.stats.rows) },
        { label: 'Size', num: true, render: (entry) => fmtBytes(entry.stats.bytes) },
      ], filter ? matches : matches.slice(0, summaryLimit), { records: true, compact: true, zebra: true, empty: 'No tables match. Try a different name or type.' }), {
        flush: true, hint: !filter && matches.length > summaryLimit ? `First ${summaryLimit} of ${plural(matches.length, 'table')}` : plural(matches.length, 'table'),
        tools: filter && h('button', { class: 'btn sm', onclick: () => { search.value = ''; search.dispatchEvent(new Event('input')); search.focus(); } }, 'Clear filter'),
      });
  }

  function schemaPane(cat, sch) {
    const rows = sch.tables;
    const last = rows.map((t) => t.stats.last_commit).filter(Boolean).sort().pop();
    const totalRows = sum(rows, (t) => t.stats.rows || 0);
    const totalBytes = sum(rows, (t) => t.stats.bytes || 0);
    // the share bar turns a column of numbers into a shape: which table in
    // this schema holds the data
    const share = (t) => {
      const part = totalBytes ? (t.stats.bytes || 0) / totalBytes : 0;
      return h('div', { class: 'meter', title: `${(part * 100).toFixed(1)}% of the schema on disk` },
        h('span', { style: { width: (part * 100).toFixed(2) + '%', background: 'var(--series-1)' } }),
        h('span', { style: { flex: 1, background: 'transparent' } }));
    };
    return h('div', null,
      h('div', { class: 'ct-pane-head' },
        h('div', { class: 'ct-heading' },
          h('h2', { tabindex: -1, 'data-focus': 'schema' }, h('span', { class: 'muted' }, cat.name + '.'), sch.name),
          h('button', { class: 'btn sm', onclick: () => { select('', ''); search.focus(); } }, 'All schemas')),
        h('div', { class: 'sub muted' },
          sch.pipeline ? h('span', null, 'Pipeline ', pipelineLink(sch.pipeline)) : h('span', null, 'No owning pipeline'),
          h('span', null, ' · ', plural(rows.length, 'table')),
          last ? h('span', null, ' · last commit ', h('span', { title: fmtTime(last, true) }, fmtAgo(last))) : null),
        sch.comment ? h('p', { class: 'ct-comment' }, sch.comment) : null),
      h('div', { class: 'kpis' },
        kpi('Tables', String(rows.length), { d: plural(rows.filter((t) => t.type === 'materialized_view').length, 'materialized view') }),
        kpi('Rows', fmtNum(totalRows), { d: 'across this schema' }),
        kpi('Size on disk', fmtBytes(totalBytes), { d: plural(sum(rows, (t) => t.stats.files || 0), 'file') }),
        kpi('Last commit', last ? fmtAgo(last) : '—', { d: last ? fmtTime(last, true) : 'nothing committed yet' })),
      card(null, table([
        { label: 'Table', render: (t) => h('span', { class: 'name' }, h('a', { href: tableHref(t) }, t.name)) },
        { label: 'Type', width: '150px', render: (t) => kindChip(t.type) },
        { label: 'Rows', num: true, render: (t) => fmtNum(t.stats.rows) },
        { label: 'Size', num: true, render: (t) => fmtBytes(t.stats.bytes) },
        { label: 'Share', width: '90px', render: share },
        { label: 'Files', num: true, render: (t) => fmtNum(t.stats.files) },
        { label: 'Last commit', render: (t) => (t.stats.last_commit ? h('span', { class: 'nowrap', title: fmtTime(t.stats.last_commit, true) }, fmtAgo(t.stats.last_commit)) : h('span', { class: 'muted' }, 'never')) },
        { label: 'Comment', wide: true, render: (t) => (t.error ? h('span', { class: 'text-error' }, t.error) : h('span', { class: 'muted truncate' }, t.comment || '')) },
      ], rows, { records: true, compact: true, zebra: true, empty: 'This schema has no tables yet.' }), { flush: true }));
    }

  function summaryPane() {
    const cats = tree.catalogs;
    const schemas = cats.flatMap((c) => c.schemas.map(schema => ({ ...schema, catalog: c.name })));
    const tables = schemas.flatMap((x) => x.tables);
    if (!schemas.length) return card(null, emptyState('No schemas yet',
      'Tables appear here after a pipeline commits its first output.',
      h('a', { class: 'btn', href: '#/pipelines' }, 'View pipelines')));
    const rows = tables.some((t) => t.stats.rows != null) ? sum(tables, (t) => t.stats.rows || 0) : null;
    return h('div', null,
      h('div', { class: 'kpis' },
        kpi('Rows', fmtNum(rows), { d: 'across every table' }),
        kpi('Size on disk', fmtBytes(sum(tables, (t) => t.stats.bytes || 0)), { d: plural(sum(tables, (t) => t.stats.files || 0), 'file') })),
      card('Schemas', table([
        { label: 'Schema', render: (x) => h('a', { href: schemaHref(x.catalog, x.name), onclick: (e) => { e.preventDefault(); select(x.catalog, x.name); } }, cats.length > 1 ? x.catalog + '.' + x.name : x.name) },
        { label: 'Pipeline', render: (x) => (x.pipeline ? pipelineLink(x.pipeline) : h('span', { class: 'muted' }, '—')) },
        { label: 'Tables', num: true, render: (x) => String(x.tables.length) },
        { label: 'Rows', num: true, render: (x) => fmtNum(x.tables.some((t) => t.stats.rows != null) ? sum(x.tables, (t) => t.stats.rows || 0) : null) },
        { label: 'Size', num: true, render: (x) => fmtBytes(sum(x.tables, (t) => t.stats.bytes || 0)) },
        schemas.some(entry => entry.comment) && { label: 'Comment', wide: true, render: (x) => h('span', { class: 'muted truncate' }, x.comment || '') },
      ].filter(Boolean), schemas, { records: true, compact: true, zebra: true, empty: 'This lake holds no tables yet.' }), { flush: true, hint: 'Select a schema for storage and commit details' }),
      tables.length ? tableList(tables, 'Tables') : null);
  }

  // ---- load and paint ------------------------------------------------------

  // The shell is built once: a repaint never detaches the filter box, so it
  // keeps its text and the caret while a live reload refreshes the tree.
  const headHost = h('div');
  const path = h('code');
  const storagePath = h('details', { class: 'lake-path' }, h('summary', null, 'Storage path'), path);
  el.append(headHost, h('div', { class: 'grid g-side-l' },
    card(null, h('div', null, h('div', { class: 'ct-filter-row' }, search), treeHost), { flush: true, class: 'ct-panel' }),
    mainHost));

  function paint() {
    const cats = tree.catalogs;
    const schemas = cats.flatMap((c) => c.schemas);
    const tables = schemas.flatMap((x) => x.tables);
    path.textContent = tree.lake;
    fill(headHost,
      h('div', { class: 'page-head' },
        h('div', null,
          eyebrow('workspace', 'tables by catalog and schema'),
          h('h1', null, 'Catalog'),
          h('div', { class: 'sub' },
            h('span', null, plural(cats.length, 'catalog')),
            h('span', null, plural(schemas.length, 'schema', 'schemas')),
            h('span', null, plural(tables.length, 'table')),
            h('span', null, plural(tables.filter(table => table.type === 'materialized_view').length, 'materialized view')),
            tree.lake ? storagePath : null))),
      tree.error ? h('div', { class: 'warn-box', style: { marginBottom: '16px' } }, h('b', null, 'Part of the catalog could not be read. '), tree.error) : null);
    paintTree();
    paintMain();
  }

  // A tree small enough to read at a glance opens itself: a catalog explorer
  // whose first screen is five closed rows beside an empty column tells the
  // reader nothing about what is in the lake.
  const SMALL_TREE = 40;

  let initialized = false;
  async function load() {
    tree = await api.catalogTree();
    if (tree.catalogs.length && !initialized) {
      const tables = sum(tree.catalogs.flatMap((c) => c.schemas), (sc) => sc.tables.length);
      for (const cat of tree.catalogs) {
        open.add(key(cat.name));
        if (tables <= SMALL_TREE) for (const sch of cat.schemas) open.add(key(cat.name, sch.name));
      }
    }
    if (!sel.catalog && tree.catalogs.length === 1) sel.catalog = tree.catalogs[0].name;
    if (!initialized && sel.catalog && sel.schema) { open.add(key(sel.catalog)); open.add(key(sel.catalog, sel.schema)); }
    if (tree.catalogs.length) initialized = true;
    repaint(el, paint);
  }

  await load();
  const live = liveReloader(load, { host: el, tick: 30000 });
  return { el, onLive: live.onLive, destroy: live.destroy };
}
