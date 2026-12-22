// #/styleguide — the living style guide: every token and every component.
//
// Living, not transcribed. The token names come out of the stylesheets at
// runtime, and every value and contrast ratio is read back from the browser,
// so a token added to css/tokens.css appears here with nobody editing this
// file. A swatch that fails WCAG AA says so in red.
//
// The themes are shown side by side: each panel pins its own color-scheme,
// so one screen says what both themes do.

import { h, s, fill, fmtNum, fmtBytes, fmtDur } from '../util.js';
import {
  card, table, tabs, stateBadge, kindChip, layerChip, typeTag, kpi, toolbar,
  skeleton, emptyState, histogram, field, exprInput, splitPane, toast,
  confirmDialog, decisionBadge, codeBlock, dot, segmented, typeahead, suggestFrom,
  eyebrow, levelIcon, LEVELS, LEVEL_LABEL, pipelineLink,
} from '../components.js';
import { sparkline, meter } from '../charts.js';

const THEMES = [['light', 'Light'], ['dark', 'Dark']];

const SECTIONS = [
  { id: 'colour', label: 'Colour' },
  { id: 'levels', label: 'Levels' },
  { id: 'type', label: 'Type' },
  { id: 'space', label: 'Space, radii, elevation' },
  { id: 'components', label: 'Components' },
  { id: 'data', label: 'Data display' },
];

// Which token groups the colour section shows, and what each one is drawn on.
// The background decides the ratio, so it has to be the one the UI uses.
const COLOUR_GROUPS = [
  { title: 'Surfaces', match: /^surface-/, on: 'surface-page', note: 'Each surface provides the background for text and controls.' },
  { title: 'Borders', match: /^border/, on: 'surface-panel', note: 'Control outlines need 3:1 contrast. Decorative dividers have no minimum.' },
  { title: 'Text', match: /^text-/, on: 'surface-panel', note: 'Every one of these clears 4.5:1 on a panel and on the page.' },
  { title: 'Accent and focus', match: /^(accent|focus-ring-color)/, on: 'surface-panel', note: 'The focus ring is a mark, so it owes 3:1, not 4.5.' },
  { title: 'Status', match: /^status-/, on: 'surface-panel', note: 'Six semantics carry every pipeline state, plus recompute. -fg is text, -solid a mark, -soft a tint to sit on, -border its hairline.' },
  { title: 'Data types', match: /^type-/, on: 'surface-panel', note: 'One colour per family, so the same kind of value is the same colour wherever it is shown.' },
  { title: 'Diff', match: /^diff-/, on: 'surface-panel', note: 'Added, removed and changed. The classes also prefix a sign, so colour is never the only signal.' },
  { title: 'Table kinds', match: /^kind-/, on: 'surface-panel' },
  { title: 'Medallion layers', match: /^layer-/, on: 'surface-panel' },
  { title: 'Update stages', match: /^stage-/, on: 'surface-panel', note: 'The segments of the Gantt track on a run.' },
  { title: 'Chart series', match: /^(series-|chart-)/, on: 'surface-panel', note: 'Eight categorical colours, distinguishable in both themes.' },
];

// What a token is for decides what is asked of it. Text owes WCAG AA's 4.5:1,
// a mark that carries meaning owes 3:1, and a surface or a tint owes nothing
// at all — measuring a badge's soft background against the panel it sits on
// would fail a colour that is doing exactly its job.
const TEXT_TOKEN = /^(type-|kind-|layer-)|(-fg)$|^(text-(primary|secondary|muted|faint)|accent|chart-label)$/;
const MARK_TOKEN = /(-solid)$|^(series-|stage-)|^(border-control|chart-axis|focus-ring-color)$/;

// A few tokens are drawn on something other than their group's surface, and
// measuring them against the panel would be meaningless. --stage-wait is the
// Gantt track the stage colours sit in, so it is ground, not a mark.
const PAIRED_GROUND = { 'text-on-accent': 'accent-solid', 'text-inverse': 'text-primary' };
const GROUND_ANYWAY = new Set(['stage-wait', 'chart-area-opacity', 'chart-grid']);

function duty(name) {
  if (GROUND_ANYWAY.has(name)) return { level: 0, kind: 'ground' };
  if (PAIRED_GROUND[name]) return { level: 4.5, kind: 'text', on: PAIRED_GROUND[name] };
  if (TEXT_TOKEN.test(name)) return { level: 4.5, kind: 'text' };
  if (MARK_TOKEN.test(name)) return { level: 3, kind: 'mark' };
  return { level: 0, kind: 'ground' };
}

const TYPE_SIZES = ['text-2xs', 'text-xs', 'text-sm', 'text-base', 'text-md', 'text-lg', 'text-xl', 'text-2xl', 'text-3xl'];
const WEIGHTS = ['weight-regular', 'weight-medium', 'weight-semibold', 'weight-bold'];
const SPACES = ['space-1', 'space-2', 'space-3', 'space-4', 'space-5', 'space-6', 'space-7', 'space-8', 'space-9', 'space-10', 'space-11'];
const RADII = ['radius-xs', 'radius-sm', 'radius-md', 'radius-lg', 'radius-pill'];
const SHADOWS = ['shadow-sm', 'shadow-md', 'shadow-lg'];

// ---- reading the stylesheet ------------------------------------------------

// tokenNames walks every stylesheet, including the ones app.css pulls in with
// @import, and returns the custom properties declared on :root.
function tokenNames() {
  const found = new Set();
  const visit = (rule) => {
    if (rule.styleSheet) { walk(rule.styleSheet); return; } // @import
    // Take the declarations first. Since CSS nesting, a plain style rule also
    // carries a cssRules list — empty, but truthy — so a grouping check that
    // runs first swallows every rule in the file.
    if (rule.style && /:root/.test(rule.selectorText || '')) {
      for (const prop of rule.style) if (prop.startsWith('--')) found.add(prop.slice(2));
    }
    if (rule.cssRules) for (const inner of rule.cssRules) visit(inner);
  };
  const walk = (sheet) => {
    let rules;
    try { rules = sheet.cssRules; } catch { return; } // a cross-origin sheet
    for (const rule of rules) visit(rule);
  };
  for (const sheet of document.styleSheets) walk(sheet);
  return [...found];
}

// resolverFor reads a token's used value for one theme. Two things make this
// work where the obvious version does not: getComputedStyle on a detached
// element returns nothing, so the probe lives in the document; and a custom
// property's own computed value keeps light-dark() unresolved, so the value
// has to be read back through a property that takes a colour. The probe
// carries its own color-scheme, which is what picks the side of the pair.
function resolverFor(scheme) {
  const probe = h('span', { 'aria-hidden': 'true', style: { display: 'none', colorScheme: scheme } });
  document.body.append(probe);
  const resolve = (name) => {
    probe.style.setProperty('color', `var(--${name})`);
    const used = getComputedStyle(probe).color;
    probe.style.removeProperty('color');
    return used;
  };
  resolve.dispose = () => probe.remove();
  return resolve;
}

// isColour says whether a token holds a colour at all. A group's name pattern
// catches a size (--text-sm) as readily as a colour (--text-muted), and a
// token that is not a colour makes the declaration invalid, which leaves the
// property at its inherited value. So the test is whether the token holds the
// result steady while the inherited colour underneath it changes.
let colourProbe = null;
function isColour(name) {
  if (!colourProbe) {
    const inner = h('span');
    const outer = h('span', { 'aria-hidden': 'true', style: { display: 'none' } }, inner);
    document.body.append(outer);
    colourProbe = { outer, inner };
  }
  const read = (sentinel) => {
    colourProbe.outer.style.setProperty('color', sentinel);
    colourProbe.inner.style.setProperty('color', `var(--${name})`);
    return getComputedStyle(colourProbe.inner).color;
  };
  return read('rgb(1, 2, 3)') === read('rgb(254, 253, 252)');
}

function parseRGB(text) {
  const parts = String(text).match(/[\d.]+/g);
  if (!parts || parts.length < 3) return null;
  return parts.slice(0, 3).map(Number);
}

const channel = (raw) => { const scaled = raw / 255; return scaled <= 0.03928 ? scaled / 12.92 : ((scaled + 0.055) / 1.055) ** 2.4; };
const luminance = (rgb) => 0.2126 * channel(rgb[0]) + 0.7152 * channel(rgb[1]) + 0.0722 * channel(rgb[2]);

function contrast(foreground, background) {
  const first = parseRGB(foreground), second = parseRGB(background);
  if (!first || !second) return null;
  const bright = Math.max(luminance(first), luminance(second));
  const dim = Math.min(luminance(first), luminance(second));
  return (bright + 0.05) / (dim + 0.05);
}

// ---- the page ---------------------------------------------------------------

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Style guide' }]);
  const el = h('div');
  let section = ctx.query.get('s') || SECTIONS[0].id;

  const setSection = (next) => {
    section = next;
    const query = new URLSearchParams(ctx.query); query.set('s', next); ctx.setQuery(query);
    paint();
    el.querySelector('.tabs .on')?.focus({ preventScroll: true });
  };

  function paint() {
    const body = h('div');
    if (section === 'colour') body.append(colourSection());
    else if (section === 'levels') body.append(levelSection());
    else if (section === 'type') body.append(typeSection());
    else if (section === 'space') body.append(spaceSection());
    else if (section === 'components') body.append(componentSection());
    else body.append(dataSection());
    fill(el,
      h('div', { class: 'page-head' },
        h('div', null,
          eyebrow('workspace', 'design system'),
          h('h1', null, 'Style guide'),
          h('div', { class: 'sub' },
            h('span', null, 'Live examples from the dashboard stylesheets.'),
            h('span', null, 'css/tokens.css'),
            h('span', null, 'css/components.css'))),
        h('div', { class: 'actions' },
          h('a', { class: 'btn', href: '#/' }, 'Back to the dashboard'))),
      tabs(SECTIONS, section, setSection),
      body);
  }

  // ---- colour ---------------------------------------------------------------

  function colourSection() {
    const names = tokenNames();
    const host = h('div', { class: 'stack' });
    const result = h('span', { class: 'muted', role: 'status' });
    const filter = h('input', {
      type: 'search', class: 'search', placeholder: 'Filter colour tokens…', 'aria-label': 'Filter colour tokens',
    });
    const groups = [];
    const search = () => {
      const query = filter.value.trim().toLowerCase().replace(/^--/, '');
      let count = 0;
      for (const section of groups) {
        let shown = 0;
        for (const swatch of section.querySelectorAll('.sg-swatch')) {
          swatch.hidden = !swatch.dataset.token.includes(query);
          if (!swatch.hidden) shown++;
        }
        section.hidden = !shown;
        count += shown / THEMES.length;
      }
      result.textContent = count ? `${count} colour token${count === 1 ? '' : 's'}` : 'No matching colours';
    };
    filter.addEventListener('input', search);
    host.append(h('div', { class: 'filters' }, filter, result),
      h('p', { class: 'muted' },
        'Contrast is measured in both themes. Text needs 4.5:1 and marks need 3:1. Backgrounds are labelled “ground”.'));

    const resolvers = THEMES.map(([theme]) => resolverFor(theme));
    for (const group of COLOUR_GROUPS) {
      const members = names.filter((name) => group.match.test(name)).sort();
      if (!members.length) continue;
      const panes = THEMES.map(([theme, labelText], index) => {
        const resolve = resolvers[index];
        const backdrop = resolve(group.on);
        return themePanel(theme, labelText,
          h('div', { class: 'sg-grid' }, members.filter(isColour).map((name) => swatch(name, resolve, backdrop))));
      });
      groups.push(card(group.title,
        h('div', null,
          group.note ? h('p', { class: 'muted' }, group.note) : null,
          h('div', { class: 'grid g2' }, panes)),
        { hint: `on --${group.on}`, class: 'sg-section' }));
    }
    host.append(...groups);
    search();
    for (const resolve of resolvers) resolve.dispose();
    return host;
  }

  // themePanel draws its children in one theme whatever the rest of the page
  // is set to. color-scheme has to be the thing that is set: light-dark()
  // resolves against the element's used colour scheme, and data-theme only
  // ever matches :root.
  function themePanel(scheme, labelText, body) {
    return h('div', { class: 'sg-pane', style: { colorScheme: scheme } },
      h('div', { class: 'section-title', style: { margin: '0 0 var(--space-5)' } }, labelText), body);
  }

  function swatch(name, resolve, groupBackdrop) {
    const { level, kind, on } = duty(name);
    const value = resolve(name);
    const backdrop = on ? resolve(on) : groupBackdrop;
    const ratio = contrast(value, backdrop);
    const passes = ratio == null || !level || ratio >= level;
    const face = kind === 'text'
      ? h('span', { class: 'sg-chip sg-chip-text', style: { color: `var(--${name})`, background: `var(--${on || 'surface-panel'})` } }, 'Ag 0123')
      : h('span', { class: 'sg-chip', style: { background: `var(--${name})` } });
    const verdict = !level
      ? h('span', { class: 'sg-ratio ground' }, 'ground')
      : h('span', { class: ['sg-ratio', passes ? 'pass' : 'fail'] },
        ratio == null ? 'not a colour' : `${ratio.toFixed(2)}:1 ${passes ? 'AA' : 'under ' + level}`);
    return h('div', { class: 'sg-swatch', 'data-token': name }, face,
      h('div', { class: 'sg-meta' },
        h('code', null, '--' + name),
        on ? h('code', { class: 'faint' }, 'on --' + on) : null,
        h('code', null, value), verdict));
  }

  // ---- type -------------------------------------------------------------------

  function typeSection() {
    const sizeOf = (name) => getComputedStyle(document.documentElement).getPropertyValue('--' + name).trim();
    return h('div', { class: 'stack' },
      card('Scale', h('div', null, TYPE_SIZES.map((name) => h('div', { class: 'sg-specimen' },
        h('code', null, '--' + name + ' · ' + sizeOf(name)),
        h('span', { style: { fontSize: `var(--${name})` } }, 'Rows read 9,591 · page_views committed v18'))))),
      card('Weight', h('div', null, WEIGHTS.map((name) => h('div', { class: 'sg-specimen' },
        h('code', null, '--' + name),
        h('span', { style: { fontWeight: `var(--${name})` } }, 'Upstream commit woke the analytics pipeline'))))),
      card('Faces', h('div', null,
        h('div', { class: 'sg-specimen' }, h('code', null, '--font-sans'), h('span', null, 'The system sans: labels, prose, headings. No web font is loaded.')),
        h('div', { class: 'sg-specimen' }, h('code', null, '--font-mono'), h('span', { class: 'mono' }, 'The system mono: identifiers, SQL, values. page_views · v18 · 9,591')))),
      card('Tabular numerals', h('div', null,
        h('p', { class: 'muted' }, 'Compact tables use 12px headings and 13px body text. Every number in the dashboard is tabular, so a column of them lines up on the decimal rather than wandering.'),
        table([
          { label: 'Table', render: (row) => h('span', { class: 'mono' }, row.name) },
          { label: 'Rows', num: true, render: (row) => fmtNum(row.rows) },
          { label: 'Size', num: true, render: (row) => fmtBytes(row.bytes) },
          { label: 'Last run', num: true, render: (row) => fmtDur(row.ms) },
        ], [
          { name: 'bronze_events', rows: 122431, bytes: 14 * 1024 * 1024, ms: 1570 },
          { name: 'page_views', rows: 9591, bytes: 8.7 * 1024 * 1024, ms: 782 },
          { name: 'views_per_day', rows: 3907, bytes: 1.2 * 1024 * 1024, ms: 439 },
          { name: 'customer_profile', rows: 487, bytes: 138 * 1024, ms: 153 },
        ], { compact: true, class: 'measure-narrow' }))),
      card('Measure', h('div', null,
        h('p', null, 'Prose is capped at --measure so a paragraph never runs the width of a 1600px screen. A data table ignores it: density is the point there, and a table scrolls sideways rather than wrapping its words.'))));
  }

  // ---- levels -------------------------------------------------------------------

  // The dashboard shows five levels: the workspace, a pipeline, a table, a
  // column and an update (with sources and the editor beside them). Each
  // page says its level in words and with an icon, so a pipeline never looks
  // like a table. "Layer" is the word for bronze, silver and gold only.
  function levelSection() {
    const uses = {
      workspace: 'Overview, Pipelines, Updates, Catalog, Compute, Metrics, Event log',
      pipeline: 'a pipeline page and its settings; every link to a pipeline',
      table: 'a table page, in the pipeline view or the catalog',
      column: 'a column of a table',
      source: 'a file folder, a Kafka topic, a Delta table or manual rows',
      update: 'one run of one pipeline',
      editor: 'a pipeline open in the editor',
    };
    const crumbs = (trail) => h('nav', { class: 'crumbs', 'aria-label': 'Breadcrumb example' }, trail.flatMap((crumb, index) => [
      index ? h('span', { class: 'sep', 'aria-hidden': 'true' }, '/') : null,
      (index < trail.length - 1 ? h('a', { href: '#/styleguide?s=levels' }, levelIcon(crumb.level), crumb.label)
        : h('b', null, crumb.level ? levelIcon(crumb.level) : null, crumb.label)),
    ]));
    const heads = [
      ['Workspace', 'Pipelines', 'workspace', null],
      ['Pipeline', 'ingest', 'pipeline', 'SQL'],
      ['Table', 'orders', 'table', ['Streaming table · in pipeline ', pipelineLink('ingest')]],
      ['Update', 'Update #6', 'update', ['of pipeline ', pipelineLink('reports')]],
      ['Editing', 'ingest', 'editor', 'pipeline ingest'],
    ];
    return h('div', { class: 'stack' },
      card('Level icons', h('div', { class: 'stack' },
        h('p', { class: 'muted' }, 'Shape and icon say the level. Colour says a state or a kind, never the level. The icons are hidden from screen readers; the level is always in the text.'),
        table([
          { label: 'Icon', width: '60px', render: (level) => levelIcon(level) },
          { label: 'Level', width: '120px', render: (level) => h('b', null, LEVEL_LABEL[level]) },
          { label: 'Where', render: (level) => h('span', { class: 'muted' }, uses[level]) },
        ], LEVELS, { compact: true }))),
      card('Page headings', h('div', { class: 'stack' },
        h('p', { class: 'muted' }, 'pageHead({ level, detail, title, chips, sub, actions }) puts an eyebrow with the level above every h1, so a pipeline and a table with the same name never have the same heading.'),
        h('div', { class: 'grid g2' }, THEMES.map(([theme, labelText]) => themePanel(theme, labelText,
          h('div', { class: 'stack' }, heads.map(([, title, level, detail]) => h('div', { class: 'page-head', style: { margin: 0 } },
            h('div', null, eyebrow(level, detail), h('h1', { style: { fontSize: 'var(--text-xl)' } }, title)))))))))),
      card('Breadcrumbs', h('div', { class: 'stack' },
        h('p', { class: 'muted' }, 'Every trail starts at the workspace. A part with a level carries its icon, and its accessible name says the level: "Pipeline ingest". The browser tab says it too: "orders · Table · ingest · stream".'),
        crumbs([{ label: 'shop', level: 'workspace' }, { label: 'Pipelines' }, { label: 'ingest', level: 'pipeline' }, { label: 'orders', level: 'table' }]),
        crumbs([{ label: 'shop', level: 'workspace' }, { label: 'Pipelines' }, { label: 'ingest', level: 'pipeline' }, { label: 'Update #6', level: 'update' }]),
        crumbs([{ label: 'shop', level: 'workspace' }, { label: 'Catalog' }, { label: 'main.ingest' }, { label: 'orders', level: 'table' }]))),
      card('Links to a level', h('div', { class: 'stack' },
        h('p', { class: 'muted' }, 'pipelineLink() puts the pipeline icon in front of the name. A name in a table that opens a page is underlined before it is hovered.'),
        row('pipelineLink()', pipelineLink('ingest'), pipelineLink('reports')),
        row('.tbl .name a', h('table', { class: 'tbl compact' }, h('tbody', null, h('tr', null,
          h('td', null, h('span', { class: 'name' }, pipelineLink('ingest'))),
          h('td', null, h('span', { class: 'name' }, h('a', { href: '#/styleguide?s=levels' }, 'orders'))))))))),
      card('Table kinds', h('div', { class: 'stack' },
        h('p', { class: 'muted' }, 'A kind chip always has its words. No kind uses the accent blue, which means a link, the selection or the running state.'),
        row('.chip.kind', ...['source', 'streaming_table', 'materialized_view', 'auto_cdc', 'auto_cdc_history', 'view', 'sink', 'external'].map((kind) => kindChip(kind))),
        h('div', { class: 'grid g2' }, THEMES.map(([theme, labelText]) => themePanel(theme, labelText,
          h('div', { class: 'sg-row' }, ['source', 'streaming_table', 'materialized_view', 'auto_cdc', 'view', 'sink', 'external'].map((kind) => kindChip(kind)),
            h('a', { href: '#/styleguide?s=levels' }, 'a link'), stateBadge('running'), stateBadge('idle'))))))),
      card('Candidate colours', candidateTable(), { flush: true,
        hint: 'the owner picks; the chosen value is in css/tokens.css' }));
  }

  // The colours weighed for streaming tables, AUTO CDC tables and views.
  // Each ratio is measured here against the panel and the chip background,
  // in both themes. The first of each group is the one in tokens.css.
  function candidateTable() {
    const candidates = [
      { kind: 'Streaming table', name: 'Cyan (chosen)', light: '#0a6a94', dark: '#4cc0ef' },
      { kind: 'Streaming table', name: 'Teal cyan', light: '#00718a', dark: '#45c6d8' },
      { kind: 'Streaming table', name: 'Indigo', light: '#4b4fc4', dark: '#a0a3ff' },
      { kind: 'AUTO CDC', name: 'Magenta (chosen)', light: '#a12d7e', dark: '#ee80c6' },
      { kind: 'AUTO CDC', name: 'Plum', light: '#8f3aa0', dark: '#d98ae8' },
      { kind: 'View', name: 'Olive (chosen)', light: '#5f6f12', dark: '#b3c45a' },
      { kind: 'View', name: 'Slate (before)', light: '#53627a', dark: '#93a3bb' },
    ];
    const resolvers = THEMES.map(([theme]) => resolverFor(theme));
    const grounds = resolvers.map((resolve) => [resolve('surface-panel'), resolve('surface-raised')]);
    resolvers.forEach((resolve) => resolve.dispose());
    const hexRGB = (hex) => `rgb(${[1, 3, 5].map((start) => parseInt(hex.slice(start, start + 2), 16)).join(', ')})`;
    const sample = (colour, theme) => h('span', { class: 'chip kind', style: { color: colour, colorScheme: theme } }, 'Ag 0123');
    const ratios = (colour, index) => {
      const worst = Math.min(...grounds[index].map((ground) => contrast(hexRGB(colour), ground)));
      return h('span', { class: ['sg-ratio', worst >= 4.5 ? 'pass' : 'fail'] }, worst.toFixed(2) + ':1');
    };
    return table([
      { label: 'Kind', render: (entry) => entry.kind },
      { label: 'Candidate', render: (entry) => h('b', null, entry.name) },
      { label: 'Light', render: (entry) => h('span', { class: 'row' }, sample(entry.light, 'light'), h('code', null, entry.light), ratios(entry.light, 0)) },
      { label: 'Dark', render: (entry) => h('span', { class: 'row sg-pane', style: { colorScheme: 'dark', padding: 'var(--space-2) var(--space-3)' } }, sample(entry.dark, 'dark'), h('code', null, entry.dark), ratios(entry.dark, 1)) },
    ], candidates, { compact: true });
  }

  // ---- space, radii, elevation --------------------------------------------------

  function spaceSection() {
    const valueOf = (name) => getComputedStyle(document.documentElement).getPropertyValue('--' + name).trim();
    return h('div', { class: 'stack' },
      card('Spacing', h('div', null,
        h('p', { class: 'muted' }, 'A 4px base. Every gap, pad and margin in the dashboard is one of these.'),
        h('div', null, SPACES.map((name) => h('div', { class: 'sg-specimen' },
          h('code', null, `--${name} · ${valueOf(name)}`),
          h('span', { class: 'sg-space', style: { width: `var(--${name})` } })))))),
      card('Radii', h('div', { class: 'sg-row' }, RADII.map((name) => h('div', null,
        h('div', { class: 'sg-radius', style: { borderRadius: `var(--${name})` } }, valueOf(name)),
        h('code', { class: 'faint' }, '--' + name))))),
      card('Elevation', h('div', { class: 'sg-row' }, SHADOWS.map((name) => h('div', null,
        h('div', { class: 'sg-elev', style: { boxShadow: `var(--${name})` } }, name.replace('shadow-', '')),
        h('code', { class: 'faint' }, '--' + name))))),
      card('Focus ring', h('div', null,
        h('p', null, 'One ring everywhere, never removed. Tab through these: the outline is --focus-ring-width of --focus-ring-color at --focus-ring-offset, and it clears 3:1 against both the page and a panel.'),
        h('div', { class: 'sg-row' },
          h('button', { class: 'btn' }, 'A button'),
          h('button', { class: 'btn primary' }, 'A primary button'),
          h('input', { class: 'input', type: 'text', placeholder: 'An input', 'aria-label': 'Focus ring demo' }),
          h('a', { href: '#/styleguide?s=space' }, 'A link'),
          h('select', { class: 'sel', 'aria-label': 'Focus ring demo select' }, h('option', null, 'A select'))))),
      card('Motion', h('div', null,
        h('p', null, 'Two durations and one easing curve: --duration-fast for a hover, --duration-base for anything that moves across the screen. Every animation stops under prefers-reduced-motion.'))));
  }

  // ---- components ------------------------------------------------------------------

  function componentSection() {
    const expression = exprInput({
      label: 'Expression', sigil: 'SQL', value: "amount > 0 AND customer_id IS NOT NULL",
      help: 'An expectation, as it would be typed.',
      onInput: (text) => (text.trim().endsWith('AND') ? 'the expression stops after AND' : null),
    });
    const broken = exprInput({ label: 'Expression that does not parse', sigil: 'SQL', value: 'amount > ', error: "expected a value after '>'" });

    return h('div', { class: 'stack' },
      card('Workspace navigation', h('div', { class: 'stack' },
        h('p', null, 'The active sidebar link has a leading bar. The selected tab has a tinted background and an underline. Both use the accent colour. Page titles scale with the viewport.'),
        h('p', null, 'The overview highlights populated health groups. Zero counts stay available as filters. Error and warning messages have a solid leading edge.'),
        h('nav', { class: 'kpis health-tiles', 'aria-label': 'Example health filters' },
          h('a', { class: 'kpi health-tile accent-running', href: '#/pipelines?state=running' },
            h('span', { class: 'k' }, 'Running'), h('span', { class: 'v' }, '1'), h('span', { class: 'd' }, 'ingest')),
          h('a', { class: 'kpi health-tile health-empty', href: '#/pipelines?state=failed' },
            h('span', { class: 'k' }, 'Failed'), h('span', { class: 'v' }, '0'))),
        h('div', { class: 'ov-clear' }, h('b', null, 'Nothing needs attention.'), ' No failures, late tables or holds.'))),
      card('Reading a pipeline', h('div', { class: 'stack' },
        h('p', null, 'Catalog entries use the same abbreviations as graph nodes. Table headings call out quality warnings and breaches.'),
        row('Catalog and quality', h('span', { class: 'chip kind ct-kind kind-streaming_table' }, 'ST'),
          h('span', { class: 'chip kind ct-kind kind-materialized_view' }, 'MV'),
          h('span', { class: 'badge sem-warning' }, 'validity · warn')),
        h('p', null, 'Graph arrows and editor ports use --border-control. On narrow screens lineage centres on the selected table and the palette scrolls above the canvas. The palette and step panel have attached headings. With no selection, the first six steps link to settings and row previews.'),
        h('div', { class: 'ed-shortcuts' },
          h('button', { type: 'button', class: 'ed-shortcut', onclick: () => toast('Selected Read files') },
            h('b', null, 'Read files'), h('span', { class: 'mono' }, 'landing/orders/'))))),
      card('Buttons', h('div', { class: 'stack' },
        row('.btn', h('button', { class: 'btn' }, 'Default'), h('button', { class: 'btn primary' }, 'Primary'), h('button', { class: 'btn danger' }, 'Danger'), h('button', { class: 'btn danger primary' }, 'Danger, filled'), h('button', { class: 'btn ghost' }, 'Ghost'), h('button', { class: 'btn', disabled: true }, 'Disabled')),
        row('.btn.sm', h('button', { class: 'btn sm' }, 'Small'), h('button', { class: 'btn sm primary' }, 'Small primary')),
        row('.icon-btn', h('button', { class: 'icon-btn', 'aria-label': 'Zoom in' }, '+'), h('button', { class: 'icon-btn', 'aria-label': 'Zoom out' }, '−')),
        row('segmented()', segmented([
          { id: '15m', label: '15m', title: 'Show the last 15 minutes' },
          { id: '1h', label: '1h', title: 'Show the last hour' },
          { id: '24h', label: '24h', title: 'Show the last 24 hours' },
        ], '15m', () => {})),
        h('p', { class: 'muted' }, 'Each option of a segmented control carries its own title, because a label of one word rarely says what picking it shows.'))),

      card('Status badges', h('div', { class: 'stack' },
        h('p', { class: 'muted' }, 'Six semantics carry every pipeline state. A badge never relies on colour alone: it carries its word and its dot.'),
        row('.badge', ...['completed', 'running', 'waiting', 'failed', 'queued', 'paused'].map((state) => stateBadge(state))),
        row('.badge.lg', stateBadge('running', { lg: true }), stateBadge('failed', { lg: true })),
        row('.badge.outline', h('span', { class: 'badge outline' }, 'Read-only server')),
        row('.dot', ...['ok', 'running', 'recomputing', 'failed', 'queued', 'waiting', 'paused', 'skipped'].map((state) => dot(state))))),

      card('Chips and tags', h('div', { class: 'stack' },
        row('.chip.kind', kindChip('source'), kindChip('streaming_table'), kindChip('materialized_view'), kindChip('view'), kindChip('sink')),
        row('.chip.layer-*', layerChip('bronze'), layerChip('silver'), layerChip('gold')),
        row('.type-tag', ...['STRING', 'BIGINT', 'DECIMAL(10,2)', 'BOOLEAN', 'TIMESTAMP', 'BINARY', 'STRUCT<a:INT>'].map((type) => typeTag(type))),
        row('.dec', decisionBadge({ kind: 'new_data' }), decisionBadge({ kind: 'recompute', reason: 'the definition changed' }), decisionBadge({ kind: 'full_refresh' }), decisionBadge({ kind: 'unchanged' }), decisionBadge({ kind: 'breaking' })))),

      card('Panels, toolbars and split panes', h('div', { class: 'stack' },
        h('p', { class: 'muted' }, 'splitPane(aside, main, {right, asideWidth}) — the aside sticks and scrolls on its own, so a long list never pushes the detail off the screen. Below 1100px the two stack.'),
        h('div', { class: 'card', style: { overflow: 'hidden' } },
          toolbar(h('input', { class: 'search', type: 'search', placeholder: 'Filter', 'aria-label': 'Style guide filter demo' }),
            h('select', { class: 'sel', 'aria-label': 'Style guide select demo' }, h('option', null, 'All pipelines')),
            h('span', { class: 'grow' }), h('button', { class: 'btn sm' }, 'An action')),
          splitPane(
            h('div', { style: { padding: 'var(--space-5)' } }, h('div', { class: 'section-title', style: { marginTop: 0 } }, 'Aside'), h('div', { class: 'muted' }, 'A tree, a list of runs, a list of columns.')),
            h('div', { style: { padding: 'var(--space-5)' } }, h('div', { class: 'section-title', style: { marginTop: 0 } }, 'Main'), h('div', { class: 'muted' }, 'What the aside opens.')),
            { asideWidth: '220px', sticky: false })))),

      card('Forms', h('div', { class: 'grid g2' },
        h('div', { class: 'stack' },
          field('Pipeline name', h('input', { class: 'input', type: 'text', value: 'analytics' }), { help: 'field(label, control, {help, error})' }),
          field('Trigger', h('select', { class: 'sel' }, h('option', null, 'Every 1m'), h('option', null, 'Manual')), { help: 'A select takes the same height and edge as an input.' }),
          field('Rejected', h('input', { class: 'input invalid', type: 'text', value: 'not a duration' }), { error: 'expected a duration such as 30s or 5m' }),
          h('label', { class: 'checkbox' }, h('input', { type: 'checkbox', checked: true }), 'Recompute downstream')),
        h('div', { class: 'stack' }, expression.el, broken.el))),

      card('Typeahead', typeaheadSample()),

      card('Feedback', h('div', { class: 'stack' },
        row('toast()', h('button', { class: 'btn', onclick: () => toast('analytics: update requested') }, 'Show a toast'),
          h('button', { class: 'btn danger', onclick: () => toast('analytics: the server refused', true) }, 'Show an error toast')),
        row('confirmDialog()', h('button', { class: 'btn', onclick: () => confirmDialog('Full refresh?', 'This drops every table and recomputes from the sources.', 'Full refresh', true) }, 'Open the dialog')),
        h('div', { class: 'error-box' }, h('div', null, h('b', null, 'Update #12 failed. '), h('pre', null, "expectation positive_amount failed for 3 rows (policy FAIL UPDATE): first failing row invoice_id='INV-20991' amount=-12.50"))),
        h('div', { class: 'warn-box' }, h('div', null, h('b', null, 'Waiting for input. '), "billing.revenue_daily has no columns yet: no data committed.")),
        h('div', { class: 'note-box info' }, h('div', null, h('b', null, 'Queued. '), 'Woken by an upstream commit (events_clean v22).')))),

      card('Empty states', h('div', { class: 'grid g2' },
        h('div', { class: 'card' }, emptyState('No updates yet', 'This pipeline has never run. Its first update reads every source from the beginning.', h('button', { class: 'btn primary' }, 'Run now'))),
        h('div', { class: 'card' }, emptyState('Nothing matches that filter', 'Clear the search, or widen the level to include info.')))),

      card('Loading', h('div', { class: 'grid g2' },
        h('div', null, h('div', { class: 'section-title', style: { marginTop: 0 } }, 'skeleton()'),
          h('div', { class: 'card', style: { padding: 'var(--space-5)' } }, skeleton('text', 4)),
          h('div', { style: { height: 'var(--space-5)' } }),
          h('div', { class: 'card', style: { padding: 'var(--space-5)' } }, skeleton('rows', 5))),
        h('div', null, h('div', { class: 'section-title', style: { marginTop: 0 } }, 'the spinner, for a whole page'),
          h('div', { class: 'card' }, h('div', { class: 'loading' }, 'Loading…'))))));
  }

  // ---- data display -----------------------------------------------------------------

  // typeaheadSample shows both ways the typeahead picks: a whole value
  // from a list, and a word inside an expression.
  function typeaheadSample() {
    const tables = h('input', { class: 'input', id: 'sg-typeahead-table', placeholder: 'start typing: ord', autocomplete: 'off', spellcheck: 'false' });
    typeahead(tables, { suggest: suggestFrom([
      { value: 'orders', detail: 'streaming table' },
      { value: 'orders_by_country', detail: 'materialized view' },
      { value: 'order_lines', detail: 'streaming table' },
      { value: 'customers', detail: 'streaming table' },
    ]) });
    const columns = [['amount', 'DECIMAL(10,2)'], ['country', 'STRING'], ['customer_id', 'BIGINT'], ['created_at', 'TIMESTAMP']];
    const expression = exprInput({ label: 'A word inside an expression', sigil: 'fx', placeholder: 'start typing: am', help: 'suggest(text, caret) says which characters a pick replaces.' });
    expression.input.id = 'sg-typeahead-expr';
    typeahead(expression.input, {
      host: expression.el,
      suggest(text, caret) {
        const word = (text.slice(0, caret).match(/[A-Za-z_]\w*$/) || [''])[0];
        if (!word) return null;
        const items = columns.filter(([name]) => name.startsWith(word.toLowerCase()))
          .map(([name, type]) => ({ value: name, detail: type, note: 'column' }));
        return { items, from: caret - word.length, to: caret };
      },
    });
    return h('div', { class: 'grid g2' },
      h('div', { class: 'stack' },
        field('A whole value from a list', tables, { help: 'typeahead(input, { suggest: suggestFrom(list) })' }),
        h('p', { class: 'muted' }, 'Arrows move, Enter or Tab picks, Escape shuts the list and Ctrl+Space opens it. The input is a combobox and the list a listbox, so a screen reader follows the active option.')),
      h('div', { class: 'stack' }, expression.el));
  }

  function dataSection() {
    const rows = [
      { table: 'bronze_events', type: 'streaming_table', layer: 'bronze', rows: 122431, bytes: 14.2 * 1024 * 1024, note: 'Raw arrivals, exactly as the files held them, kept forever for replay.', state: 'completed' },
      { table: 'events_clean', type: 'streaming_table', layer: 'silver', rows: 92004, bytes: 11.1 * 1024 * 1024, note: null, state: 'running' },
      { table: 'page_views', type: 'materialized_view', layer: 'silver', rows: 9591, bytes: 8.7 * 1024 * 1024, note: 'One row per page view, joined with the user who made it.', state: 'completed' },
      { table: 'revenue_daily', type: 'materialized_view', layer: 'gold', rows: 2041, bytes: 632 * 1024, note: null, state: 'failed' },
      { table: 'revenue_export', type: 'sink', layer: 'gold', rows: 16204, bytes: 1.8 * 1024 * 1024, note: 'Written out for finance every night.', state: 'queued' },
    ];
    const spread = [2, 5, 9, 14, 22, 31, 27, 19, 12, 7, 4, 2, 1];
    const sample = [
      ['evt-9f2a81', 1042, 'US', '/pricing', '2026-12-07T10:41:43Z'],
      ['evt-9f2a82', 1042, null, '/docs/getting-started-with-streaming-tables', '2026-12-07T10:41:44Z'],
      ['evt-9f2a83', 7781, 'DE', '/', '2026-12-07T10:41:44Z'],
      ['evt-9f2a84', null, 'FR', '/pricing', '2026-12-07T10:41:45Z'],
    ];
    const sampleCols = [{ name: 'event_id', type: 'STRING' }, { name: 'user_id', type: 'BIGINT' }, { name: 'country', type: 'STRING' }, { name: 'page', type: 'STRING' }, { name: 'ts', type: 'TIMESTAMP' }];

    return h('div', { class: 'stack' },
      card('KPI tiles', h('div', { class: 'kpis' },
        kpi('Running now', '1', { d: 'ingest', accent: 'running' }),
        kpi('Failed', '1', { d: 'billing', accent: 'failed' }),
        kpi('Rows changed', '679k', { d: '53 updates in the last hour' }),
        kpi('Update success', '96.1%', { d: 'over recent updates', accent: 'ok' }),
        kpi('Source backlog', '10', { d: 'files or versions waiting', accent: 'waiting' })),
        { hint: 'Values scale with the available width. Use the detail line for context or a link to the update.' }),

      card('Data table', table([
        { label: 'Table', render: (row) => h('span', { class: 'name mono' }, row.table) },
        { label: 'Type', width: '150px', render: (row) => kindChip(row.type) },
        { label: 'Layer', width: '90px', render: (row) => layerChip(row.layer) },
        { label: 'State', width: '130px', render: (row) => stateBadge(row.state) },
        { label: 'Rows', num: true, render: (row) => fmtNum(row.rows) },
        { label: 'Size', num: true, render: (row) => fmtBytes(row.bytes) },
        { label: 'Share', width: '90px', render: (row) => meter([{ value: row.bytes, color: 'var(--series-1)', name: 'this table' }, { value: 36 * 1024 * 1024 - row.bytes, color: 'transparent', name: 'the rest' }]) },
        { label: 'Comment', wide: true, render: (row) => (row.note ? h('span', { class: 'muted truncate' }, row.note) : h('span', { class: 'cell-null' }, 'null')) },
      ], rows, { compact: true, zebra: true }),
        { flush: true, hint: 'sticky header · numbers right in tabular figures · a null shown as absent · a long cell truncated with the whole value in its title' }),

      card('Value grid', valueGrid(sampleCols, sample),
        { flush: true, hint: '.tbl.data — monospace, first column frozen, scrolls sideways rather than wrapping' }),

      card('Diffs', h('div', null,
        h('p', { class: 'muted' }, 'A sign goes in front of the colour, so the difference survives a reader who cannot tell the two hues apart.'),
        table([
          { label: 'Change', width: '120px', render: (row) => h('span', { class: row.kind === 'added' ? 'diff-added' : row.kind === 'removed' ? 'diff-removed' : 'diff-changed' }, row.kind) },
          { label: 'invoice_id', render: (row) => h('span', { class: 'mono' }, row.id) },
          { label: 'amount', num: true, render: (row) => (row.kind === 'changed'
            ? h('span', null, h('span', { class: 'diff-removed bare' }, row.was), ' → ', h('span', { class: 'diff-added bare' }, row.now))
            : h('span', { class: 'mono' }, row.now)) },
          { label: 'status', render: (row) => h('span', { class: 'mono' }, row.status) },
        ], [
          { kind: 'added', id: 'INV-21004', now: '128.00', status: 'open' },
          { kind: 'removed', id: 'INV-20991', now: '-12.50', status: 'void' },
          { kind: 'changed', id: 'INV-20880', was: '94.00', now: '96.40', status: 'open' },
        ], { compact: true, rowClass: (row) => 'diff-row-' + row.kind })),
        { hint: '.diff-added / .diff-removed / .diff-changed, and tr.diff-row-*' }),

      card('Sparklines, histograms and meters', h('div', { class: 'grid g3' },
        h('div', null, h('div', { class: 'section-title', style: { marginTop: 0 } }, 'sparkline()'),
          h('div', { class: 'row' }, sparkline([3, 5, 4, 8, 6, 9, 7, 11, 10, 14], { color: 'var(--series-1)' })),
          h('div', { class: 'row' }, sparkline([3, 5, 4, 8, 6, 9, 7, 11, 10, 14].map((value) => ({ v: value, color: 'var(--status-ok-solid)' })), { kind: 'bar', width: 140 })),
          h('div', { class: 'faint' }, 'one trend, no axis, read beside the number it belongs to')),
        h('div', null, h('div', { class: 'section-title', style: { marginTop: 0 } }, 'histogram()'),
          histogram(spread, { color: 'var(--series-5)', label: (value, index) => `bucket ${index}: ${value} rows` }),
          h('div', { class: 'histogram-axis' }, h('span', null, '0'), h('span', null, '1.2k')),
          h('div', { class: 'faint' }, "the shape of a column's values, small enough for a cell")),
        h('div', null, h('div', { class: 'section-title', style: { marginTop: 0 } }, 'meter() and .progress'),
          meter([{ value: 309000, color: 'var(--status-ok-solid)', name: 'passed' }, { value: 679, color: 'var(--status-error-solid)', name: 'failed' }]),
          h('div', { style: { height: 'var(--space-5)' } }),
          h('div', { class: 'progress' }, h('span', { style: { width: '62%' } })),
          h('div', { class: 'faint' }, 'a proportion, and work in flight')))),

      card('Code', h('div', { class: 'stack' },
        codeBlock("CREATE OR REFRESH MATERIALIZED VIEW page_views AS\nSELECT e.event_id, e.user_id, u.country, e.page, e.ts\nFROM STREAM ingest.events_clean e\nJOIN ingest.users u ON e.user_id = u.user_id\nWHERE e.event_type = 'page_view';", 'sql'),
        codeBlock("Write page_views [version append]\n└─ Project [event_id, user_id, country, page, ts]\n   └─ Filter [e.event_type = 'page_view']\n      └─ Hash join [INNER ON e.user_id = u.user_id]\n         ├─ Scan ingest.events_clean [STREAM]\n         └─ Scan ingest.users", 'plan'))));
  }

  const row = (name, ...parts) => h('div', { class: 'sg-row' }, h('code', { class: 'faint', style: { minWidth: '110px' } }, name), parts);

  // A grid of values as the data inspector shows them: monospace, the first
  // column frozen, numbers right, an absent value marked rather than blank.
  function valueGrid(columns, values) {
    const isNumber = (column) => column.type === 'BIGINT';
    const head = h('tr', null, columns.map((column, index) =>
      h('th', { class: [index === 0 && 'pin', isNumber(column) && 'num'] }, column.name, h('small', null, column.type))));
    const cell = (value, index) => (value == null
      ? h('td', { class: ['cell-null', isNumber(columns[index]) && 'num'] }, 'null')
      : h('td', { class: [index === 0 && 'pin', isNumber(columns[index]) && 'num'], title: String(value) }, String(value)));
    const body = values.map((record) => h('tr', null, record.map(cell)));
    return h('div', null,
      h('div', { class: 'preview-grid' },
        h('table', { class: 'tbl compact data' }, h('thead', null, head), h('tbody', null, body))),
      h('div', { class: 'panel-foot' }, `${values.length} rows of 9,591`, h('span', { class: 'grow' }), h('span', null, 'version 18')));
  }

  paint();
  return { el };
}
