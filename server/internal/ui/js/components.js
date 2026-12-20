// Shared UI pieces used by several pages.

import { h, s, clear, esc, fmtNum, fmtDur, fmtAgo, fmtTime, fmtBytes, fmtPct, fmtIn, stateClass, typeFamily, label, DECISION_LABEL, CATEGORY_LABEL, CATEGORY_HELP, CAUSE_LABEL, KIND_LABEL, ORIGIN_LABEL, plural, pipelineHref, tableHref, updateHref } from './util.js';
import { tip } from './charts.js';
import * as api from './api.js';

const STATE_TEXT = { completed: 'Completed', running: 'Running', failed: 'Failed', queued: 'Queued', waiting: 'Waiting', idle: 'Idle', canceled: 'Canceled', paused: 'Paused', pending: 'Pending', stopped: 'Stopped', skipped: 'Skipped', recomputing: 'Recomputing', interrupted: 'Interrupted' };

export function stateBadge(st, o = {}) {
  const c = stateClass(st);
  return h('span', { class: ['badge', 'st-' + c, o.lg && 'lg'] }, h('span', { class: 'dot' }), STATE_TEXT[st] || label({}, st || 'idle'));
}

export const dot = (st) => h('span', { class: 'dot st-' + stateClass(st), title: st || '' });

// Freshness levels reuse the status colours: a breach reads like a
// failure, a warning like a pipeline that waits, and a fresh table like a
// completed update. No new colour is introduced.
const FRESHNESS_STATE = { breach: 'failed', warn: 'waiting', ok: 'completed' };
const FRESHNESS_TEXT = { breach: 'Stale', warn: 'Falling behind', ok: 'Fresh' };

// worstFreshness returns the worst level over a pipeline's declared
// tables, or null when the pipeline declared no bound.
export function worstFreshness(list) {
  if (!list || !list.length) return null;
  for (const level of ['breach', 'warn', 'ok']) {
    const found = list.find((f) => f.level === level);
    if (found) return found;
  }
  return null;
}

// freshnessBadge shows one table's standing against its declared bound.
export function freshnessBadge(f, o = {}) {
  if (!f) return null;
  const el = h('span', { class: ['badge', 'st-' + stateClass(FRESHNESS_STATE[f.level] || 'idle'), o.lg && 'lg'] },
    h('span', { class: 'dot' }), FRESHNESS_TEXT[f.level] || f.level);
  const bound = f.error_after_seconds ? `${fmtDur(f.error_after_seconds * 1000)} allowed` : 'no bound';
  tip(el, `<b>${esc(f.table)}: ${esc(FRESHNESS_TEXT[f.level] || f.level)}</b>`
    + `<div class="tt-note">${esc(f.measure)} is ${esc(fmtDur(f.age_seconds * 1000))}, ${esc(bound)}</div>`
    + (f.cause ? `<div class="tt-note">${esc(f.cause)}</div>` : ''));
  return el;
}

export function decisionBadge(d) {
  if (!d || !d.kind) return null;
  const el = h('span', { class: 'dec dec-' + d.kind }, label(DECISION_LABEL, d.kind));
  if (d.reason) tip(el, `<b>${esc(label(DECISION_LABEL, d.kind))}</b><div class="tt-note" style="border:0;margin:2px 0 0;padding:0">${esc(d.reason)}</div>`);
  return el;
}

// categoryChip names the category of a planned change, with what it means
// as its title. A table that nothing changed has none.
export function categoryChip(category) {
  if (!category) return null;
  return h('span', { class: 'chip category category-' + category, title: CATEGORY_HELP[category] || '' }, CATEGORY_LABEL[category] || category);
}

export const causeText = (c) => h('span', { class: 'cause' }, label(CAUSE_LABEL, c));
export const layerChip = (l) => (l && l !== 'source' ? h('span', { class: 'chip layer-' + l }, l) : null);
export const kindChip = (k) => (k ? h('span', { class: 'chip kind kind-' + k }, KIND_LABEL[k] || k) : null);

export function kpi(k, v, o = {}) {
  return h('div', { class: ['kpi', o.accent && 'accent-' + o.accent], title: o.title || null },
    h('div', { class: 'k' }, k),
    h('div', { class: 'v' }, v, o.unit ? h('small', null, o.unit) : null),
    o.d != null ? h('div', { class: 'd' }, o.d) : null,
    o.spark || null);
}

export function card(title, body, o = {}) {
  return h('section', { class: ['card', o.class] },
    title != null ? h('div', { class: 'card-head' }, h('h2', null, title), o.hint ? h('span', { class: 'hint' }, o.hint) : null, o.tools ? h('div', { class: 'tools' }, o.tools) : null) : null,
    h('div', { class: ['card-body', o.flush && 'flush'] }, body));
}

// Keep the page's hash for the router. Moving to a section also moves the
// keyboard starting point so Tab takes the reader into that section.
export function sectionMenu() {
  const menu = h('nav', { class: 'section-menu', 'aria-label': 'Page sections' });
  return (sections) => {
    // Reuse the strip on live pages so a refresh keeps its scroll position.
    const entries = Object.entries(sections).filter(([, target]) => target);
    entries.forEach(([label, target], index) => {
      let button = menu.children[index];
      if (!button) {
        button = h('button', { type: 'button' });
        menu.append(button);
      }
      button.textContent = label;
      target.tabIndex = -1;
      button.onclick = () => {
        target.focus({ preventScroll: true });
        target.scrollIntoView({ block: 'start' });
      };
      target.classList.add('section-target');
      target.dataset.focus = label;
    });
    while (menu.children.length > entries.length) menu.lastChild.remove();
    return menu;
  };
}

export function tabs(list, current, onChange) {
  const strip = h('div', { class: 'tabs', role: 'tablist' });
  list.forEach((item, index) => {
    const selected = item.id === current;
    const tab = h('button', {
      class: selected && 'on', role: 'tab', 'aria-selected': String(selected), tabindex: selected ? 0 : -1,
      onclick: () => onChange(item.id),
      onkeydown: (event) => {
        // Arrows only move focus. Opening a data tab may read files.
        const next = { ArrowLeft: index - 1, ArrowRight: index + 1, Home: 0, End: list.length - 1 }[event.key];
        if (next == null) return;
        event.preventDefault();
        strip.children[(next + list.length) % list.length].focus();
      },
    }, item.label, item.count != null ? h('span', { class: 'count' }, item.count) : null);
    strip.append(tab);
    // A deep link or a live repaint can put the active tab off screen.
    // Only move the strip, keeping the page at the reader's scroll position.
    if (selected) requestAnimationFrame(() => {
      if (strip.scrollWidth <= strip.clientWidth) return;
      const bounds = tab.getBoundingClientRect();
      const frame = strip.getBoundingClientRect();
      if (bounds.left < frame.left || bounds.right > frame.right) {
        strip.scrollLeft += bounds.left - frame.left - (frame.width - bounds.width) / 2;
      }
    });
  });
  return strip;
}

// linkTabs is a tab strip whose tabs are links, for a tab that is part of
// the address: the back button and a shared link open the same tab. It
// follows the ARIA tabs pattern with manual activation: the arrow keys,
// Home and End move the focus, and Enter, Space or a click opens the tab.
// The page calls select when the address changes; the strip stays in place,
// so the focus stays on the tab.
export function linkTabs(list, current, { hrefOf, panel, label }) {
  const strip = h('div', { class: 'tabs', role: 'tablist', 'aria-label': label });
  const items = list.map((item, index) => {
    const tab = h('a', {
      role: 'tab', id: panel.id + '-' + item.id, href: hrefOf(item.id), 'aria-controls': panel.id, 'data-tab': item.id,
      onkeydown: (event) => {
        if (event.key === ' ') { event.preventDefault(); tab.click(); return; }
        const next = { ArrowLeft: index - 1, ArrowRight: index + 1, Home: 0, End: list.length - 1 }[event.key];
        if (next == null) return;
        event.preventDefault();
        items[(next + list.length) % list.length].focus();
      },
    }, item.label, h('span', { class: 'count', hidden: true }));
    return tab;
  });
  strip.append(...items);
  panel.setAttribute('role', 'tabpanel');
  function select(id) {
    for (const tab of items) {
      const on = tab.dataset.tab === id;
      tab.classList.toggle('on', on);
      tab.setAttribute('aria-selected', String(on));
      tab.tabIndex = on ? 0 : -1;
      if (on) panel.setAttribute('aria-labelledby', tab.id);
    }
  }
  // count shows a number beside a tab's name; null hides it.
  function count(id, value) {
    const badge = items.find((tab) => tab.dataset.tab === id)?.querySelector('.count');
    if (!badge) return;
    badge.hidden = value == null;
    badge.textContent = value == null ? '' : String(value);
  }
  select(current);
  return { el: strip, select, count };
}

// segmented is a row of options where exactly one is on. Each option is
// { id, label, title }: the label is a word or two, so the title says
// what picking that option shows, and each option says it for itself.
export function segmented(options, current, onChange) {
  return h('div', { class: 'seg', role: 'group' }, options.map((option) => h('button', {
    type: 'button', class: option.id === current && 'on', title: option.title,
    'aria-pressed': String(option.id === current), 'data-option': option.id,
    onclick: () => onChange(option.id),
  }, option.label)));
}

// table builds the data table: a sticky header, numbers right-aligned in
// tabular figures, and a cell that is too long for its column truncated with
// the whole value kept in its title. Options: compact, zebra, data (a grid of
// values, monospace), maxHeight, class, onRow, selected, rowClass, empty.
const TRUNCATE_OVER = 24;

export function table(cols, rows, o = {}) {
  // Opt in for dashboard summaries. Keep data grids and previews tabular.
  const grid = h('table', { class: ['tbl', o.compact && 'compact', o.zebra && 'zebra', o.data && 'data'] },
    h('thead', null, h('tr', null, cols.map((c) => h('th', { class: [c.num && 'num', c.pin && 'pin'], style: c.width ? { width: c.width } : null }, c.label)))),
    h('tbody', null, rows.map((r, i) => {
      const tr = h('tr', { class: [o.onRow && 'clickable', o.selected && o.selected(r) && 'sel', o.rowClass && o.rowClass(r)] },
        cols.map((c) => {
          const td = h('td', { class: [c.num && 'num', c.mono && 'mono', c.wide && 'wide', c.pin && 'pin'] }, c.render ? c.render(r, i) : r[c.key]);
          if (o.records) td.dataset.label = c.label;
          // a value the column cannot show in full keeps it in its title
          if (!td.title && !td.querySelector('[title]') && td.textContent.length > TRUNCATE_OVER) td.title = td.textContent;
          return td;
        }));
      if (o.onRow) {
        tr.addEventListener('click', (event) => { if (!event.target.closest('a,button')) o.onRow(r, event); });
        if (!tr.querySelector('a,button')) {
          tr.tabIndex = 0;
          tr.addEventListener('keydown', (event) => { if (event.key === 'Enter') o.onRow(r, event); });
        }
      }
      return tr;
    })));
  if (!rows.length && o.empty) return h('div', { class: ['empty-state small', o.class] }, o.empty);
  if (o.records) {
    // The narrow layout uses grid. Keep row and column semantics for
    // screen readers when CSS replaces the browser's table display.
    grid.setAttribute('role', 'table');
    for (const group of grid.children) group.setAttribute('role', 'rowgroup');
    for (const row of grid.rows) {
      row.setAttribute('role', 'row');
      for (const cell of row.cells) cell.setAttribute('role', cell.tagName === 'TH' ? 'columnheader' : 'cell');
    }
  }
  return h('div', { class: ['tbl-wrap', o.records && 'records', o.class], style: o.maxHeight ? { '--tbl-max': o.maxHeight } : null }, grid);
}

// A cell that holds no value, shown as absent rather than as the word "null".
export const nullCell = () => h('span', { class: 'cell-null', title: 'no value' }, 'null');

// A column's declared type, coloured by its family.
export const typeTag = (sqlType) => (sqlType ? h('span', { class: 'type-tag t-' + typeFamily(sqlType) }, sqlType) : h('span', { class: 'type-tag' }, '—'));

// A toolbar above a panel's body: filters on the left, actions on the right.
export const toolbar = (...parts) => h('div', { class: 'toolbar' }, parts);

// A labelled form control.
export function field(labelText, control, o = {}) {
  const id = control.id || ('field-' + Math.random().toString(36).slice(2, 9));
  control.id = id;
  return h('div', { class: 'field' },
    h('label', { for: id }, labelText), control,
    o.help ? h('div', { class: 'help' }, o.help) : null,
    o.error ? h('div', { class: 'error' }, o.error) : null);
}

// An expression input: monospace, with a sigil that says what language it is
// and a state the caller sets from whatever parsed it. onInput receives the
// text and returns null when it is good, or the complaint when it is not.
export function exprInput(o = {}) {
  const input = h(o.multiline ? 'textarea' : 'input', { class: 'expr-field', rows: o.multiline ? 2 : null,
    placeholder: o.placeholder || '', spellcheck: 'false', autocomplete: 'off' });
  input.value = o.value || '';
  const box = h('div', { class: 'expr' }, h('span', { class: 'expr-sigil' }, o.sigil || 'ƒx'), input);
  const note = h('div', { class: 'expr-note' }, o.help || '');
  const setState = (complaint) => {
    box.classList.toggle('invalid', !!complaint);
    box.classList.toggle('ok', !complaint && !!input.value);
    note.classList.toggle('invalid', !!complaint);
    note.textContent = complaint || o.help || '';
    input.setAttribute('aria-invalid', complaint ? 'true' : 'false');
  };
  if (o.onInput) input.addEventListener('input', () => setState(o.onInput(input.value)));
  setState(o.error || null);
  return { el: h('div', { class: 'field' }, o.label ? h('label', null, o.label) : null, box, note), input, setState };
}

// Two panes with a divider: a list or a tree beside what it opens. The aside
// sticks and scrolls on its own, so a long list never pushes the detail away.
export function splitPane(aside, main, o = {}) {
  return h('div', { class: ['split', o.right && 'split-right'], style: o.asideWidth ? { '--split-aside': o.asideWidth } : null },
    o.right ? h('div', { class: 'split-pane' }, main) : h('div', { class: ['split-pane', o.sticky !== false && 'sticky'] }, aside),
    h('div', { class: 'split-divider' }),
    o.right ? h('div', { class: ['split-pane', o.sticky !== false && 'sticky'] }, aside) : h('div', { class: 'split-pane' }, main));
}

// A placeholder at the size of the content on its way.
export function skeleton(kind = 'text', count = 1) {
  const widths = ['w-80', 'w-60', 'w-40', 'w-25'];
  if (kind === 'rows') return h('div', { class: 'skeleton-rows' }, Array.from({ length: count }, () => h('div', { class: 'skeleton' })));
  return h('div', null, Array.from({ length: count }, (_, i) => h('div', { class: ['skeleton', 'skeleton-' + kind, kind === 'text' && widths[i % widths.length]] })));
}

// An empty state: what is missing, why, and what to do about it.
export function emptyState(title, body, actions) {
  return h('div', { class: 'empty-state' },
    h('h3', null, title),
    body ? h('p', null, body) : null,
    actions ? h('div', { class: 'empty-actions' }, actions) : null);
}

// A mini histogram: the shape of a set of values, small enough for a cell.
export function histogram(values, o = {}) {
  const nums = (values || []).filter((v) => v != null && isFinite(v));
  if (!nums.length) return h('div', { class: 'histogram empty', title: 'no values' });
  const top = Math.max(...nums, 1);
  return h('div', { class: 'histogram', style: o.color ? { '--histogram-color': o.color } : null, title: o.title || null },
    nums.map((v, i) => h('i', { style: { height: Math.max(2, (v / top) * 100) + '%' }, title: o.label ? o.label(v, i) : String(v) })));
}

export function errorBox(title, msg) {
  return h('div', { class: 'error-box' }, h('div', null, h('b', null, title), msg ? h('pre', null, msg) : null));
}

export function pageError(e, retry) {
  const unauth = e && e.status === 401;
  if (retry && !unauth) {
    const missing = e?.status === 404;
    return h('div', { role: 'alert', class: 'card' }, emptyState(
      missing ? 'This page is unavailable' : 'Could not load this page',
      e?.message || String(e), [
        h('button', { class: 'btn primary', onclick: retry }, 'Try again'),
        h('a', { class: 'btn', href: '#/pipelines' }, 'View pipelines'),
      ]));
  }
  return h('div', { class: 'empty-state' },
    h('h3', null, unauth ? 'This server needs a token' : e && e.status === 404 ? 'Not found' : 'Could not load this page'),
    h('p', null, e && e.message ? e.message : String(e)),

    !api.FIXTURES && !unauth && !(e && e.status === 404) ? h('p', { class: 'faint' }, 'Tip: open the dashboard with ?fixtures=1 to see recorded example data.') : null);
}


// ---- typeahead -----------------------------------------------------------------------------

// typeahead hangs a list of suggestions under a text input and lets a
// person pick one with the keyboard or the pointer. It suits both kinds
// of picking the dashboard does:
//
//   - a whole value from a list (a pipeline name): suggest with
//     suggestFrom(list);
//   - a word inside a longer text (a column in an expression): suggest
//     reads the text and the caret and says which characters a pick
//     replaces.
//
// suggest(text, caret) returns { items, from, to } or null. Each item is
// { value, label, detail, note, again }: value is what is put in, label
// what is shown (value by default), detail a short second column, note
// a faint third one, and again reopens the list after the pick (a
// function name and its bracket, ready for an argument).
//
// Options: suggest, onPick(text, item) after a pick, and host, the
// element the list is drawn in (the input's parent by default; it is
// given position: relative). The input need not be on the page yet: the
// list finds its host the first time it opens. Arrows move, Enter or Tab picks, Escape
// shuts the list, Ctrl+Space opens it.
let typeaheadCount = 0;

export function typeahead(input, { suggest, onPick, host = null } = {}) {
  const listId = 'typeahead-' + (++typeaheadCount);
  const list = h('div', { class: 'typeahead-list', id: listId, role: 'listbox', hidden: true });
  function mount() {
    if (list.parentElement) return;
    const into = host || input.parentElement;
    into.classList.add('typeahead-host');
    into.append(list);
  }
  input.setAttribute('role', 'combobox');
  input.setAttribute('aria-autocomplete', 'list');
  input.setAttribute('aria-controls', listId);
  input.setAttribute('aria-expanded', 'false');

  let found = null;
  let active = 0;

  function caret() { return input.selectionStart ?? input.value.length; }

  function refresh() {
    found = suggest(input.value, caret());
    active = 0;
    render();
  }

  function close() {
    found = null;
    render();
  }

  function render() {
    clear(list);
    const items = (found && found.items) || [];
    const open = items.length > 0;
    list.hidden = !open;
    input.setAttribute('aria-expanded', String(open));
    if (!open) { input.removeAttribute('aria-activedescendant'); return; }
    mount();
    // Under the input itself, not under everything below it in the host:
    // a field can carry a note and a complaint, and a list hung beneath
    // those is nowhere near the caret it belongs to.
    const anchor = input.closest('.expr') || input;
    list.style.top = (anchor.offsetTop + anchor.offsetHeight + 2) + 'px';
    items.forEach((item, index) => {
      const optionId = listId + '-' + index;
      list.append(h('div', {
        class: 'typeahead-item' + (index === active ? ' on' : ''), id: optionId, role: 'option',
        'aria-selected': String(index === active), 'data-value': item.value, title: item.doc || null,
        onpointerdown: (event) => { event.preventDefault(); pick(index); },
      },
        h('b', null, item.label || item.value),
        h('i', null, item.detail || ''),
        item.note ? h('em', null, item.note) : null));
    });
    input.setAttribute('aria-activedescendant', listId + '-' + active);
    const shown = list.children[active];
    if (shown && shown.scrollIntoView) shown.scrollIntoView({ block: 'nearest' });
  }

  function pick(index) {
    const item = found && found.items[index];
    if (!item) return;
    const text = input.value.slice(0, found.from) + item.value + input.value.slice(found.to);
    const at = found.from + item.value.length;
    input.value = text;
    input.setSelectionRange(at, at);
    input.focus();
    close();
    if (onPick) onPick(text, item);
    if (item.again) refresh();
  }

  input.addEventListener('input', refresh);
  input.addEventListener('focus', refresh);
  input.addEventListener('blur', () => { setTimeout(close, 120); });
  input.addEventListener('keydown', (event) => {
    const count = (found && found.items.length) || 0;
    if (!count) {
      if (event.key === ' ' && event.ctrlKey) { event.preventDefault(); refresh(); }
      return;
    }
    if (event.key === 'ArrowDown') { event.preventDefault(); active = (active + 1) % count; render(); }
    else if (event.key === 'ArrowUp') { event.preventDefault(); active = (active - 1 + count) % count; render(); }
    else if (event.key === 'Enter' || event.key === 'Tab') { event.preventDefault(); pick(active); }
    else if (event.key === 'Escape') { event.preventDefault(); close(); }
  });

  return { refresh, close, isOpen: () => !list.hidden, list };
}

// suggestFrom makes a typeahead's suggest out of a fixed list, for
// picking a whole value. Each entry is a string or an item; the ones
// that start with what is typed come first, then the ones that contain it.
export function suggestFrom(entries, { max = 10 } = {}) {
  const items = entries.map((entry) => (typeof entry === 'string' ? { value: entry } : entry));
  return (text) => {
    const typed = text.trim().toLowerCase();
    const starts = items.filter((item) => item.value.toLowerCase().startsWith(typed));
    const contains = items.filter((item) => !starts.includes(item) && item.value.toLowerCase().includes(typed));
    return { items: starts.concat(contains).slice(0, max), from: 0, to: text.length };
  };
}

// ---- SQL / plan highlighting ----------------------------------------------------------

const KW = new Set('SELECT FROM WHERE GROUP BY ORDER HAVING JOIN LEFT RIGHT FULL INNER OUTER ON AS AND OR NOT NULL IS IN CREATE STREAMING TABLE MATERIALIZED VIEW STREAM CONSTRAINT EXPECT VIOLATION DROP ROW FAIL UPDATE APPLY CHANGES INTO KEYS SEQUENCE STORED SCD TYPE ALL DISTINCT UNION CAST CASE WHEN THEN ELSE END LIMIT WITH TIMESTAMP DECIMAL BIGINT STRING COUNT SUM REPLACE EXCEPT RENAME LIKE BETWEEN TRUE FALSE'.split(' '));
const isKW = (w) => KW.has(w.toUpperCase());

export function highlightSQL(src) {
  const out = [];
  const re = /(--[^\n]*)|('(?:[^']|'')*')|(\b\d+(?:\.\d+)?\b)|([A-Za-z_][A-Za-z0-9_]*)(?=\s*\()|([A-Za-z_][A-Za-z0-9_]*)|([\s\S])/g;
  let m;
  while ((m = re.exec(src))) {
    if (m[1]) out.push(`<span class="cm">${esc(m[1])}</span>`);
    else if (m[2]) out.push(`<span class="str">${esc(m[2])}</span>`);
    else if (m[3]) out.push(`<span class="num">${esc(m[3])}</span>`);
    else if (m[4]) out.push(isKW(m[4]) ? `<span class="kw">${esc(m[4])}</span>` : `<span class="fn">${esc(m[4])}</span>`);
    else if (m[5]) out.push(isKW(m[5]) ? `<span class="kw">${esc(m[5])}</span>` : esc(m[5]));
    else out.push(esc(m[6]));
  }
  return out.join('');
}

export function highlightPlan(src) {
  return String(src).split('\n').map((line) => {
    const m = line.match(/^([\s└├│─]*)([^[]+?)(\s*\[.*\])?$/);
    if (!m) return highlightSQL(line);
    return `<span class="p-tree">${esc(m[1])}</span><span class="p-op">${esc(m[2])}</span>${m[3] ? `<span class="p-br">${highlightSQL(m[3])}</span>` : ''}`;
  }).join('\n');
}

export function codeBlock(src, kind = 'sql') {
  const pre = h('pre', { class: 'code' });
  pre.innerHTML = kind === 'plan' ? highlightPlan(src || '') : highlightSQL(src || '');
  return pre;
}

// ---- operators ----------------------------------------------------------------------------

export function operatorList(ops) {
  if (!ops || !ops.length) return h('div', { class: 'muted' }, 'No operator details.');
  return h('div', { class: 'ops' }, ops.map((o) => h('div', { class: ['op', o.origin === 'skipped' && 'op-skipped'] },
    h('div', { class: 'k' }, o.kind || 'op'),
    h('div', { class: 'e' }, h('b', null, o.label || o.name || ''), o.expr || o.expression || ''),
    h('div', { class: 'm' },
      o.origin ? h('div', { class: 'op-origin' }, ORIGIN_LABEL[o.origin] || o.origin) : null,
      opRows(o),
      o.origin ? null : (o.time_ns != null || o.time_us != null) && !(o.time_ms > 0) ? h('div', null, '< 1 µs') : o.time_ms > 0 ? h('div', null, fmtDur(o.time_ms)) : null,
      o.state_bytes ? h('div', null, 'state ' + fmtBytesShort(o.state_bytes)) : null))));
}
// opRows is an operator's row counts with their unit. A plan operator with no
// run behind it (no counts, no time) shows nothing rather than "0 → 0".
function opRows(o) {
  const ran = o.time_ns != null || o.time_us != null || o.time_ms > 0 || o.rows_in > 0 || o.rows_out > 0;
  if (!ran) return null;
  if (o.origin === 'skipped') return null;
  if (!(o.rows_in > 0)) return h('div', null, o.rows_out > 0 ? plural(o.rows_out, 'row') + ' out' : '0 rows · no new input');
  return h('div', null, `${fmtNum(o.rows_in)} → ${plural(o.rows_out || 0, 'row')}`);
}
function fmtBytesShort(b) { const u = ['B', 'KB', 'MB', 'GB']; let i = 0; while (b >= 1024 && i < 3) { b /= 1024; i++; } return b.toFixed(b < 10 && i ? 1 : 0) + ' ' + u[i]; }

// ---- modal / toast -------------------------------------------------------------------------

export function confirmDialog(title, text, okLabel = 'Confirm', danger = false) {
  return new Promise((resolve) => {
    const dialog = h('dialog', { class: 'modal', 'aria-label': title },
      h('h3', null, title), h('p', null, text),
      h('div', { class: 'row' },
        h('button', { class: 'btn', onclick: () => dialog.close() }, 'Cancel'),
        h('button', { class: ['btn', 'primary', danger && 'danger'], onclick: () => dialog.close('confirm') }, okLabel)));
    dialog.addEventListener('close', () => {
      dialog.remove();
      resolve(dialog.returnValue === 'confirm');
    });
    dialog.addEventListener('click', (event) => {
      if (event.target !== dialog) return;
      const bounds = dialog.getBoundingClientRect();
      if (event.clientX < bounds.left || event.clientX > bounds.right ||
          event.clientY < bounds.top || event.clientY > bounds.bottom) dialog.close();
    });
    document.body.append(dialog);
    dialog.showModal();
  });
}

let toastBox;
export function toast(msg, err) {
  if (!toastBox) { toastBox = h('div', { class: 'toast-box', 'aria-live': 'polite' }); document.body.append(toastBox); }
  const t = h('div', { class: ['toast', err && 'err'] }, msg);
  toastBox.append(t);
  setTimeout(() => t.remove(), 4200);
}

// ---- pipeline controls -----------------------------------------------------------------------

const ICONS = {
  arrow: 'M2 8h12m-5-5 5 5-5 5', undo: 'M2 6h7a4 4 0 0 1 0 8H6M5 2 1 6l4 4',
  redo: 'M14 6H7a4 4 0 0 0 0 8h3M11 2l4 4-4 4', fit: 'M2 6V2h4m4 0h4v4m0 4v4h-4m-4 0H2v-4',
  tidy: 'M1 2h5v4H1zM10 10h5v4h-5zM6 4h2v8h2',
  compare: 'M3 2v8a3 3 0 0 0 3 3h7m-3-3 3 3-3 3M13 7V3H8m3-3L8 3l3 3',
  save: 'M2 2h9l3 3v9H2zM5 2v4h5V2M5 14V9h6v5',
  source: 'M1 4h5l2 2h7v8H1z', transform: 'M2 4h11l-2-2M14 12H3l2 2M2 8h12', sink: 'M2 2h12v12H2zM2 6h12M6 6v8',
  activity: 'M1 8h3l2-6 3.5 12L12 8h3', chart: 'M2 13V8m4 5V4m4 9V6m4 7V2', plus: 'M2 8h12M8 2v12',
  play: 'M5 3l9 5-9 5z', pause: 'M5 3v10M11 3v10', refresh: 'M13 8a5 5 0 1 1-1.5-3.6M13 2v3h-3', stop: 'M4 4h8v8H4z', resume: 'M5 3l9 5-9 5z',
};
export function icon(name) { return s('svg', { viewBox: '0 0 16 16', 'aria-hidden': 'true' }, s('path', { d: ICONS[name] })); }

export function controls(p, after) {
  const run = async (action, msg) => {
    try { await api.control(p.name, action); toast(`${p.name}: ${msg}${api.FIXTURES ? ' (fixture mode: no server)' : ''}`); api.invalidate('/api/'); after && after(); } catch (e) { toast(`${p.name}: ${e.message}`, true); }
  };
  const running = p.state === 'running' || !!p.current_update;
  const paused = p.state === 'paused' || p.paused;
  if (api.INFO.read_only) return [h('span', { class: 'badge outline', title: 'This server listens on a network address without a token, so control actions are off.' }, 'Read-only server')];
  // A control the caller's role does not allow stays in its place, off,
  // with a tooltip that says which role it needs.
  const allowed = (role) => (api.can(role, p.name) ? {} : { disabled: true, title: api.whyNot(role, p.name), 'data-needs-role': role });
  return [
    running ? h('button', { 'data-focus': 'cancel', class: 'btn danger', ...allowed('operator'), onclick: async () => { if (await confirmDialog('Cancel the running update?', `The update of ${p.name} stops between steps. Committed tables stay exactly-once correct.`, 'Cancel update', true)) run('cancel', 'cancel requested'); } }, icon('stop'), 'Cancel') : null,
    paused ? h('button', { 'data-focus': 'resume', class: 'btn', ...allowed('operator'), onclick: () => run('resume', 'resumed') }, icon('resume'), 'Resume') : h('button', { 'data-focus': 'pause', class: 'btn', ...allowed('operator'), onclick: () => run('pause', 'paused') }, icon('pause'), 'Pause'),
    h('button', { 'data-focus': 'refresh', class: 'btn', ...allowed('editor'), onclick: async () => { if (await confirmDialog('Full refresh?', `This drops every table of ${p.name}, deletes its checkpoints and recomputes everything from the sources. Downstream pipelines refresh too.`, 'Full refresh', true)) run('full-refresh', 'full refresh started'); } }, icon('refresh'), 'Full refresh'),
    h('button', { 'data-focus': 'run', class: 'btn primary', disabled: running || null, ...allowed('operator'), onclick: () => run('run', 'update requested') }, icon('play'), 'Run now'),
  ];
}

export function updateLink(pipeline, id, text) { return h('a', { href: updateHref(pipeline, id) }, text ?? `#${id}`); }
export function tableLink(pipeline, table, text) { return h('a', { href: tableHref(pipeline, table) }, text ?? table); }
// A pipeline link carries the pipeline icon, so a pipeline name never reads
// like a table name or plain text.
export function pipelineLink(pipeline, text) {
  return h('a', { class: 'level-link', href: pipelineHref(pipeline) }, levelIcon('pipeline'), text ?? pipeline);
}

// ---- levels -------------------------------------------------------------------------

// A level is the kind of object a page is about: the workspace, a pipeline,
// a table, a column, a source, an update, or a pipeline open in the editor.
// "Layer" stays the word for bronze, silver and gold. A level is shown by
// an icon and a word, never by colour alone.
const LEVEL_ICONS = {
  workspace: 'M1.5 7 8 1.5 14.5 7M3.5 5.5V9h9V5.5M2 11.5h12M2 14.5h12',
  pipeline: 'M1.5 6h4v4h-4zM10.5 1.5h4v4h-4zM10.5 10.5h4v4h-4zM5.5 8H8M10.5 3.5H8v9h2.5',
  table: 'M2 2.5h12v11H2zM2 6h12M2 9.75h12M6.5 6v7.5',
  column: 'M5.5 1.5h5v13h-5zM5.5 5h5',
  source: 'M8 1.5v7M5 5.5l3 3 3-3M1.5 9.5v4h13v-4',
  update: 'M8 1.5a6.5 6.5 0 1 0 0 13 6.5 6.5 0 0 0 0-13zM6.5 5.25v5.5L11 8z',
  editor: 'M10.5 2.5l3 3-8 8H2.5v-3zM8.5 4.5l3 3',
};
export const LEVEL_LABEL = { workspace: 'Workspace', pipeline: 'Pipeline', table: 'Table', column: 'Column', source: 'Source', update: 'Update', editor: 'Editing' };
export const LEVELS = Object.keys(LEVEL_ICONS);

export function levelIcon(level) {
  return s('svg', { class: 'level-icon', viewBox: '0 0 16 16', 'aria-hidden': 'true', 'data-level': level }, s('path', { d: LEVEL_ICONS[level] }));
}

// eyebrow names the level above a heading: "TABLE · Streaming table · in
// pipeline ingest". The level word is the part a reader scans for, so it
// comes first and in capitals; detail is any text or nodes after it.
export function eyebrow(level, detail) {
  const rest = [detail].flat(Infinity).filter((part) => part != null && part !== false && part !== '');
  return h('div', { class: 'eyebrow', 'data-level': level },
    levelIcon(level), h('b', null, LEVEL_LABEL[level]),
    rest.length ? h('span', null, ' · ', rest) : null);
}

// pageHead is the heading of every page: the eyebrow, the h1 with its chips,
// a line of facts, and the page's actions on the right.
export function pageHead({ level, detail, title, chips, sub, actions, class: extra }) {
  const facts = [sub].flat(Infinity).filter(Boolean);
  const buttons = [actions].flat(Infinity).filter(Boolean);
  return h('div', { class: ['page-head', extra], 'data-level': level },
    h('div', null,
      eyebrow(level, detail),
      h('h1', null, title, chips),
      facts.length ? h('div', { class: 'sub' }, facts) : null),
    buttons.length ? h('div', { class: 'actions' }, buttons) : null);
}

export function whenCell(t) {
  const el = h('span', { class: 'nowrap', title: fmtTime(t, true) }, fmtAgo(t));
  return el;
}

// Cost budgets
//
// A budget is a promise about resources, so the dashboard shows the
// promise and the distance left, never a number on its own. Every limit
// carries the unit its figures are written in, and cpu and memory say
// they are estimates: they are read from the whole process and shared out
// between the pipelines, so an exact-looking figure would be a lie.

// BUDGET_STATE maps a budget state onto the state classes the design
// system already has, so a budget needs no colour of its own.
const BUDGET_STATE = { ok: 'ok', warned: 'waiting', throttled: 'waiting', paused: 'paused', failed: 'failed' };
const BUDGET_STATE_TEXT = { ok: 'Within budget', warned: 'Near the limit', throttled: 'Throttled', paused: 'Paused by budget', failed: 'Stopped by budget' };
const DIMENSION_TEXT = {
  cpu: 'CPU time', memory: 'Memory', storage: 'Storage', epoch_duration: 'Epoch duration',
  rows_per_epoch: 'Rows per epoch', s3_requests: 'Object store requests', egress_bytes: 'Bytes read out',
};
const WINDOW_TEXT = { epoch: 'each epoch', hour: 'this hour', day: 'today', month: 'this month' };
const ACTION_TEXT = { warn: 'warn only', throttle: 'run slower', pause: 'pause the pipeline', fail: 'fail the update' };

// budgetValue writes a figure in the unit its limit is declared in.
export function budgetValue(value, unit) {
  if (value == null) return '—';
  if (unit === 'bytes') return fmtBytes(value);
  if (unit === 'seconds') return fmtDur(value * 1000);
  return fmtNum(value);
}

// budgetBadge is the one-word state of a pipeline's budget.
export function budgetBadge(b, o = {}) {
  if (!b) return null;
  const cls = BUDGET_STATE[b.state] || 'idle';
  return h('span', { class: 'badge st-' + cls + (o.lg ? ' lg' : ''), title: budgetTitle(b) }, BUDGET_STATE_TEXT[b.state] || b.state);
}

function budgetTitle(b) {
  if (b.held) return `Held by the ${DIMENSION_TEXT[b.held_by] || b.held_by} budget` + (b.auto_resume && b.resumes_at ? `, resuming ${fmtIn(b.resumes_at)}` : ', until someone resumes it');
  if (b.throttled) return 'Over a limit whose action is to run slower';
  const worst = worstLimit(b);
  return worst ? `${DIMENSION_TEXT[worst.dimension] || worst.dimension}: ${fmtPct(worst.ratio, 0)} of the limit ${WINDOW_TEXT[worst.window] || worst.window}` : 'Within budget';
}

// worstLimit is the limit closest to being passed.
export function worstLimit(b) {
  let worst = null;
  for (const one of b.limits || []) if (!worst || (one.ratio || 0) > (worst.ratio || 0)) worst = one;
  return worst;
}

// budgetMeter is a bar of how much of one limit has been used. It is
// clamped at the limit, with the overshoot called out in the label: a bar
// longer than its track would say nothing a number does not.
export function budgetMeter(limit) {
  const ratio = Math.max(0, limit.ratio || 0);
  const filled = Math.min(1, ratio);
  const cls = ratio >= 1 ? BUDGET_STATE[limit.state] || 'failed' : ratio >= 0.8 ? 'waiting' : 'ok';
  return h('div', { class: 'meter', title: `${budgetValue(limit.used, limit.unit)} of ${budgetValue(limit.limit, limit.unit)}` },
    h('span', { class: 'st-' + cls, style: { width: (filled * 100).toFixed(1) + '%', background: 'var(--state-color)' } }));
}

// budgetCard shows every declared limit of a pipeline, what it has used
// and what happens when it is passed.
export function budgetCard(b) {
  if (!b) return null;
  const cols = [
    {
      label: 'Limit', render: (l) => h('div', null,
        h('div', { class: 'name' }, DIMENSION_TEXT[l.dimension] || l.dimension,
          l.estimated ? h('span', { class: 'chip', title: 'cpu and memory are read from the whole process, so a per-pipeline figure is attributed, not measured' }, 'estimate') : null),
        h('div', { class: 'sub' }, `${budgetValue(l.limit, l.unit)} ${WINDOW_TEXT[l.window] || l.window} · ${ACTION_TEXT[l.action] || l.action}`)),
    },
    { label: 'Used', num: true, render: (l) => h('div', null, h('b', null, budgetValue(l.used, l.unit)), h('div', { class: 'sub' }, fmtPct(l.ratio, 0))) },
    { label: 'Against the limit', render: (l) => budgetMeter(l) },
    { label: 'State', render: (l) => h('span', { class: 'badge st-' + (BUDGET_STATE[l.state] || 'idle') }, BUDGET_STATE_TEXT[l.state] || l.state) },
    { label: 'Window resets', render: (l) => (l.window === 'epoch' ? h('span', { class: 'muted' }, 'every epoch') : whenCell(l.window_end)) },
  ];
  const note = b.held
    ? `Held by the ${DIMENSION_TEXT[b.held_by] || b.held_by} budget. ` + (b.auto_resume && b.resumes_at ? `It starts again ${fmtIn(b.resumes_at)}, when the window resets.` : 'Resume it, or raise the limit in stream.yaml.')
    : b.throttled ? 'Over a limit whose action is to run slower: the same work, spread over longer. The output does not change.' : '';
  return card('Cost budget', h('div', null,
    note ? h('div', { class: 'warn-box', style: { marginBottom: 'var(--space-4)' } }, note) : null,
    table(cols, b.limits || [], { empty: 'No limits declared.' })),
    { hint: `${plural((b.limits || []).length, 'limit')} declared`, tools: budgetBadge(b) });
}
