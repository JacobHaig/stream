// Small helpers shared by every page: DOM building, formatting, time.

const SVGNS = 'http://www.w3.org/2000/svg';

// h builds an HTML element. attrs: class, style (string or object), on* handlers,
// dataset via data-*, everything else as attribute. Children: nodes, strings,
// numbers, arrays, null/false (skipped).
export function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  applyAttrs(el, attrs);
  append(el, children);
  return el;
}

// s builds an SVG element.
export function s(tag, attrs, ...children) {
  const el = document.createElementNS(SVGNS, tag);
  applyAttrs(el, attrs);
  append(el, children);
  return el;
}

function applyAttrs(el, attrs) {
  if (!attrs) return;
  for (const [k, v] of Object.entries(attrs)) {
    if (v == null || v === false) continue;
    if (k === 'class') el.setAttribute('class', Array.isArray(v) ? v.filter(Boolean).join(' ') : v);
    // a custom property needs setProperty; assigning it as a field is a no-op
    else if (k === 'style' && typeof v === 'object') for (const [prop, val] of Object.entries(v)) { if (prop.startsWith('--')) el.style.setProperty(prop, val); else el.style[prop] = val; }
    else if (k.startsWith('on') && typeof v === 'function') el.addEventListener(k.slice(2), v);
    else if (k === 'html') el.innerHTML = v;
    else el.setAttribute(k, v === true ? '' : v);
  }
}

function append(el, children) {
  for (const c of children.flat(Infinity)) {
    if (c == null || c === false) continue;
    el.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
}

export function clear(el) { while (el.firstChild) el.firstChild.remove(); return el; }

// fill replaces an element's children; null and false children are skipped.
export function fill(el, ...children) { clear(el); append(el, children); return el; }

// ---- time ------------------------------------------------------------------

// In fixture mode the clock is pinned to the fixtures' "now" and then moves
// forward in real time, so relative times read sensibly.
let clockOffset = 0, clockSet = false;
export function setClock(isoNow) {
  const t = Date.parse(isoNow);
  if (!clockSet && !Number.isNaN(t)) { clockOffset = t - Date.now(); clockSet = true; }
}
export const now = () => Date.now() + clockOffset;

export function toMs(t) {
  if (t == null || t === '') return null;
  if (typeof t === 'number') return t < 1e12 ? t * 1000 : t; // seconds or ms
  const v = Date.parse(t);
  return Number.isNaN(v) ? null : v;
}

export function fmtDur(ms, opts = {}) {
  if (ms == null || Number.isNaN(ms)) return '—';
  if (ms <= 0) return '0 ms';
  if (ms < 0.001) return opts.coarse ? '<1 ms' : `${Math.max(1, Math.round(ms * 1e6))} ns`;
  if (ms < 1) return opts.coarse ? '<1 ms' : `${Math.max(1, Math.round(ms * 1000))} µs`;
  if (ms < 10) return `${Number(ms.toFixed(1))} ms`;
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const sec = ms / 1000;
  if (sec < 60) return `${sec < 10 ? sec.toFixed(2) : sec.toFixed(1)} s`;
  const m = Math.floor(sec / 60), r = Math.round(sec % 60);
  if (m < 60) return `${m}m ${String(r).padStart(2, '0')}s`;
  const hh = Math.floor(m / 60);
  if (hh < 48) return `${hh}h ${String(m % 60).padStart(2, '0')}m`;
  return `${Math.floor(hh / 24)}d ${hh % 24}h`;
}

export function fmtAgo(t) {
  const ms = toMs(t);
  if (ms == null) return '—';
  const d = now() - ms;
  if (d < -1000) return 'in ' + fmtShortDur(-d);
  if (d < 5000) return 'just now';
  return fmtShortDur(d) + ' ago';
}

export function fmtIn(t) {
  const ms = toMs(t);
  if (ms == null) return '—';
  const d = ms - now();
  if (d <= 0) return 'due now';
  return 'in ' + fmtShortDur(d);
}

export function fmtShortDur(d) {
  const sec = Math.round(d / 1000);
  if (sec < 60) return `${sec}s`;
  const m = Math.floor(sec / 60);
  if (m < 60) return `${m}m${sec % 60 && m < 10 ? ' ' + (sec % 60) + 's' : ''}`;
  const hh = Math.floor(m / 60);
  if (hh < 24) return `${hh}h${m % 60 ? ' ' + (m % 60) + 'm' : ''}`;
  return `${Math.floor(hh / 24)}d`;
}

// Reuse the locale and time zone lookup across table cells and chart ticks.
const hours = { hour: '2-digit', minute: '2-digit', hour12: false };
const minutes = new Intl.DateTimeFormat(undefined, hours);
const seconds = new Intl.DateTimeFormat(undefined, { ...hours, second: '2-digit' });
const day = new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric' });

export function fmtTime(t, withDate) {
  const stamp = toMs(t);
  if (stamp == null) return '—';
  const time = seconds.format(stamp);
  return withDate ? day.format(stamp) + ' ' + time : time;
}

export function fmtClock(stamp, spanMs) {
  if (spanMs > 2 * 86400000) return day.format(stamp);
  return (spanMs < 5 * 60000 ? seconds : minutes).format(stamp);
}

// ---- numbers ---------------------------------------------------------------

export function fmtNum(n, digits = 1) {
  if (n == null || Number.isNaN(n)) return '—';
  const a = Math.abs(n);
  if (a < 1000) return Number.isInteger(n) ? String(n) : n.toFixed(a < 10 ? 2 : 1);
  const units = [['T', 1e12], ['B', 1e9], ['M', 1e6], ['k', 1e3]];
  for (const [u, v] of units) if (a >= v) return (n / v).toFixed(a / v < 10 ? digits : 0).replace(/\.0+$/, '') + u;
  return String(n);
}

export const fmtInt = (n) => (n == null ? '—' : Math.round(n).toLocaleString('en-US'));

export function fmtBytes(b) {
  if (b == null || Number.isNaN(b)) return '—';
  const u = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0, v = b;
  while (Math.abs(v) >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return (i === 0 ? v : v.toFixed(v < 10 ? 1 : 0)) + ' ' + u[i];
}

export const fmtPct = (x, d = 1) => (x == null || Number.isNaN(x) ? '—' : (x * 100).toFixed(d).replace(/\.0$/, '') + '%');

export function plural(n, word, pl) { return `${fmtInt(n)} ${n === 1 ? word : pl || word + 's'}`; }

// ---- vocabulary ------------------------------------------------------------

export const KIND_LABEL = {
  source: 'Source', streaming_table: 'Streaming table', materialized_view: 'Materialized view',
  view: 'View', sink: 'Sink', external: 'External table', table: 'Table', auto_cdc: 'AUTO CDC table',
  auto_cdc_history: 'AUTO CDC history',
};
export const KIND_SHORT = { source: 'SRC', streaming_table: 'ST', materialized_view: 'MV', view: 'VIEW', sink: 'SINK', external: 'EXT', table: 'TBL', auto_cdc: 'CDC', auto_cdc_history: 'SCD2' };

export const DECISION_LABEL = {
  new: 'New', new_data: 'New data', unchanged: 'No-op', none: 'No-op', schema_grew: 'Schema grew', grow: 'Schema grew',
  recompute: 'Recompute', full_refresh: 'Full refresh', breaking: 'Breaking change', new_data_only: 'New data only',
  waiting: 'Waiting', skipped: 'Skipped', keep: 'Kept',
};

// CATEGORY_LABEL names the category of a planned change (ADR-0035).
export const CATEGORY_LABEL = {
  directly_breaking: 'Directly breaking', directly_non_breaking: 'Directly non-breaking',
  indirectly_breaking: 'Indirectly breaking', indirectly_non_breaking: 'Indirectly non-breaking',
};

// CATEGORY_HELP says what a category means, in plain words.
export const CATEGORY_HELP = {
  directly_breaking: 'The table’s own definition changed, and its rows can change.',
  directly_non_breaking: 'The table’s own definition changed, but only by new columns or checks. Its rows stay.',
  indirectly_breaking: 'A table or source above it changed, and its rows can change.',
  indirectly_non_breaking: 'A table or source above it changed, but not the rows it reads. It is kept unless the reason says otherwise.',
};

export const CAUSE_LABEL = {
  schedule: 'Scheduled', new_data: 'New data', manual: 'Manual', schema_change: 'Schema change',
  upstream: 'Upstream commit', upstream_refresh: 'Upstream refresh', full_refresh: 'Full refresh', recompute: 'Recompute', continuous: 'Continuous', once: 'Run once', startup: 'Startup', run: 'Run now',
};

export const label = (map, k) => map[k] || (k ? String(k).replace(/_/g, ' ').replace(/^\w/, (c) => c.toUpperCase()) : '—');

export function triggerText(tr) {
  if (!tr) return '—';
  if (typeof tr === 'string') return tr;
  switch (tr.kind || tr.type) {
    case 'every': return `Every ${tr.every || tr.interval}`;
    case 'on_arrival': return `On arrival (checks every ${tr.every}, settles ${tr.settle})`;
    case 'cron': return `Cron ${tr.cron || tr.expr}${tr.timezone ? ' (' + tr.timezone + ')' : ''}`;
    case 'continuous': return 'Continuous';
    case 'manual': return 'Manual';
    case 'once': return 'Once';
    default: return tr.kind || JSON.stringify(tr);
  }
}

// state → semantic color class
export function stateClass(st) {
  switch (st) {
    case 'running': case 'starting': case 'planning': return 'running';
    case 'recomputing': return 'recomputing';
    case 'completed': case 'succeeded': case 'ok': case 'idle_ok': return 'ok';
    case 'failed': case 'error': return 'failed';
    case 'queued': case 'pending': return 'queued';
    case 'waiting': return 'waiting';
    case 'canceled': case 'cancelled': case 'stopped': case 'interrupted': return 'canceled';
    case 'paused': return 'paused';
    case 'skipped': return 'skipped';
    default: return 'idle';
  }
}

// The design system's mark colour for a state: what a bar, a stroke or a
// sparkline drawn for that state is filled with. Text takes the -fg token
// instead, through the .badge and .dot classes.
const STATE_COLORS = {
  ok: 'var(--status-ok-solid)',
  running: 'var(--status-running-solid)',
  recomputing: 'var(--status-recompute-solid)',
  failed: 'var(--status-error-solid)',
  queued: 'var(--status-waiting-solid)',
  waiting: 'var(--status-warning-solid)',
};
export const stateColor = (st) => STATE_COLORS[stateClass(st)] || 'var(--status-blocked-solid)';

// A SQL type name → the design system's data-type family, so the same kind of
// value is the same colour everywhere a type or a cell is shown.
export function typeFamily(sqlType) {
  const name = String(sqlType || '').toUpperCase();
  if (/BOOL/.test(name)) return 'bool';
  if (/TIMESTAMP|DATE|TIME|INTERVAL/.test(name)) return 'time';
  if (/INT|DECIMAL|NUMERIC|FLOAT|DOUBLE|REAL|LONG|SHORT|BYTE(?!S)/.test(name)) return 'number';
  if (/BINARY|BYTES|BLOB/.test(name)) return 'binary';
  if (/STRUCT|ARRAY|MAP|JSON|ROW|LIST/.test(name)) return 'complex';
  if (/CHAR|STRING|TEXT|UUID/.test(name)) return 'string';
  return 'null';
}

export function debounce(fn, ms) {
  let t;
  return (...a) => { clearTimeout(t); t = setTimeout(() => fn(...a), ms); };
}

export const esc = (str) => String(str ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

export function sum(a, f = (x) => x) { let t = 0; for (const x of a) t += f(x) || 0; return t; }

// ORIGIN_LABEL says where an operator's rows came from when only part of a
// pipeline was recomputed; an operator that ran normally has no origin.
export const ORIGIN_LABEL = { stored_table_rows: 'read from stored table', skipped: 'did not run (table kept)' };

// OPEN holds the update states that have no outcome yet.
export const OPEN = new Set(['running', 'queued', 'waiting', 'pending', 'recomputing']);

// countUnit is "1 file", "3 files", "0 versions" for a count and a plural
// unit from the server ("files", "versions"); no unit gives the bare count.
export function countUnit(n, unit) {
  if (!unit) return fmtNum(n);
  return `${fmtNum(n)} ${n === 1 && unit.endsWith('s') ? unit.slice(0, -1) : unit}`;
}

// RECOMPUTE_KINDS are the decisions that rebuild a table rather than apply
// new data: a recompute by difference, and a full refresh.
export const RECOMPUTE_KINDS = new Set(['recompute', 'full_refresh']);
export const isRecompute = (d) => !!d && RECOMPUTE_KINDS.has(typeof d === 'string' ? d : d.kind);

// ---- addresses --------------------------------------------------------------------

// The address of each level. Every page below a pipeline has the pipeline in
// its path, so the address says the level: #/pipelines/{p} is a pipeline,
// #/pipelines/{p}/tables/{t} a table, #/pipelines/{p}/updates/{id} an update.
// PIPELINE_TABS are the tabs of the pipeline page; the first is its default
// and has no part of its own.
export const PIPELINE_TABS = ['graph', 'updates', 'tables', 'sources', 'backfills', 'settings', 'definition'];
const part = (text) => encodeURIComponent(String(text));
export function pipelineHref(pipeline, tab) {
  return '#/pipelines/' + part(pipeline) + (tab && tab !== PIPELINE_TABS[0] ? '/' + tab : '');
}
// tableHref takes the table page's query, such as { tab: 'schema', column: 'amount' }.
export function tableHref(pipeline, table, query) {
  const search = new URLSearchParams(Object.entries(query || {}).filter(([, value]) => value != null && value !== '')).toString();
  return pipelineHref(pipeline) + '/tables/' + part(table) + (search ? '?' + search : '');
}
export function updateHref(pipeline, id) { return pipelineHref(pipeline) + '/updates/' + part(id); }
