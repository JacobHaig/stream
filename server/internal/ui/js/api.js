// Data access: the HTTP API, or recorded fixtures when the page is opened
// with ?fixtures=1. Also the live event feed (SSE, or a simulation in
// fixture mode). Every response passes through a normalizer so small
// differences in the server's field names do not break pages.

import { setClock, toMs, now, RECOMPUTE_KINDS } from './util.js';

const params = new URLSearchParams(location.search);
export const FIXTURES = params.has('fixtures') && params.get('fixtures') !== '0';
// ?fixtures=recorded reads the responses recorded from a real server run
// (fixtures/api/recorded/...); any other value reads the hand-made examples.
const FIXTURE_ROOT = params.get('fixtures') === 'recorded' ? 'fixtures/api/recorded/' : 'fixtures/api/';
// The API token lives in sessionStorage: it ends with the tab, never in
// localStorage. A ?token= link is read once, stored, and removed from the
// address bar so it stays out of history and Referer headers.
const TOKEN_KEY = 'stream.token';
try { localStorage.removeItem(TOKEN_KEY); } catch { /* storage off */ }
if (!FIXTURES && params.has('token')) {
  setToken(params.get('token'));
  params.delete('token');
  const q = params.toString();
  history.replaceState(history.state, '', location.pathname + (q ? '?' + q : '') + location.hash);
}

export function token() { try { return sessionStorage.getItem(TOKEN_KEY) || ''; } catch { return ''; } }
export function setToken(t) { try { if (t) sessionStorage.setItem(TOKEN_KEY, t); else sessionStorage.removeItem(TOKEN_KEY); } catch { /* storage off */ } }

// onUnauthorized registers what to do when the server answers 401: the
// stored token is cleared first, so the app can ask for a new one.
let unauthorized = null;
export function onUnauthorized(fn) { unauthorized = fn; }
function denied() { setToken(''); if (unauthorized) unauthorized(); }

export class APIError extends Error {
  constructor(status, msg, path, body) { super(msg); this.status = status; this.path = path; this.body = body; }
}

// fixturePath maps an API path to the recorded file: the URL tree is mirrored
// under fixtures/, and the query string is dropped.
function fixturePath(p) {
  const clean = p.split('?')[0].replace(/^\/?api\//, '').replace(/\/$/, '');
  return FIXTURE_ROOT + clean.split('/').map(encodeURIComponent).join('/') + '.json';
}

const cache = new Map(); // path -> {request, completed}

// In fixture mode the clock is pinned to the recording's "now" before any
// page computes a relative time.
let clockP = null;
function fixtureClock() {
  if (!clockP) clockP = fetch(FIXTURE_ROOT + 'pipelines.json').then((r) => r.json()).then((d) => { if (d.now) setClock(d.now); }).catch(() => {});
  return clockP;
}

export async function get(path, { maxAge = 0, signal } = {}) {
  if (FIXTURES) await fixtureClock();
  // Only share reads that allow caching and have no independent cancellation.
  if (!maxAge || signal) return read(path, signal);
  const cached = cache.get(path);
  if (cached && (cached.completed == null || Date.now() - cached.completed < maxAge)) return cached.request;
  const entry = { request: read(path) };
  cache.set(path, entry);
  try {
    const data = await entry.request;
    // Invalidation detaches the entry, even if the response is still in flight.
    entry.completed = Date.now();
    return data;
  } catch (error) {
    if (cache.get(path) === entry) cache.delete(path);
    throw error;
  }
}

async function read(path, signal) {
  const url = FIXTURES ? fixturePath(path) : path;
  const headers = { Accept: 'application/json' };
  const tk = token();
  if (tk && !FIXTURES) headers.Authorization = 'Bearer ' + tk;
  let res;
  try {
    res = await fetch(url, { headers, signal, cache: 'no-store' });
  } catch (e) {
    throw new APIError(0, 'cannot reach the server: ' + e.message, path);
  }
  if (!res.ok) {
    let msg = res.statusText;
    try { const j = await res.json(); msg = j.error || j.message || msg; } catch { /* not JSON */ }
    if (res.status === 401 && !FIXTURES) denied();
    throw new APIError(res.status, msg, path);
  }
  const data = await res.json();
  if (FIXTURES && data && data.now) setClock(data.now);
  return data;
}

export async function post(path, body, { signal } = {}) { return send('POST', path, body, { signal }); }

// send makes a control request. A refusal that explains itself in JSON
// (such as a settings change that needs a full refresh) keeps that body
// on the error.
export async function send(method, path, body, { signal, headers: extra } = {}) {
  if (FIXTURES) {
    await new Promise((r) => setTimeout(r, 300));
    return { ok: true, fixture: true };
  }
  const headers = { 'Content-Type': 'application/json', Accept: 'application/json', ...extra };
  const tk = token();
  if (tk) headers.Authorization = 'Bearer ' + tk;
  const res = await fetch(path, { method, headers, signal, body: body ? JSON.stringify(body) : undefined });
  if (!res.ok) {
    let msg = res.statusText, json;
    try { json = await res.json(); msg = json.error || json.message || msg; } catch { /* not JSON */ }
    if (res.status === 401) denied();
    throw new APIError(res.status, msg, path, json);
  }
  try { return await res.json(); } catch { return { ok: true }; }
}

export function invalidate(prefix = '') {
  for (const k of cache.keys()) if (k.startsWith(prefix)) cache.delete(k);
}

const enc = encodeURIComponent;

// ---- normalizers ------------------------------------------------------------

const arr = (x) => (Array.isArray(x) ? x : x ? [x] : []);
const pick = (o, ...keys) => { for (const k of keys) if (o && o[k] != null) return o[k]; return undefined; };

function normDecision(d) {
  if (!d) return null;
  if (typeof d === 'string') return { kind: d, reason: '' };
  return { kind: d.kind || d.decision || d.type || 'none', reason: d.reason || d.message || '' };
}

function normBacklog(b) {
  if (b == null) return 0;
  if (typeof b === 'number') return b;
  return (b.files || 0) + (b.versions || 0) + (b.total || 0);
}

const OPEN_STATES = new Set(['running', 'queued', 'waiting', 'pending', 'recomputing']);

export function normUpdate(u) {
  if (!u) return null;
  const started = toMs(pick(u, 'started', 'start_time', 'started_at'));
  const ended = toMs(pick(u, 'ended', 'end_time', 'ended_at', 'finished'));
  const exp = u.expectations && !Array.isArray(u.expectations) ? u.expectations : null;
  const flows = u.flows ? u.flows.map(normFlow) : undefined;
  // the update summary lists the tables whose schema changed; with flows we
  // can say what changed
  let sc = arr(u.schema_changes).map((c) => (typeof c === 'string' ? c : (c.changes || []).join('; ')));
  if (flows && sc.length && !sc.some((c) => c.includes(':'))) {
    const det = flows.flatMap((f) => f.schema_changes.map((c) => `${f.table}: ${c}`));
    if (det.length) sc = det;
  }
  return {
    ...u,
    id: String(pick(u, 'id', 'update_id') ?? ''),
    started, ended,
    // an open update has no duration yet; a waiting update that ended has one
    duration_ms: OPEN_STATES.has(u.state) && !ended ? null : pick(u, 'duration_ms') ?? (started && ended ? ended - started : null),
    spans: Array.isArray(u.spans) ? u.spans.map((sp) => ({ ...sp, duration_ms: usMs(sp.duration_ms, sp.duration_us, sp.duration_ns) })) : u.spans,
    rows_added: pick(u, 'rows_added', 'added') ?? 0,
    rows_removed: pick(u, 'rows_removed', 'removed') ?? 0,
    rows_read: pick(u, 'rows_read', 'read') ?? 0,
    exp_passed: exp ? exp.passed : u.exp_passed ?? 0,
    exp_failed: exp ? exp.failed : u.exp_failed ?? 0,
    // a full refresh counts as a recompute even when the engine does not list
    // its tables in recomputed (it is not a recompute by difference)
    recomputed: [...new Set([...arr(u.recomputed), ...(flows || []).filter((f) => RECOMPUTE_KINDS.has(f.decision?.kind)).map((f) => f.table)])],
    full_refresh: !!u.full_refresh || u.cause === 'full_refresh' || (flows || []).some((f) => f.decision?.kind === 'full_refresh'),
    schema_changes: sc,
    flows,
  };
}

// A flow's schema changes are strings, or {epoch, initial, changes, schema}.
function normSchemaChanges(list) {
  return arr(list).flatMap((c) => (typeof c === 'string' ? [c] : c && !c.initial ? arr(c.changes) : []));
}

// usMs returns a duration in ms from the finest field the server sends:
// nanoseconds, then microseconds, then ms. Most operator times are under 1 µs.
const usMs = (ms, us, ns) => (ns != null && Number.isFinite(+ns) ? +ns / 1e6 : us != null && Number.isFinite(+us) ? +us / 1000 : ms);

export function normFlow(f) {
  return {
    ...f,
    table: pick(f, 'table', 'name', 'flow'),
    state: f.state || 'completed',
    start_ms: pick(f, 'start_ms', 'offset_ms') ?? 0,
    duration_ms: OPEN_STATES.has(f.state) || f.state === 'skipped' ? null : f.duration_ms ?? null,
    decision: normDecision(f.decision),
    schema_changes: normSchemaChanges(f.schema_changes),
    expectations: arr(f.expectations),
    stages: arr(f.stages).map((sg) => ({ ...sg, duration_ms: usMs(sg.duration_ms, sg.duration_us, sg.duration_ns) })),
    operators: arr(f.operators).map((o) => ({ ...o, time_ms: usMs(o.time_ms, o.time_us, o.time_ns) })),
  };
}

export function normPipelineSummary(p) {
  return {
    ...p,
    state: p.paused ? 'paused' : p.state || 'idle',
    backlog: normBacklog(p.backlog),
    last_update: normUpdate(p.last_update),
    current_update: normUpdate(p.current_update),
    history: arr(p.history).map(normUpdate),
    upstreams: arr(p.upstreams),
  };
}

function normGraph(g) {
  g = g || {};
  return {
    nodes: arr(g.nodes).map((n) => ({ ...n, id: String(n.id ?? n.name), name: n.name || n.id, decision: normDecision(n.decision) })),
    edges: arr(g.edges).map((e) => ({ ...e, from: String(e.from ?? e.source), to: String(e.to ?? e.target) })),
  };
}

// ---- endpoints ---------------------------------------------------------------

export async function pipelines() {
  const d = await get('/api/pipelines', { maxAge: 1500 });
  const list = Array.isArray(d) ? d : d.pipelines || [];
  return { pipelines: list.map(normPipelineSummary), links: arr(d.links) };
}

export async function pipeline(name) {
  const d = await get(`/api/pipelines/${enc(name)}`, { maxAge: 1500 });
  const sources = arr(d.sources);
  const graph = normGraph(d.graph);
  // graph source nodes carry no backlog or error; take them from the sources
  const byName = new Map(sources.map((s) => [s.name, s]));
  graph.nodes = graph.nodes.map((n) => {
    const s = n.kind === 'source' ? byName.get(String(n.id).replace(/^source:/, '')) || byName.get(n.name) : null;
    if (!s) return n;
    return { ...n, backlog: n.backlog ?? s.backlog, backlog_unit: n.backlog_unit ?? s.backlog_unit, backlog_bytes: n.backlog_bytes ?? s.backlog_bytes, error: n.error ?? s.error, status: s.error ? 'failed' : n.status };
  });
  return { ...normPipelineSummary(d), graph, sources };
}

export async function updates(name, { before, limit = 50 } = {}) {
  const q = new URLSearchParams({ limit });
  if (before) q.set('before', before);
  const d = await get(`/api/pipelines/${enc(name)}/updates?${q}`, { maxAge: 1500 });
  const list = Array.isArray(d) ? d : d.updates || [];
  return { updates: list.map(normUpdate), before: d.before || null };
}

export async function update(name, id) {
  const d = await get(`/api/pipelines/${enc(name)}/updates/${enc(id)}`, { maxAge: 1000 });
  return normUpdate(d);
}

// tableStats returns a table's current stats (rows, bytes, files, versions).
export async function tableStats(p, t) {
  const d = await get(`/api/tables/${enc(p)}/${enc(t)}`, { maxAge: 5000 });
  return d.stats || {};
}

export async function table(p, t) {
  const d = await get(`/api/tables/${enc(p)}/${enc(t)}`, { maxAge: 1500 });
  const hist = arr(d.history).slice().sort((a, b) => toMs(a.time) - toMs(b.time));
  // expectation results per update: given, or taken from the flow history
  let expHist = arr(d.expectation_history);
  if (!expHist.length) expHist = hist.filter((x) => arr(x.expectations).length).map((x) => ({ update_id: x.update_id, time: x.time, results: x.expectations }));
  let exps = arr(d.expectations);
  if (!exps.length) {
    const seen = new Map();
    for (const u of expHist) for (const r of u.results) if (!seen.has(r.name)) seen.set(r.name, { name: r.name, policy: r.policy, expr: r.expr, rule: r.rule });
    exps = [...seen.values()];
  }
  // versions: newest first. rows is the live row count after each version;
  // the server gives each version's own bytes and files (it also sends
  // files_removed), so the totals after each version are rebuilt from stats.
  let versions = arr(d.versions).slice().sort((a, b) => b.version - a.version);
  const st = d.stats || {};
  if (versions.some((v) => 'files_removed' in v)) {
    let bytes = st.bytes ?? 0, files = st.files ?? 0;
    versions = versions.map((v) => {
      const out = { ...v, bytes, files, bytes_written: v.bytes };
      bytes -= v.bytes || 0;
      files -= (v.files || 0) - (v.files_removed || 0);
      return out;
    });
  }
  // the update that added each column, from the schema history
  const sh = arr(d.schema_history);
  const schema = arr(d.schema).map((c) => {
    if (c.added_in) return c;
    const word = new RegExp(`(^|[^A-Za-z0-9_])${c.name.replace(/[^A-Za-z0-9_]/g, '\\$&')}([^A-Za-z0-9_]|$)`);
    const hit = sh.find((x) => !arr(x.changes).some((ch) => ch.startsWith('initial')) && arr(x.changes).some((ch) => /add/i.test(ch) && word.test(ch)));
    return hit ? { ...c, added_in: hit.update_id } : c;
  });
  return { ...d, schema, versions, expectations: exps, expectation_history: expHist, schema_history: sh.slice().sort((a, b) => toMs(b.time) - toMs(a.time)), decisions: arr(d.decisions).map((x) => ({ ...x, ...normDecision(x) })) };
}

// A table's tags: versions pinned by name, which clean-up keeps. version 0
// (or none) tags the latest version.
export const tags = (p, t) => get(`/api/tables/${enc(p)}/${enc(t)}/tags`);
export const createTag = (p, t, { name, version = 0, note = '' }) => post(`/api/tables/${enc(p)}/${enc(t)}/tags`, { name, version, note });
export const deleteTag = (p, t, name) => send('DELETE', `/api/tables/${enc(p)}/${enc(t)}/tags/${enc(name)}`);

// diffVersions compares two versions of a table by key. With no key the
// server uses the table's own key, or the whole row.
export function diffVersions(p, t, { from, to, key = [], sample } = {}) {
  const query = new URLSearchParams({ from: String(from) });
  if (to) query.set('to', String(to));
  if (key.length) query.set('key', key.join(','));
  if (sample) query.set('sample', String(sample));
  return get(`/api/tables/${enc(p)}/${enc(t)}/diff?${query}`);
}

export async function preview(p, t, limit = 100) {
  return get(`/api/tables/${enc(p)}/${enc(t)}/preview?limit=${limit}`);
}

// ---- lineage ---------------------------------------------------------------
// Column lineage of one table: its columns with their direct inputs, and
// for one column the trace back to the sources and the columns it feeds.

export const lineageTable = (p, t) => get(`/api/lineage/${enc(p)}/${enc(t)}`, { maxAge: 5000 });
export const lineageTrace = (p, t, column) => get(`/api/lineage/${enc(p)}/${enc(t)}/trace?column=${enc(column)}`, { maxAge: 5000 });
export const lineageImpact = (p, t, column) => get(`/api/lineage/${enc(p)}/${enc(t)}/impact?column=${enc(column)}`, { maxAge: 5000 });

// ---- catalog ---------------------------------------------------------------
// catalog.schema.table over the lake. Every field is optional on the wire, so
// each normalizer fills a shape the pages can read without guarding.

const normCatStats = (st) => ({ rows: null, bytes: 0, files: 0, versions: 0, last_commit: null, ...(st || {}) });

function normCatTable(t) {
  t = t || {};
  return {
    ...t,
    catalog: t.catalog || '', schema: t.schema || '', name: t.name || '',
    type: t.type || 'table', format: t.format || '', location: t.location || '',
    pipeline: t.pipeline || '', comment: t.comment || '',
    columns: arr(t.columns), properties: t.properties || {},
    upstream: arr(t.upstream), downstream: arr(t.downstream),
    stats: normCatStats(t.stats),
  };
}

function normCatSchema(s) {
  s = s || {};
  return { ...s, catalog: s.catalog || '', name: s.name || '', comment: s.comment || '', pipeline: s.pipeline || '', tables: arr(s.tables).map(normCatTable) };
}

function normCatalogView(c) {
  c = c || {};
  const schemas = arr(c.schemas).map(normCatSchema);
  return { ...c, name: c.name || '', comment: c.comment || '', schemas, tables: c.tables ?? schemas.reduce((n, s) => n + s.tables.length, 0) };
}

// catalogTree is every catalog with its schemas and tables.
export async function catalogTree() {
  const d = await get('/api/catalog', { maxAge: 2000 });
  return { lake: d.lake || '', error: d.error || '', catalogs: arr(d.catalogs).map(normCatalogView) };
}

export async function catalogSchema(c, s) {
  return normCatSchema(await get(`/api/catalog/${enc(c)}/${enc(s)}`, { maxAge: 2000 }));
}

// catalogTable is one table in full: columns, schema history, versions, stats.
// Both histories come back newest first.
export async function catalogTable(c, s, t) {
  const d = await get(`/api/catalog/${enc(c)}/${enc(s)}/${enc(t)}`, { maxAge: 1500 });
  const byVersion = (a, b) => (b.version || 0) - (a.version || 0);
  return {
    ...normCatTable(d),
    schema_history: arr(d.schema_history).map((x) => ({ ...x, changes: arr(x.changes), columns: arr(x.columns) })).sort(byVersion),
    versions: arr(d.versions).slice().sort(byVersion),
  };
}

// catalogPreview reads a sample of the rows. The server takes 1 to 1000.
export async function catalogPreview(c, s, t, limit = 100) {
  const n = Math.min(1000, Math.max(1, Math.round(Number(limit) || 100)));
  const d = await get(`/api/catalog/${enc(c)}/${enc(s)}/${enc(t)}/preview?limit=${n}`);
  return { ...d, columns: arr(d.columns), rows: arr(d.rows) };
}

// Workloads: the dedicated endpoint, or derived from the pipeline list when
// the server does not offer one. since and before (times) bound when the
// finished updates in recent ended; limit caps how many come back.
export async function workloads({ since, before, limit } = {}) {
  const query = new URLSearchParams();
  if (since != null) query.set('since', new Date(toMs(since)).toISOString());
  if (before != null) query.set('before', typeof before === 'string' ? before : new Date(toMs(before)).toISOString());
  if (limit) query.set('limit', limit);
  try {
    return await get('/api/workloads' + (query.size ? '?' + query : ''), { maxAge: 1000 });
  } catch (e) {
    if (e.status !== 404) throw e;
    const { pipelines: ps } = await pipelines();
    return {
      running: ps.filter((p) => p.current_update).map((p) => ({ pipeline: p.name, update: p.current_update, flows: [] })),
      queued: ps.filter((p) => p.state === 'queued').map((p) => ({ pipeline: p.name, reason: p.queued?.reason || '' })),
      waiting: ps.filter((p) => p.state === 'waiting').map((p) => ({ pipeline: p.name, reason: p.waiting || '' })),
      scheduled: ps.filter((p) => p.next_check).map((p) => ({ pipeline: p.name, trigger: p.trigger, next_check: p.next_check })),
      recent: ps.map((p) => p.last_update).filter(Boolean),
      recent_more: false,
    };
  }
}

export async function metrics(sinceMs) {
  const q = sinceMs ? `?since=${new Date(sinceMs).toISOString()}` : '';
  // The moving start time gives every chart refresh a different URL.
  return get('/api/metrics' + q);
}

export async function eventLog({ pipeline: p, limit = 300 } = {}) {
  const q = new URLSearchParams({ limit });
  if (p) q.set('pipeline', p);
  const d = await get('/api/log?' + q, { maxAge: 1000 });
  const list = (Array.isArray(d) ? d : d.events || []).slice();
  return list.sort((a, b) => (b.seq != null && a.seq != null ? b.seq - a.seq : toMs(b.time) - toMs(a.time)));
}

export const control = (name, action) => post(`/api/pipelines/${enc(name)}/${action}`);

// checks lists a pipeline's check runs, newest first; runChecks measures
// its gates again over the stored tables (one table when given).
export const checks = (name, limit = 20) => get(`/api/pipelines/${enc(name)}/checks?limit=${limit}`, { maxAge: 1500 });
export const runChecks = (name, tableName) => post(`/api/pipelines/${enc(name)}/checks/run${tableName ? '?table=' + enc(tableName) : ''}`);

// ---- pipeline settings ----------------------------------------------------------

export const settings = (name) => get(`/api/pipelines/${enc(name)}/settings`);
const settingsQuery = ({ dryRun, fullRefresh, reason } = {}) => {
  const q = new URLSearchParams();
  if (dryRun) q.set('dry_run', 'true');
  if (fullRefresh) q.set('full_refresh', 'true');
  if (reason) q.set('reason', reason);
  const text = q.toString();
  return text ? '?' + text : '';
};
// The version of the settings that a page read goes back in If-Match, so
// that the server refuses (412) a change made over a newer one.
const ifMatch = (version) => (version ? { 'If-Match': JSON.stringify(version) } : {});
// saveSettings replaces the pipeline's saved settings with overrides.
export const saveSettings = (name, overrides, options = {}) => send('PUT', `/api/pipelines/${enc(name)}/settings${settingsQuery(options)}`, overrides, { headers: ifMatch(options.version) });
export const resetSettings = (name, { version, reason } = {}) => send('DELETE', `/api/pipelines/${enc(name)}/settings${settingsQuery({ reason })}`, null, { headers: ifMatch(version) });
// The settings history: every saved version, newest first, with who saved
// it, when and why; the field-level changes between two versions (0 is
// stream.yaml alone); and a rollback, which saves an old version again
// through the same checks as a save (dry run, full refresh, If-Match).
// Drift: where the saved settings differ from stream.yaml for the server's
// target, and the stream.yaml keys that promote them into the file.
export const settingsPatch = (name) => get(`/api/pipelines/${enc(name)}/settings/patch`);
export const settingsDrift = () => get('/api/settings/drift', { maxAge: 5000 });
export const settingsHistory = (name) => get(`/api/pipelines/${enc(name)}/settings/history`);
export const settingsDiff = (name, from, to) => get(`/api/pipelines/${enc(name)}/settings/diff?from=${enc(from)}&to=${enc(to)}`);
export const rollbackSettings = (name, version, options = {}) => send('POST', `/api/pipelines/${enc(name)}/settings/rollback${settingsQuery({ dryRun: options.dryRun, fullRefresh: options.fullRefresh })}`,
  { version, reason: options.reason || undefined }, { headers: ifMatch(options.version) });
// identities lists the service identities that pipelines run as: the
// secrets and storage each allows, by name, never a secret's value.
export const identities = () => get('/api/identities', { maxAge: 5000 }).then((reply) => reply.identities || []);
// runWith runs one update with settings of its own (parameters, compute...).
export const runWith = (name, body, options) => post(`/api/pipelines/${enc(name)}/run${settingsQuery(options)}`, body);

// Server facts (name, version, read_only, caller); empty when the server
// has none.
export let INFO = {};

// ---- roles -----------------------------------------------------------------
// Each token has a role, and each role can do what the ones before it can
// (server/API.md, "Roles"). INFO.caller says who the token is: its name,
// its role and, when the role applies to some pipelines only, those
// pipelines; on the others the caller is a viewer. The server checks every
// request; the dashboard only turns off what would be refused.
export const ROLES = ['viewer', 'operator', 'editor', 'admin'];

// roleOn is the caller's role on a pipeline. With no pipeline it is the
// token's role, as the server checks a route that names none.
export function roleOn(pipeline) {
  const caller = INFO.caller || {};
  if (INFO.read_only) return 'viewer';
  if (!caller.role) return 'admin'; // fixtures, or a server before roles: it decides
  const scoped = (caller.pipelines || []).length > 0;
  return scoped && pipeline !== undefined && !caller.pipelines.includes(pipeline) ? 'viewer' : caller.role;
}

// can reports whether the caller may do what needs role, on a pipeline
// when one is given.
export function can(role, pipeline) { return ROLES.indexOf(roleOn(pipeline)) >= ROLES.indexOf(role); }

// whyNot says why the caller may not do what needs role: the text of the
// tooltip of a control that is off.
export function whyNot(role, pipeline) {
  if (INFO.read_only) return 'This server listens on a network address without a token, so control actions are off.';
  const caller = INFO.caller || {};
  const have = roleOn(pipeline);
  let text = `Needs the ${role} role${pipeline ? ' on ' + pipeline : ''}. Your token, ${caller.name}, has the ${have} role`;
  if (have !== caller.role) text += ` here: its ${caller.role} role applies only to ${(caller.pipelines || []).join(', ')}`;
  return text + '.';
}
// info loads /api/info. A 401 is thrown so the app can ask for a token;
// any other failure gives empty info and the pages report their own errors.
export async function info() {
  try { INFO = await get('/api/info'); } catch (e) { if (e.status === 401) throw e; INFO = {}; }
  return INFO;
}

// ---- live feed -----------------------------------------------------------------

const listeners = new Set();
let status = 'connecting';
const statusListeners = new Set();

export function onLive(fn) { listeners.add(fn); return () => listeners.delete(fn); }
export function onStatus(fn) { statusListeners.add(fn); fn(status); return () => statusListeners.delete(fn); }
function setStatus(s) { status = s; for (const f of statusListeners) f(s); }
function dispatch(ev) {
  if (ev.type !== 'metrics') invalidate('/api/');
  for (const f of listeners) { try { f(ev); } catch (e) { console.error(e); } }
}

const SSE_TYPES = ['pipeline', 'update', 'event', 'metrics', 'reset'];

// The token is sent as ?token= only here: EventSource cannot set headers.
let liveES = null, liveOn = false;
export function stopLive() { liveOn = false; if (liveES) { liveES.close(); liveES = null; } setStatus('off'); }
export function startLive() {
  if (FIXTURES) return simulate();
  if (liveES) liveES.close();
  liveOn = true;
  let es, retry = 1000, reconnecting = false;
  const connect = () => {
    if (!liveOn) return;
    setStatus('connecting');
    const tk = token();
    es = liveES = new EventSource('/api/events' + (tk ? '?token=' + enc(tk) : ''));
    es.onopen = () => {
      if (reconnecting) dispatch({ type: 'reconnected' }); // also after replacing a closed stream
      reconnecting = false;
      retry = 1000; setStatus('live');
    };
    es.onerror = () => {
      reconnecting = true;
      setStatus('down');
      // EventSource retries by itself and sends Last-Event-ID, so the server
      // replays what was missed. Only a closed stream needs a new one.
      if (es.readyState === EventSource.CLOSED && liveOn && es === liveES) { setTimeout(connect, retry); retry = Math.min(retry * 2, 15000); }
    };
    const handle = (type) => (m) => {
      let data = null;
      try { data = JSON.parse(m.data); } catch { data = m.data; }
      if (type === 'reset') { dispatch({ type: 'reconnected' }); return; }
      dispatch({ type: type === 'message' && data && data.type ? data.type : type, data });
    };
    es.onmessage = handle('message');
    for (const t of SSE_TYPES) es.addEventListener(t, handle(t));
  };
  connect();
}

// In fixture mode, emit a metrics point every 2 s and a pipeline heartbeat,
// so live widgets can be checked without a server.
function simulate() {
  setStatus('live');
  let k = 0;
  setInterval(() => {
    k++;
    const burst = k % 4 === 0;
    dispatch({
      type: 'metrics',
      data: {
        t: new Date(now()).toISOString(), sim: true,
        cpu_pct: Math.round((8 + (burst ? 30 : 0) + Math.random() * 12) * 10) / 10,
        heap_bytes: Math.round(160e6 + Math.random() * 60e6), rss_bytes: Math.round(290e6 + Math.random() * 40e6),
        goroutines: Math.round(60 + Math.random() * 20), gc_pause_ns: Math.round((80 + Math.random() * 300) * 1000),
        rows_per_sec: burst ? Math.round(3000 + Math.random() * 5000) : Math.round(Math.random() * 300),
      },
    });
  }, 2000);
}
