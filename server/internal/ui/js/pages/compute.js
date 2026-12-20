// #/compute — one snapshot of the machine running this server.
import { h, fmtBytes, fmtDur, fmtInt, fmtTime, toMs, pipelineHref } from '../util.js';
import * as api from '../api.js';
import { card, kpi, table, eyebrow } from '../components.js';
import { liveReloader } from './live.js';

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Compute' }]);
  const sampled = h('span');
  const snapshot = h('div');
  const refresh = h('button', { class: 'btn', type: 'button', onclick: () => live.now() }, 'Refresh');
  const el = h('div', { class: 'compute' },
    h('div', { class: 'page-head' },
      h('div', null, eyebrow('workspace', 'the machine this server runs on'), h('h1', null, 'Compute'),
        h('div', { class: 'sub' }, sampled, api.FIXTURES ? null : 'Updates every 5 seconds')),
      h('div', { class: 'actions' }, h('a', { class: 'btn', href: '#/metrics' }, 'View metrics'), api.FIXTURES ? null : refresh)),
    snapshot);

  async function load() {
    const [data, info] = await Promise.all([api.get('/api/compute'), api.get('/api/info')]);
    sampled.textContent = (api.FIXTURES ? 'Example from ' : 'Sampled at ') + fmtTime(data.now, api.FIXTURES);
    snapshot.replaceChildren(...overview(data, info));
  }

  await load();
  const live = liveReloader(load, {
    host: snapshot, tick: api.FIXTURES ? 0 : 5000,
    filter: event => event.type === 'reconnected',
  });
  return { el, onLive: live.onLive, destroy: live.destroy };
}

function overview(data, info) {
  const started = toMs(info.started_at);
  const sampled = toMs(data.now);
  const uptime = started && sampled >= started ? fmtDur(sampled - started) : '—';
  const platform = { darwin: 'macOS', linux: 'Linux', windows: 'Windows' }[data.os] || data.os;
  const target = bytes => bytes === undefined ? 'Not set' : fmtBytes(bytes);

  return [
    h('div', { class: 'kpis' },
      kpi('Logical CPUs', fmtInt(data.logical_cpus), { d: 'Available to the process' }),
      kpi('Go parallelism', fmtInt(data.gomaxprocs), { d: 'GOMAXPROCS' }),
      kpi('Go heap', fmtBytes(data.heap_bytes), { d: 'Allocated objects' }),
      kpi('Goroutines', fmtInt(data.goroutines), { d: 'Across the process' })),
    h('div', { class: 'grid g2' },
      details('Server', [
        ['Name', info.name],
        ['Operating system', platform],
        ['Architecture', data.arch],
        ['Go version', info.go_version],
        ['Uptime', uptime],
      ]),
      details('Memory and garbage collection', [
        ['Mapped by Go', fmtBytes(data.mapped_bytes)],
        ['Garbage collections', fmtInt(data.gc_cycles)],
        ['Go soft limit (GOMEMLIMIT)', target(data.memory_limit_bytes)],
        ['Engine memory target', target(data.engine_limit_bytes)],
      ], 'The engine shares its memory target across pipelines. Both targets can be exceeded.')),
    data.pools ? pools(data.pools) : null,
    data.maintenance?.length ? maintenance(data.maintenance) : null,
  ];
}

function details(title, rows, note) {
  return card(title, [
    h('dl', null, rows.map(([label, value]) =>
      h('div', null, h('dt', null, label), h('dd', null, value || '—')))),
    note && h('p', null, note),
  ], { class: 'fill' });
}

// pools lists the compute pools of stream.yaml and the pipelines in each.
function pools(list) {
  const cols = [
    { label: 'Pool', render: (pool) => h('div', null, h('div', { class: 'name' }, pool.name), pool.description ? h('div', { class: 'sub' }, pool.description) : null,
      pool.maintenance ? h('div', { class: 'sub text-warning' }, `in maintenance until ${fmtTime(pool.maintenance.until, true)}`) : null) },
    { label: 'Parallelism', num: true, render: (pool) => pool.parallelism || h('span', { class: 'muted' }, 'engine default') },
    { label: 'Memory per source', num: true, render: (pool) => pool.memory_bound || h('span', { class: 'muted' }, 'automatic') },
    { label: 'Running', num: true, render: (pool) => `${pool.running} / ${pool.max_concurrent_updates || 'no limit'}` },
    { label: 'Queued', num: true, render: (pool) => (pool.queued ? String(pool.queued) : h('span', { class: 'muted' }, '0')) },
    { label: 'Pipelines', render: (pool) => pool.pipelines.length
      ? pool.pipelines.flatMap((name, index) => [index ? ', ' : '', h('a', { href: pipelineHref(name, 'settings') }, name)])
      : h('span', { class: 'muted' }, 'none') },
  ];
  return card('Compute pools', table(cols, list, { records: true, empty: 'No pools.' }), { flush: true,
    hint: 'declared under compute: in stream.yaml; a pipeline picks its pool in its settings' });
}

// maintenance lists the maintenance windows of stream.yaml and where each
// stands.
function maintenance(list) {
  const cols = [
    { label: 'Holds', render: (win) => h('div', null, h('div', { class: 'name' }, win.pool ? 'pool ' + win.pool : 'pipeline ' + win.pipeline),
      win.reason ? h('div', { class: 'sub' }, win.reason) : null) },
    { label: 'Opens', render: (win) => h('div', null, h('code', null, win.cron), win.timezone ? h('div', { class: 'sub' }, win.timezone) : null) },
    { label: 'For', num: true, render: (win) => fmtDur(win.duration_seconds * 1000) },
    { label: 'Now', render: (win) => (win.open
      ? h('b', { class: 'text-warning' }, `open until ${fmtTime(win.until, true)}`)
      : h('span', { class: 'muted' }, win.next ? `next opens ${fmtTime(win.next, true)}` : 'never opens again')) },
  ];
  return card('Maintenance windows', table(cols, list, { records: true }), { flush: true,
    hint: 'declared under maintenance: in stream.yaml; while one is open, the pipelines it holds start no update by themselves' });
}
