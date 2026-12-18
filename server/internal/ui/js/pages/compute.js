// #/compute — one snapshot of the machine running this server.
import { h, fmtBytes, fmtDur, fmtInt, fmtTime, toMs } from '../util.js';
import * as api from '../api.js';
import { card, kpi } from '../components.js';
import { liveReloader } from './live.js';

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Compute' }]);
  const sampled = h('span');
  const snapshot = h('div');
  const refresh = h('button', { class: 'btn', type: 'button', onclick: () => live.now() }, 'Refresh');
  const el = h('div', { class: 'compute' },
    h('div', { class: 'page-head' },
      h('div', null, h('h1', null, 'Compute'),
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
  ];
}

function details(title, rows, note) {
  return card(title, [
    h('dl', null, rows.map(([label, value]) =>
      h('div', null, h('dt', null, label), h('dd', null, value || '—')))),
    note && h('p', null, note),
  ], { class: 'fill' });
}
