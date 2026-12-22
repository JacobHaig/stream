// #/ — the Overview: the jobs of the workspace and where they are. What
// runs, what waits, what failed, what is late, what comes next and how the
// last hour went. It draws no pipeline graph and no table of pipelines:
// every name on it is a link one level down.

import { h, fill, fmtNum, fmtDur, fmtAgo, fmtIn, fmtBytes, fmtInt, fmtTime, toMs, triggerText, stateClass, stateColor, now, sum, plural, pipelineHref } from '../util.js';
import * as api from '../api.js';
import { progress } from '../charts.js';
import { pageHead, card, table, stateBadge, causeText, pipelineLink, updateLink, tableLink, worstFreshness, freshnessBadge, budgetBadge, budgetValue, emptyState, icon } from '../components.js';
import { healthGroups } from '../health.js';
import { liveReloader, repaint } from './live.js';

const RECENT_SHOWN = 8;
const COMING_SHOWN = 6;
// HOUR_LIMIT is the most finished updates "Last hour" reads.
const HOUR_LIMIT = 1000;

export async function mount(ctx) {
  ctx.setCrumbs([{ label: 'Overview' }]);
  const el = h('div', { class: 'overview' });
  let clocks = [];
  function clock(read) {
    const text = h('span', null, read());
    clocks.push(() => { text.textContent = read(); });
    return text;
  }

  async function load() {
    const [info, list, work, hour, compute, drift] = await Promise.all([
      api.info(), api.pipelines(), api.workloads(), api.workloads({ since: now() - 3600e3, limit: HOUR_LIMIT }), api.get('/api/compute').catch(() => null),
      api.settingsDrift().catch(() => null)]);
    repaint(el, () => paint(info, list.pipelines, work, hour, compute, drift));
  }

  function paint(info, pipelines, work, hour, compute, drift) {
    clocks = [];
    const tables = sum(pipelines, (pipeline) => (typeof pipeline.tables === 'number' ? pipeline.tables : (pipeline.tables || []).length));
    const started = toMs(info.started_at);
    const head = pageHead({
      level: 'workspace', detail: info.name, title: 'Overview',
      sub: [info.target ? h('span', { class: 'target-name', title: 'The target of stream.yaml this server runs' }, 'target ', h('b', null, info.target)) : null,
        h('span', null, plural(pipelines.length, 'pipeline')), h('span', null, plural(tables, 'table')),
        driftCount(drift),
        started ? h('span', null, 'up ', clock(() => fmtDur(now() - started))) : null],
      actions: [h('a', { class: 'btn', href: '#/pipelines' }, 'Pipelines'), h('a', { class: 'btn', href: '#/updates' }, 'Updates')],
    });
    if (!pipelines.length) {
      fill(el, head, card(null, emptyState('No pipelines registered',
        'Open the editor to create a pipeline or check which project this server is serving.',
        h('a', { class: 'btn primary', href: '#/editor' }, icon('arrow'), 'Open editor'))));
      return;
    }
    const active = work.running?.length || work.queued?.length || work.waiting?.length;
    fill(el, head, healthTiles(pipelines),
      h('div', { class: 'grid overview-grid' },
        h('div', { class: 'stack' }, attention(pipelines, drift), active ? activity(work) : null, recentUpdates(work), lastHour(pipelines, hour)),
        h('div', { class: 'stack' }, active ? null : activity(work), comingUp(work), pools(compute))));
  }

  // healthTiles is one tile per health group. A tile opens the Pipelines
  // page filtered to that group.
  function healthTiles(pipelines) {
    return h('nav', { class: 'kpis health-tiles', 'aria-label': 'Pipelines by health' },
      healthGroups(pipelines).map((group) => {
        const count = group.pipelines.length;
        const names = group.pipelines.slice(0, 3).map((pipeline) => pipeline.name).join(', ') + (count > 3 ? ` and ${count - 3} more` : '');
        return h('a', {
          class: ['kpi', 'health-tile', !count && 'health-empty', count && group.tone && 'accent-' + group.tone],
          href: '#/pipelines?state=' + group.id, 'data-health': group.id, title: group.title || null,
          'aria-label': `${group.label}: ${plural(count, 'pipeline')}${names ? ', ' + names : ''}`,
        }, h('div', { class: 'k' }, group.label), h('div', { class: 'v' }, String(count)),
        names ? h('div', { class: 'd' }, names) : null);
      }));
  }

  // attention lists what a person must act on, the worst first: failed
  // pipelines, late tables, budgets that hold a pipeline, and a last update
  // that failed on a pipeline that is not failed now, and sources that
  // cannot be read.
  function attention(pipelines, drift) {
    const items = [];
    const drifting = new Map(((drift && drift.pipelines) || []).filter((entry) => entry.drift).map((entry) => [entry.pipeline, entry]));
    for (const pipeline of pipelines) {
      const saved = drifting.get(pipeline.name);
      if (saved) {
        const count = saved.changed.length;
        items.push({ rank: 4, pipeline, badge: h('span', { class: 'badge st-paused' }, h('span', { class: 'dot' }), 'Drift'),
          text: [h('a', { href: pipelineHref(pipeline.name, 'settings') }, count ? plural(count, 'saved setting') : 'saved settings'),
            `${count === 1 ? ' differs' : ' differ'} from stream.yaml${saved.applied ? '' : ' and ' + (count === 1 ? 'does' : 'do') + ' not apply'}`],
          detail: saved.error || saved.changed.map((change) => change.setting).join(', ') });
      }
      const last = pipeline.last_update;
      if (pipeline.state === 'failed') {
        items.push({ rank: 0, pipeline, badge: stateBadge('failed'),
          text: [last ? ['update ', updateLink(pipeline.name, last.id), ' failed ', whenAgo(last.ended || last.started)] : 'failed'],
          detail: pipeline.error || last?.error });
      }
      for (const fresh of pipeline.freshness || []) {
        if (fresh.level === 'ok') continue;
        const allowed = fresh.level === 'breach' ? fresh.error_after_seconds : fresh.warn_after_seconds || fresh.error_after_seconds;
        items.push({ rank: fresh.level === 'breach' ? 1 : 3, pipeline, badge: freshnessBadge(fresh),
          text: ['table ', tableLink(pipeline.name, fresh.table), ` is ${fmtDur(fresh.age_seconds * 1000)} behind`, allowed ? `, ${fmtDur(allowed * 1000)} allowed` : ''],
          detail: fresh.cause });
      }
      if (pipeline.budget?.held) {
        const limit = (pipeline.budget.limits || []).find((entry) => entry.dimension === pipeline.budget.held_by);
        items.push({ rank: 2, pipeline, badge: budgetBadge(pipeline.budget),
          text: [limit ? `held by its budget: ${limit.dimension} ${budgetValue(limit.used, limit.unit)} of ${budgetValue(limit.limit, limit.unit)}` : 'held by its budget',
            pipeline.budget.resumes_at ? `, resumes ${fmtIn(pipeline.budget.resumes_at)}` : ''] });
      }
      if (pipeline.state !== 'failed' && last?.state === 'failed') {
        items.push({ rank: 2, pipeline, badge: stateBadge('failed'),
          text: ['last update ', updateLink(pipeline.name, last.id), ' failed ', whenAgo(last.ended || last.started)], detail: last.error || pipeline.error });
      }
      if (pipeline.source_errors) {
        items.push({ rank: 2, pipeline, badge: h('span', { class: 'badge st-failed' }, h('span', { class: 'dot' }), 'Source error'),
          text: [h('a', { href: pipelineHref(pipeline.name, 'sources') }, plural(pipeline.source_errors, 'source')), ' cannot be read'] });
      }
    }
    items.sort((first, second) => first.rank - second.rank);
    if (!items.length) return h('div', { class: 'ov-clear' },
      h('b', null, 'Nothing needs attention.'), ' No failures, late tables or holds.');
    const body = h('ul', { class: 'attention-list' }, items.map((item) => h('li', { class: 'attention-item' },
        h('div', { class: 'attention-top' }, item.badge, h('span', { class: 'name' }, pipelineLink(item.pipeline.name)), h('span', null, item.text),
          h('a', { class: 'btn sm attention-open', href: pipelineHref(item.pipeline.name), 'aria-label': 'Open pipeline ' + item.pipeline.name }, 'Open')),
        item.detail ? h('div', { class: 'sub attention-detail', title: item.detail }, item.detail) : null)));
    return card('Needs attention', body, { flush: true, hint: plural(items.length, 'item') });
  }

  // driftCount is the number of pipelines whose saved settings differ from
  // stream.yaml, linked to where they are listed.
  function driftCount(drift) {
    if (!drift || !drift.drifted) return null;
    const first = drift.pipelines.find((entry) => entry.drift);
    const title = 'Saved settings that differ from stream.yaml: commit them to the file, then reset them. Needs attention lists them.';
    // One pipeline links to its settings; more are listed in Needs attention.
    if (drift.drifted === 1 && first) {
      return h('a', { class: 'drift-count', href: pipelineHref(first.pipeline, 'settings'), title }, '1 pipeline with drift');
    }
    return h('span', { class: 'drift-count', title }, plural(drift.drifted, 'pipeline'), ' with drift');
  }

  // activity is what runs now, with progress, and what waits to run.
  function activity(work) {
    const running = work.running || [], queued = work.queued || [], waiting = work.waiting || [];
    const runs = running.map((entry) => {
      const update = api.normUpdate(entry.update);
      const total = update.flows_total || (entry.flows || []).length;
      const fraction = update.progress != null ? Math.min(1, update.progress) : total ? (update.flows_done || 0) / total : null;
      return h('div', { class: 'ov-run' },
        h('div', { class: 'ov-run-top' }, h('span', { class: 'name' }, pipelineLink(entry.pipeline)), updateLink(entry.pipeline, update.id),
          causeText(update.cause), h('span', { class: 'grow' }),
          h('span', { class: 'muted' }, `${update.flows_done ?? 0}/${plural(total, 'flow')}`),
          h('b', { class: 'live-dur' }, update.started ? clock(() => fmtDur(now() - update.started)) : 'starting')),
        progress(fraction));
    });
    const waits = (list, word) => list.map((entry) => h('li', null, h('span', { class: 'name' }, pipelineLink(entry.pipeline)),
      h('span', { class: 'muted' }, entry.reason || word), entry.since ? h('span', { class: 'muted' }, ' · ', clock(() => fmtAgo(entry.since))) : null));
    const body = h('div', { class: 'ov-activity' },
      runs,
      queued.length ? [h('div', { class: 'section-title' }, 'Queued'), h('ul', { class: 'ov-waits' }, waits(queued, 'queued'))] : null,
      waiting.length ? [h('div', { class: 'section-title' }, 'Waiting for input'), h('ul', { class: 'ov-waits' }, waits(waiting, 'waiting'))] : null);
    const busy = running.length || queued.length || waiting.length;
    return card('Running and queued', busy ? body : null, { flush: true,
      hint: busy ? `${running.length} running · ${queued.length} queued · ${waiting.length} waiting` : 'No active or waiting updates',
      tools: h('a', { href: '#/updates' }, 'Updates') });
  }

  function comingUp(work) {
    const next = (work.scheduled || []).slice().sort((first, second) => toMs(first.next_check) - toMs(second.next_check)).slice(0, COMING_SHOWN);
    return card('Coming up', table([
      { label: 'Pipeline', render: (entry) => h('span', { class: 'name' }, pipelineLink(entry.pipeline)) },
      { label: 'Trigger', render: (entry) => triggerText(entry.trigger) },
      { label: 'Next check', num: true, render: (entry) => h('b', null, clock(() => fmtIn(entry.next_check))) },
    ], next, { compact: true, empty: 'No checks are scheduled.' }), { flush: true });
  }

  function recentUpdates(work) {
    const recent = (work.recent || []).map(api.normUpdate).slice(0, RECENT_SHOWN);
    return card('Recent updates', table([
      { label: 'Update', render: (update) => h('span', { class: 'row' }, h('span', { class: 'name' }, pipelineLink(update.pipeline)), updateLink(update.pipeline, update.id)) },
      { label: 'State', render: (update) => stateBadge(update.state) },
      { label: 'Cause', render: (update) => causeText(update.cause) },
      { label: 'Duration', num: true, render: (update) => fmtDur(update.duration_ms) },
      { label: 'Started', num: true, render: (update) => clock(() => fmtAgo(update.started)) },
    ], recent, { records: true, compact: true, empty: 'No finished updates yet.' }), { flush: true, hint: 'newest first',
      tools: h('a', { href: '#/updates' }, 'All updates →') });
  }

  // lastHour sums the updates that finished in the last hour, read with
  // since from the server, so a pipeline that runs often counts in full.
  function lastHour(pipelines, hour) {
    const hourAgo = now() - 3600e3;
    const updates = (hour.recent || []).map(api.normUpdate)
      .filter((update) => update.ended >= hourAgo).sort((first, second) => first.ended - second.ended);
    const finished = updates.filter((update) => update.state === 'completed' || update.state === 'failed');
    const failedCount = finished.filter((update) => update.state === 'failed').length;
    const rows = sum(updates, (update) => update.rows ?? (update.rows_added + update.rows_removed));
    const backlog = sum(pipelines, (pipeline) => pipeline.backlog);
    const capped = !!hour.recent_more;
    const strip = h('div', { class: 'outcome-strip', role: 'img', 'aria-label': `Outcomes of ${plural(updates.length, 'update')}, oldest first: ${finished.length - failedCount} completed, ${failedCount} failed` },
      updates.slice(-60).map((update) => h('i', { class: 'st-' + stateClass(update.state), style: { background: stateColor(update.state) }, title: `${update.pipeline} #${update.id} · ${update.state}` })));
    return card('Last hour', h('div', { class: 'stack' },
      h('dl', { class: 'ov-facts' },
        fact('Updates', fmtInt(updates.length)),
        fact('Completed', finished.length ? Math.round((finished.length - failedCount) / finished.length * 100) + '%' : '—'),
        fact('Failed', fmtInt(failedCount), failedCount ? 'text-error' : null),
        fact('Rows changed', fmtNum(rows)),
        fact('Source backlog', fmtNum(backlog))),
      updates.length ? h('div', null, strip, h('div', { class: 'sub' }, 'outcomes, oldest to newest')) : h('div', { class: 'muted' }, 'No updates finished in the last hour.')),
    { hint: capped ? `the last ${fmtInt(HOUR_LIMIT)} updates of the hour` : null });
  }

  function pools(compute) {
    if (!compute) return card('Compute', h('div', { class: 'muted' }, 'Compute facts are not available.'));
    const list = compute.pools || [];
    const facts = h('div', { class: 'sub ov-process' }, `heap ${fmtBytes(compute.heap_bytes)} · ${fmtInt(compute.goroutines)} goroutines · ${fmtInt(compute.logical_cpus)} CPUs`);
    return card('Compute pools', h('div', null,
      list.length ? table([
        { label: 'Pool', render: (pool) => h('span', { class: 'name' }, pool.name) },
        { label: 'Running', num: true, render: (pool) => `${pool.running} of ${pool.max_concurrent_updates || 'no limit'}` },
        { label: 'Pipelines', render: (pool) => (pool.pipelines.length
          ? pool.pipelines.flatMap((name, index) => [index ? ', ' : '', pipelineLink(name)]) : h('span', { class: 'muted' }, 'none')) },
      ], list, { compact: true, records: true }) : h('div', { class: 'empty-state small' }, 'No compute pools are declared.'),
      facts), { flush: true, tools: h('a', { href: '#/compute' }, 'Compute →') });
  }

  function whenAgo(time) { return h('span', { title: fmtTime(time, true) }, clock(() => fmtAgo(time))); }

  await load();
  const live = liveReloader(load, { host: el, tick: 5000 });
  const ticker = setInterval(() => { if (!document.hidden) clocks.forEach((tick) => tick()); }, 1000);
  return { el, onLive: live.onLive, destroy: () => { live.destroy(); clearInterval(ticker); } };
}

function fact(name, value, extra) {
  return h('div', null, h('dt', null, name), h('dd', { class: extra }, value));
}
