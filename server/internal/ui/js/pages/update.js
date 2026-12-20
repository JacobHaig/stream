// #/pipelines/PIPELINE/updates/ID — one update: graph, Gantt timeline of flows and
// stages, and per-flow details (decision, schema changes, expectations,
// operators with their expressions, SQL and the explained plan).

import { h, fill, fmtNum, fmtDur, fmtBytes, fmtTime, fmtAgo, esc, now, clear, sum, stateClass, KIND_LABEL, ORIGIN_LABEL, plural, isRecompute, triggerText, pipelineHref, tableHref, updateHref } from '../util.js';
import * as api from '../api.js';
import { meter } from '../charts.js';
import { renderDAG, nodeTipHTML, framePipelines } from '../dag.js';
import { gantt, buildTrace, traceGantt } from '../gantt.js';
import { segmented, kpi, card, eyebrow, sectionMenu, table, stateBadge, causeText, decisionBadge, errorBox, pipelineLink, tableLink, codeBlock, operatorList, tabs, layerChip, kindChip, confirmDialog, toast } from '../components.js';
import { liveReloader, repaint } from './live.js';
import { gatesTable, updateGates, checksBadge, checksText, failureView } from '../checks.js';

export async function mount(ctx) {
  const id = ctx.args.id;
  const name = ctx.args.pipeline;
  ctx.setCrumbs([{ label: 'Pipelines', href: '#/pipelines' }, { label: name, href: pipelineHref(name), level: 'pipeline' }, { label: `Update #${id}`, level: 'update' }]);
  const el = h('div', { class: 'detail-page' });
  const jumps = sectionMenu();
  const expanded = new Set((ctx.query.get('flow') || '').split(',').filter(Boolean));
  const flowTab = new Map(); // flow -> tab id
  let lastSig = '', dagBox = null, currentUpdate;
  const timelineHost = h('div');
  let view = ctx.query.get('view') === 'flows' ? 'flows' : 'trace'; // trace: span tree; flows: flows with details
  const collapsed = new Set();

  async function load() {
    const [u, p, ups] = await Promise.all([api.update(name, id), api.pipeline(name).catch(() => null), api.updates(name, { limit: 200 }).catch(() => ({ updates: [] }))]);
    flowTimes(u);
    currentUpdate = u;
    repaint(el, () => paint(u, p, ups.updates));
  }

  function showTimeline(update, nextView, flow) {
    view = nextView;
    const query = new URLSearchParams(ctx.query);
    query.set('view', view);
    if (expanded.size) query.set('flow', [...expanded].join(','));
    else query.delete('flow');
    ctx.setQuery(query);
    paintTimeline(update);
    const target = flow
      ? timelineHost.querySelector(`[data-flow="${CSS.escape(flow)}"]`)
      : timelineHost.querySelector('.seg .on');
    target?.focus({ preventScroll: true });
    return target;
  }

  function openFlow(update, flow) {
    expanded.add(flow);
    const row = showTimeline(update, 'flows', flow);
    row?.scrollIntoView({ block: 'start', inline: 'nearest' });
  }

  function flowDetail(u, f) {
    const tab = flowTab.get(f.table) || 'overview';
    const setTab = next => {
      flowTab.set(f.table, next);
      repaint(timelineHost, () => paintTimeline(u));
    };
    const box = h('div');
    const strip = tabs([
      { id: 'overview', label: 'Overview' },
      { id: 'operators', label: 'Operators', count: f.operators.length },
      { id: 'plan', label: 'Explain' },
      { id: 'sql', label: 'Definition' },
    ], tab, setTab);
    [...strip.children].forEach((button, index) => { button.dataset.focus = f.table + '/' + index; });
    box.append(strip);
    if (tab === 'overview') {
      const exps = f.expectations;
      box.append(h('div', { class: 'flow-detail' },
        h('div', null,
          h('h4', null, 'Result'),
          h('dl', { class: 'kv' },
            h('dt', null, 'Table'), h('dd', null, tableLink(name, f.table), ' ', kindChip(f.kind), ' ', layerChip(f.layer)),
            h('dt', null, 'State'), h('dd', null, stateBadge(f.state)),
            h('dt', null, 'Decision'), h('dd', null, decisionBadge(f.decision) || '—', f.decision?.reason ? h('div', { class: 'muted', style: { marginTop: '4px' } }, f.decision.reason) : null),
            h('dt', null, 'Rows read'), h('dd', null, fmtNum(f.rows_read)),
            h('dt', null, 'Rows written'), h('dd', null, h('span', { style: { color: 'var(--status-ok-fg)' } }, '+' + fmtNum(f.rows_added)), '  ', h('span', { style: { color: 'var(--status-error-fg)' } }, '−' + fmtNum(f.rows_removed))),
            h('dt', null, 'Bytes written'), h('dd', null, f.bytes ? fmtBytes(f.bytes) : '—'),
            h('dt', null, 'Duration'), h('dd', { title: overheadTitle(f) }, flowDurLabel(f, true)),
            f.stages.length ? [h('dt', null, 'Stages'), h('dd', null, f.stages.map((s) => `${s.name} ${s.duration_ms == null ? '…' : fmtDur(s.duration_ms)}`).join(' · '))] : null),
          f.error ? h('div', { style: { marginTop: '12px' } }, errorBox('Error', f.error)) : null),
        h('div', null,
          h('h4', null, 'Schema changes'),
          f.schema_changes.length ? h('ul', { style: { margin: '0 0 14px', paddingLeft: '18px' } }, f.schema_changes.map((c) => h('li', { class: 'schema-change' }, c))) : h('p', { class: 'muted', style: { margin: '0 0 14px' } }, 'None'),
          h('h4', null, 'Expectations'),
          exps.length ? table([
            { label: 'Expectation', render: (e) => h('div', null, h('div', { class: 'name' }, e.name), e.rule || e.expr ? h('div', { class: 'sub mono' }, e.rule || e.expr) : null) },
            { label: 'Policy', render: (e) => h('span', { class: 'chip' }, e.policy || 'warn') },
            { label: 'Passed', num: true, render: (e) => fmtNum(e.passed) },
            { label: 'Failed', num: true, render: (e) => (e.failed ? h('b', { style: { color: 'var(--status-error-fg)' } }, fmtNum(e.failed)) : '0') },
            { label: '', render: (e) => h('div', { style: { width: '80px' } }, meter([{ value: e.passed, color: 'var(--status-ok-fg)', name: 'passed' }, { value: e.failed, color: 'var(--status-error-fg)', name: 'failed' }])) },
          ], exps, { records: true, compact: true }) : h('p', { class: 'muted', style: { margin: 0 } }, 'This table has no expectations.'),
          f.gates?.length ? [h('h4', { style: { marginTop: '14px' } }, 'Gates'), gatesTable(f.gates)] : null)));
    } else if (tab === 'operators') box.append(operatorList(f.operators));
    else if (tab === 'plan') box.append(f.plan ? codeBlock(f.plan, 'plan') : h('p', { class: 'muted' }, 'No plan recorded.'));
    else box.append(f.sql ? codeBlock(f.sql) : h('p', { class: 'muted' }, 'No definition recorded.'));
    return box;
  }

  function paintTimeline(u) {
    const running = u.state === 'running';
    const ends = u.flows.map((f) => (f.duration_ms != null ? f.start_ms + f.duration_ms : f.start_ms));
    const spanEnds = (u.spans || []).map((sp) => (sp.start_ms || 0) + (sp.duration_ms || 0));
    const total = running ? Math.max(now() - u.started, ...ends, ...spanEnds) : Math.max(u.duration_ms || 0, ...ends, ...spanEnds, 1);
    const setView = (next) => showTimeline(u, next);
    const bar = h('div', { class: 'toolbar timeline-controls' },
      segmented([
        { id: 'trace', label: 'Span tree', title: 'The update as a tree: each epoch with its stages, each flow with its operators' },
        { id: 'flows', label: 'Flows and details', title: 'One row per flow with its stages; click a row for its details' },
      ], view, setView),
      h('span', { class: 'muted', style: { fontSize: '12px' } }, view === 'trace' ? 'Expand a span to see stages and operators.' : 'Expand a flow for details. Duration excludes shared planning and checkpoint time.'));
    if (view === 'trace') {
      const ops = u.flows.filter((f) => f.state !== 'skipped').flatMap((f) => f.operators || []).filter((o) => !o.origin);
      // updates recorded before the engine timed operators have none
      const untimed = ops.length && !ops.some((o) => o.time_ns != null || o.time_us != null || o.time_ms > 0) && !(u.spans || []).some((sp) => sp.kind === 'operator' && (sp.duration_ns != null || sp.duration_us != null || sp.duration_ms > 0));
      fill(timelineHost, bar,
        untimed ? h('div', { class: 'timing-note' }, h('b', null, 'No operator timing in this update.'), 'Operators show as ◇ markers with the rows they output. Updates from before the engine timed operators have none.') : null,
        traceGantt(buildTrace(u), { total, collapsed, onToggle: (k) => { if (collapsed.has(k)) collapsed.delete(k); else collapsed.add(k); repaint(timelineHost, () => paintTimeline(u)); } }));
      return;
    }
    const g = gantt({
      total, expanded,
      onToggle: (flow) => {
        if (expanded.has(flow)) expanded.delete(flow);
        else expanded.add(flow);
        showTimeline(u, view, flow);
      },
      rows: u.flows.map((f) => {
        // operators run interleaved inside the compute stage; show them from its start
        // scans start with the read stage, the other operators with compute
        const comp = f.stages.find((s) => s.name === 'compute');
        const read = f.stages.find((s) => s.name === 'read');
        const base = comp ? comp.start_ms : f.start_ms;
        return {
          id: f.table, label: f.table, state: isRecompute(f.decision) && f.state === 'running' ? 'recomputing' : f.state,
          sub: KIND_LABEL[f.kind] ? (f.kind === 'materialized_view' ? 'MV' : f.kind === 'streaming_table' ? 'ST' : KIND_LABEL[f.kind]) : '',
          badge: f.decision && !['new_data', 'none', 'unchanged', 'new_data_only'].includes(f.decision.kind) ? decisionBadge(f.decision) : f.schema_changes.length ? h('span', { class: 'dec dec-schema_grew' }, 'schema') : null,
          start: f.start_ms, dur: f.duration_ms, durLabel: f.duration_ms == null ? null : flowDurLabel(f), durTitle: overheadTitle(f), shared: f.overhead_ms ? ['plan', 'offset_log', 'checkpoint'] : [],
          segments: f.stages.map((s) => ({ name: s.name, start: s.start_ms, dur: s.duration_ms })),
          children: f.operators.map((o) => ({
            kind: o.kind, label: o.label || o.kind, sub: o.expr, note: o.origin ? ORIGIN_LABEL[o.origin] || o.origin : '', skipped: o.origin === 'skipped', start: o.kind === 'scan' && read ? read.start_ms : base, dur: o.origin ? null : o.time_ns != null || o.time_us != null ? o.time_ms : o.time_ms || null,
            tip: `<div class="tt-title">${esc(o.label)}</div><div class="tt-kv"><span>Rows</span><b>${esc(fmtNum(o.rows_in))} → ${esc(fmtNum(o.rows_out))}</b></div><div class="tt-kv"><span>Time</span><b>${esc(fmtDur(o.time_ms))}</b></div>${o.state_bytes ? `<div class="tt-kv"><span>State</span><b>${esc(fmtBytes(o.state_bytes))}</b></div>` : ''}${o.state_commit_ns ? `<div class="tt-kv"><span>State write</span><b>${esc(fmtDur(o.state_commit_ns / 1e6, { precise: true }))}</b></div>` : ''}<div class="tt-note mono">${esc(o.expr || '')}</div>`,
          })),
          detail: () => flowDetail(u, f),
        };
      }),
    });
    fill(timelineHost, bar, g);
  }

  function paint(u, p, ups) {
    const running = u.state === 'running';
    const idx = ups.findIndex((x) => x.id === u.id);
    const newer = idx > 0 ? ups[idx - 1] : null, older = idx >= 0 && idx < ups.length - 1 ? ups[idx + 1] : null;
    const flows = u.flows || [];
    const nav = (x, t) => (x ? h('a', { class: 'btn sm', href: updateHref(name, x.id) }, t) : h('button', { class: 'btn sm', disabled: true }, t));
    const head = h('div', { class: 'page-head' },
      h('div', null,
        eyebrow('update', ['of pipeline ', pipelineLink(name)]),
        h('h1', null, `Update #${u.id}`, stateBadge(u.state, { lg: true })),
        h('div', { class: 'sub' },
          h('span', null, 'Cause: ', causeText(u.cause), u.reason ? h('span', { class: 'muted' }, ' · ' + u.reason) : null),
          u.actor ? h('span', { title: 'The name of the token used to ask for this update' }, 'Asked by ', h('b', null, u.actor)) : null,
          u.run_as ? h('span', { title: 'The identity this update ran as: it decides which secrets and storage the SQL could use' }, 'Ran as ', h('b', null, u.run_as)) : null,
          h('span', { title: fmtTime(u.started, true) }, 'Started ', fmtTime(u.started, true), ` (${fmtAgo(u.started)})`),
          u.retries ? h('span', { style: { color: 'var(--status-warning-fg)' } }, `${u.retries} retr${u.retries === 1 ? 'y' : 'ies'}`) : null,
          u.settings_hash ? h('span', null, 'settings ', h('a', { class: 'mono', href: '#settings-record', title: 'The settings this update ran with: ' + u.settings_hash,
            onclick: (event) => { event.preventDefault(); const target = el.querySelector('#settings-record'); target?.scrollIntoView({ block: 'start' }); target?.focus({ preventScroll: true }); } }, u.settings_hash.slice(0, 12))) : null)),
      h('div', { class: 'actions' },
        nav(older, '← Older'), nav(newer, 'Newer →'),
        running ? h('button', { class: 'btn danger', onclick: async () => { if (await confirmDialog('Cancel this update?', 'It stops between steps; committed tables stay correct.', 'Cancel update', true)) { try { await api.control(name, 'cancel'); toast('Cancel requested'); } catch (e) { toast(e.message, true); } } } }, 'Cancel') : null));

    const totalExpPassed = sum(flows, (f) => sum(f.expectations, (e) => e.passed));
    const totalExpFailed = sum(flows, (f) => sum(f.expectations, (e) => e.failed));
    const done = flows.filter((f) => f.state === 'completed').length;
    const kpis = h('div', { class: 'kpis' },
      kpi(running ? 'Elapsed' : 'Duration', running ? fmtDur(now() - u.started) : fmtDur(u.duration_ms), { accent: running ? 'running' : null, d: u.ended ? 'ended ' + fmtTime(u.ended) : running ? 'still running' : '' }),
      kpi('Flows', `${done}/${flows.length}`, { d: flows.filter((f) => f.state === 'failed').length ? `${flows.filter((f) => f.state === 'failed').length} failed` : 'completed', accent: flows.some((f) => f.state === 'failed') ? 'failed' : null }),
      kpi('Rows read', fmtNum(u.rows_read || sum(flows, (f) => f.rows_read))),
      u.process ? kpi('Input rate', u.process.trigger_ns ? fmtNum(u.process.input_rows_per_sec) : '—', { unit: u.process.trigger_ns ? 'rows/s' : '', d: u.process.trigger_ns ? 'as the input arrived' : 'needs an epoch before this one' }) : null,
      u.process ? kpi('Processed rate', u.process.epoch_ns ? fmtNum(u.process.processed_rows_per_sec) : '—', { unit: u.process.epoch_ns ? 'rows/s' : '', d: 'input rows over epoch time' }) : null,
      kpi('Rows written', fmtNum(u.rows_added + u.rows_removed), { d: `+${fmtNum(u.rows_added)}  −${fmtNum(u.rows_removed)}` }),
      kpi('Bytes written', (u.bytes_written || sum(flows, (f) => f.bytes)) ? fmtBytes(u.bytes_written || sum(flows, (f) => f.bytes)) : '—', { d: (u.bytes_written || sum(flows, (f) => f.bytes)) ? '' : 'not reported' }),
      totalExpPassed + totalExpFailed ? kpi('Expectations', fmtNum(totalExpFailed) + ' failed', { d: `${plural(totalExpPassed, 'row')} passed`, accent: totalExpFailed ? 'failed' : null }) : kpi('Expectations', '—', { d: 'none checked' }),
      kpi('Schema changes', String(u.schema_changes.length), { d: u.schema_changes.length ? u.schema_changes.join('; ') : 'none' }),
      u.checks ? kpi('Checks', checksBadge(u.checks) || '—', { d: checksText(u.checks), accent: u.checks.worst === 'error' || u.checks.worst === 'critical' ? 'failed' : null }) : null,
      kpi('Recomputed', String(u.recomputed.length), { d: u.recomputed.length ? (u.full_refresh ? 'full refresh: ' : '') + u.recomputed.join(', ') : 'no recompute', accent: u.recomputed.length ? 'recomputing' : null }));

    const alerts = [];
    if (u.error && !u.failure) alerts.push(errorBox(u.state === 'canceled' ? 'Canceled' : 'Update failed', u.error));
    for (const source of u.sources || []) {
      const skipped = ['record', 'segment', 'file'].flatMap((unit) => {
        const count = source[`skipped_${unit}s`];
        return count ? [plural(count, unit)] : [];
      });
      if (!source.retries && !skipped.length) continue;
      const details = [];
      if (skipped.length) details.push('Skipped ' + skipped.join(', '));
      if (source.retries) details.push(plural(source.retries, 'read retry', 'read retries'));
      alerts.push(h('div', { class: 'warn-box' }, h('b', null, source.name), ' · ', details.join(' · ')));
    }
    if (u.epochs_elided) alerts.push(h('div', { class: 'warn-box', style: { borderColor: 'var(--border)', background: 'var(--surface-raised)' } },
      h('b', null, `${plural(u.epochs_elided, 'epoch')} not shown. `),
      `This update ran epochs ${u.first_epoch ?? '?'} to ${u.last_epoch ?? '?'}; the first and last 50 are kept${u.events_elided ? `, and ${plural(u.events_elided, 'event')} in between are left out` : ''}.`));
    if (u.state === 'waiting' && u.message) alerts.push(h('div', { class: 'warn-box' }, h('b', null, 'Waiting for input. '), u.message));
    if (u.schema_changes.length) alerts.push(h('div', { class: 'warn-box', style: { borderColor: 'color-mix(in srgb, var(--kind-source) 45%, transparent)', background: 'color-mix(in srgb, var(--kind-source) 7%, transparent)' } },
      h('b', { style: { color: 'var(--kind-source)' } }, 'Schema changed. '), u.schema_changes.join(' · ')));

    // graph of the pipeline, colored by this update's flows
    let graphCard = null;
    if (p) {
      const byTable = new Map(flows.map((f) => [f.table, f]));
      const nodes = p.graph.nodes.map((n) => {
        const f = ['source', 'external'].includes(n.kind) ? null : byTable.get(n.name) || byTable.get(n.id);
        if (!f) return { ...n, status: n.kind === 'source' || n.kind === 'external' ? n.status : 'idle', rows: n.kind === 'source' ? n.rows : null, decision: null, duration_ms: null };
        return { ...n, status: isRecompute(f.decision) && f.state === 'running' ? 'recomputing' : f.state, rows: null, change: `+${fmtNum(f.rows_added)} −${fmtNum(f.rows_removed)}`, rows_added: f.rows_added, rows_removed: f.rows_removed, rows_last: f.rows_added + f.rows_removed, duration_ms: f.flow_ms, decision: f.decision, schema_changes: f.schema_changes, expectations: f.expectations.length ? { passed: sum(f.expectations, (e) => e.passed), failed: sum(f.expectations, (e) => e.failed) } : null };
      });
      const edges = p.graph.edges.map((e) => {
        const from = p.graph.nodes.find((n) => n.id === e.from);
        const f = byTable.get(e.from);
        // rows on an edge come only from this update: the changes the upstream
        // table wrote, or for a source or external table what the downstream
        // flow scanned from it; otherwise the edge has no label
        const rows = f ? f.rows_added + f.rows_removed : scannedRows(byTable.get(e.to), from, e.from);
        return { ...e, rows, cross: from?.kind === 'external' };
      });
      const sig = JSON.stringify([nodes, edges]);
      if (sig !== lastSig || !dagBox) {
        lastSig = sig;
        // the same frames as the pipeline page, on the canvas of a recorded run
        dagBox = renderDAG(framePipelines(name, { nodes, edges }, { selfHref: pipelineHref(name) }), {
          nodeTip: nodeTipHTML, maxHeight: 420, recorded: true, pipeline: name,
          onNodeClick: (n) => {
            if (['source', 'external'].includes(n.kind) || !byTable.has(n.name)) { if (n.kind === 'external' && n.pipeline) location.hash = tableHref(n.pipeline, n.name); return; }
            openFlow(currentUpdate, n.name);
          },
        });
      }
      graphCard = card(`What update #${u.id} did`, dagBox, { hint: `Recorded when the update ran, not the tables now. Select a table to see its flow. Arrows show row changes.` });
    }

    paintTimeline(u);
    const flowCols = [
      { label: 'Timeline', render: (flow) => h('button', {
        class: 'btn sm', 'aria-label': 'Show flow details for ' + flow.table, onclick: () => openFlow(u, flow.table),
      }, 'Details') },
      { label: 'Flow', render: (f) => h('div', { class: 'row' }, h('span', { class: 'dot st-' + stateClass(f.state) }), h('span', { class: 'name' }, tableLink(name, f.table)), layerChip(f.layer)) },
      { label: 'Kind', render: (f) => kindChip(f.kind) },
      { label: 'State', render: (f) => stateBadge(f.state) },
      { label: 'Decision', render: (f) => decisionBadge(f.decision) || '—' },
      { label: 'Read', num: true, render: (f) => fmtNum(f.rows_read) },
      { label: 'Added', num: true, render: (f) => h('span', { style: { color: f.rows_added ? 'var(--status-ok-fg)' : null } }, '+' + fmtNum(f.rows_added)) },
      { label: 'Removed', num: true, render: (f) => h('span', { style: { color: f.rows_removed ? 'var(--status-error-fg)' : null } }, '−' + fmtNum(f.rows_removed)) },
      { label: 'Bytes', num: true, render: (f) => (f.bytes ? fmtBytes(f.bytes) : '—') },
      { label: 'Expectations', render: (f) => (f.expectations.length ? h('div', { style: { minWidth: '110px' } }, h('div', { class: 'sub' }, `${fmtNum(sum(f.expectations, (e) => e.failed))} failed`), meter([{ value: sum(f.expectations, (e) => e.passed), color: 'var(--status-ok-fg)', name: 'passed' }, { value: sum(f.expectations, (e) => e.failed), color: 'var(--status-error-fg)', name: 'failed' }])) : h('span', { class: 'muted' }, '—')) },
      { label: 'Schema', render: (f) => (f.schema_changes.length ? h('span', { class: 'schema-change' }, f.schema_changes.join('; ')) : h('span', { class: 'muted' }, '—')) },
      { label: 'Duration', num: true, render: (f) => (f.duration_ms == null ? (f.state === 'running' ? h('span', { class: 'live-dur' }, 'running…') : '—') : h('span', { title: overheadTitle(f) }, flowDurLabel(f))) },
    ];

    const failureCard = u.failure ? card('Where it failed', failureView(name, u.failure), { class: 'failure-card' }) : null;
    const gates = updateGates(u);
    const checksCard = gates.length ? card('Checks', gatesTable(gates, { withTable: true }), { flush: true, hint: checksText(u.checks) }) : null;
    const timeline = card('Timeline', timelineHost, { flush: true });
    const flowTable = card('Flows', table(flowCols, flows, { records: true, empty: 'No flows were recorded for this update.', onRow: (flow) => openFlow(u, flow.table) }), { flush: true });
    const events = u.events?.length ? card('Events', table([
        { label: 'Time', render: (e) => fmtTime(e.time) }, { label: 'Type', render: (e) => h('span', { class: 'mono' }, e.type) },
        { label: 'Table', render: (e) => e.table || '' }, { label: 'Message', wide: true, render: (e) => e.error || e.message || '' }], u.events, { records: true, compact: true }), { flush: true }) : null;
    const settingsCard = u.settings_hash ? card('Settings it ran with', settingsRecord(u.settings_hash),
      { hint: h('span', { class: 'mono', title: u.settings_hash }, u.settings_hash.slice(0, 12)), tools: h('a', { href: pipelineHref(name, 'settings') }, 'Settings now') }) : null;
    if (settingsCard) { settingsCard.id = 'settings-record'; settingsCard.tabIndex = -1; }
    fill(el, head,
      alerts.length ? h('div', { class: 'stack', style: { marginBottom: 'var(--space-6)' } }, alerts) : null,
      kpis,
      jumps({ Summary: head, Failure: failureCard, Graph: graphCard, Checks: checksCard, Timeline: timeline, Flows: flowTable, Events: events, Settings: settingsCard }),
      h('div', { class: 'stack' }, failureCard, graphCard, checksCard, timeline, flowTable, events, settingsCard));
  }

  // settingsRecord shows the settings record of a hash. A record never
  // changes, so it is read once.
  const records = new Map();
  function settingsRecord(hash) {
    const host = h('div');
    if (!records.has(hash)) records.set(hash, api.get(`/api/pipelines/${encodeURIComponent(name)}/settings/records/${hash}`));
    records.get(hash).then((record) => fill(host, settingsList(record.settings || {})),
      (error) => fill(host, h('p', { class: 'muted' }, error.status === 404 ? 'The server has no record of these settings.' : error.message)));
    if (!host.firstChild) host.append(h('div', { class: 'loading' }, 'Reading the settings record…'));
    return host;
  }

  try {
    await load();
  } catch (e) {
    // the engine drops runs that found nothing to do, so an event can name an
    // update id that was never kept
    if (e.status === 404 && name) return { el: notRecorded(name, id) };
    throw e;
  }
  const live = liveReloader(load, { host: el, tick: 0, filter: (ev) => !ev.data || !ev.data.pipeline || ev.data.pipeline === name });
  // a running update's elapsed time moves every second
  const t = setInterval(() => { if (!document.hidden && el.querySelector('.live-dur')) live.onLive({ type: 'tick' }); }, 2000);
  return { el, onLive: live.onLive, destroy: () => { live.destroy(); clearInterval(t); } };
}


// flowTimes gives each flow one duration: its own work, from its read to its
// table commit (the flow span). The plan, offset_log and checkpoint stages are shared by
// the whole epoch, so they are reported apart as epoch overhead. Without a
// flow span (old history), the flow's duration is used as it is.
function flowTimes(u) {
  // an update can run several epochs: a table's flow time is the sum of its
  // flow spans across them
  const own = new Map();
  for (const sp of u.spans || []) {
    if (sp.kind !== 'flow' || sp.duration_ms == null) continue;
    const k = sp.table || sp.name;
    own.set(k, (own.get(k) || 0) + sp.duration_ms);
  }
  for (const f of u.flows) {
    f.flow_ms = own.has(f.table) && f.duration_ms != null ? Math.min(own.get(f.table), f.duration_ms) : f.duration_ms;
    f.overhead_ms = f.duration_ms != null && f.flow_ms != null && f.duration_ms - f.flow_ms >= 0.5 ? f.duration_ms - f.flow_ms : 0;
  }
}

// flowDurLabel is "94 ms", with the epoch overhead in long form when asked.
function flowDurLabel(f, long) {
  if (f.flow_ms == null) return f.state === 'running' ? 'running…' : '—';
  return long && f.overhead_ms ? `flow ${fmtDur(f.flow_ms)} · epoch overhead ${fmtDur(f.overhead_ms)}` : fmtDur(f.flow_ms);
}
const overheadTitle = (f) => (f.overhead_ms ? `the flow's own work, from its read to its table commit; the epoch adds ${fmtDur(f.overhead_ms)} of shared plan, offset log and checkpoint` : '');

// SETTING_LABEL names the fields of a settings record.
const SETTING_LABEL = {
  trigger: 'Trigger', compute: 'Compute pool', parallelism: 'Parallelism', refresh_policy: 'Refresh policy',
  schema_evolution: 'Schema evolution', on_violation: 'On violation', lineage_capture: 'Lineage capture', ingestion: 'Reading files', parameters: 'Parameters',
};

// settingsList shows a settings record as names and values: the trigger in
// words, a value left to its default as "default", and each parameter and
// nested field on its own line.
function settingsList(settings) {
  const rows = [];
  const value = (item) => (item == null ? h('span', { class: 'muted' }, 'default') : typeof item === 'object' ? h('span', { class: 'mono' }, JSON.stringify(item)) : h('span', { class: 'mono' }, String(item)));
  for (const [key, item] of Object.entries(settings)) {
    const named = SETTING_LABEL[key] || key.replace(/_/g, ' ');
    if (key === 'trigger' && item) rows.push([named, h('span', null, triggerText(item))]);
    else if (key === 'parallelism') rows.push([named, item ? value(item) : h('span', { class: 'muted' }, 'automatic')]);
    else if (key === 'parameters') {
      const names = Object.keys(item || {});
      if (!names.length) rows.push([named, h('span', { class: 'muted' }, 'none')]);
      for (const parameter of names) rows.push([named + ' · ' + parameter, value(item[parameter])]);
    } else if (item && typeof item === 'object' && !Array.isArray(item)) {
      for (const [field, inner] of Object.entries(item)) rows.push([named + ' · ' + field.replace(/_/g, ' '), value(inner)]);
    } else rows.push([named, value(item)]);
  }
  return h('dl', { class: 'settings-record' }, rows.map(([term, detail]) => h('div', null, h('dt', null, term), h('dd', null, detail))));
}

// notRecorded is the page for an update id the server did not keep.
function notRecorded(name, id) {
  return h('div', { class: 'empty-state' },
    h('h3', null, 'No update recorded'),
    h('p', null, `Update #${id} is unavailable for ${name}. Check the event log or choose another update from run history.`),
    h('div', { class: 'empty-actions' },
      h('a', { class: 'btn', href: pipelineHref(name) }, 'Open pipeline'),
      h('a', { class: 'btn', href: '#/events?pipeline=' + encodeURIComponent(name) }, 'Event log')));
}

// scannedRows is how many rows flow f read from an input in this update: the
// rows out of its scan of that input, or its rows read when it has only that
// one input. null when the update does not say.
function scannedRows(f, node, id) {
  if (!f) return null;
  const names = [id, node?.name, node?.pipeline && node?.name ? `${node.pipeline}.${node.name}` : null].filter(Boolean).map((n) => String(n).replace(/^source:/, ''));
  const scan = (f.operators || []).find((o) => o.kind === 'scan' && names.some((n) => o.expr === `source ${n}` || o.expr === `table ${n}`));
  if (scan) return scan.origin || scan.rows_out == null ? null : scan.rows_out;
  const inputs = f.inputs || [];
  return inputs.length === 1 && inputs[0] === id && f.rows_read != null ? f.rows_read : null;
}
