// The Backfills tab of a pipeline page (ADR-0031). A backfill runs the
// pipeline once for each value of one parameter, one value after the other.
// The tab shows each backfill with one row per value: its state, its
// update, the rows it read and wrote, and how long it took. A running
// backfill can be canceled, and a stopped one resumed. The form starts a
// backfill, and its dry run shows what each value reads and what each
// table does before anything runs. Starting, canceling and resuming need
// the editor role: for a caller below it they stay in place, off, with a
// tooltip that names the role.

import { h, fill, fmtNum, fmtDur, plural } from '../util.js';
import * as api from '../api.js';
import { card, table, stateBadge, decisionBadge, updateLink, whenCell, field, toast, errorBox } from '../components.js';

const RESUMABLE = new Set(['failed', 'canceled', 'interrupted']);
// allowed turns a control off when the caller's role is below editor.
const allowed = (name) => (api.can('editor', name) ? {} : { disabled: true, title: api.whyNot('editor', name), 'data-needs-role': 'editor' });
const path = (name, ...rest) => ['/api/pipelines', encodeURIComponent(name), 'backfills', ...rest].join('/');

// backfillsPanel builds the tab once; load reads the backfills again and
// keeps what the reader typed in the form.
export function backfillsPanel(name) {
  const el = h('div', { class: 'stack backfills' });
  const canStart = !api.FIXTURES && !api.INFO.read_only;
  const form = canStart ? startForm(name, () => load()) : null;
  const list = h('div', { class: 'stack backfill-list' });
  el.append(...[form?.el, list].filter(Boolean));
  let busy = null;

  async function load() {
    try {
      const found = await api.get(path(name));
      fill(list, (found.backfills || []).length ? found.backfills.map((backfill) => backfillCard(name, backfill, act))
        : card('Backfills', h('p', { class: 'muted' }, 'This pipeline has no backfills yet.' + (canStart ? ' Start one above.' : ''))));
    } catch (error) {
      fill(list, card('Backfills', errorBox('Could not read the backfills', error.message)));
    }
  }

  // act cancels or resumes one backfill, then reads the list again.
  async function act(backfill, action) {
    if (busy) return;
    busy = backfill.id + action;
    try {
      await api.post(path(name, backfill.id, action));
      toast(`Backfill #${backfill.id} ${action === 'cancel' ? 'canceled' : 'resumed'}`);
    } catch (error) {
      toast(error.message, true);
    } finally {
      busy = null;
      api.invalidate('/api/');
      await load();
    }
  }

  return { el, load };
}

// backfillCard is one backfill: what it ran over, who started it and why,
// and one row per value.
function backfillCard(name, backfill, act) {
  const values = backfill.values || [];
  const completed = values.filter((value) => value.state === 'completed').length;
  const tools = [];
  if (backfill.state === 'running' && !api.FIXTURES && !api.INFO.read_only) {
    tools.push(h('button', { class: 'btn sm', type: 'button', 'aria-label': `Cancel backfill ${backfill.id}`, ...allowed(name), onclick: () => act(backfill, 'cancel') }, 'Cancel'));
  }
  if (RESUMABLE.has(backfill.state) && !api.FIXTURES && !api.INFO.read_only) {
    tools.push(h('button', { class: 'btn sm', type: 'button', 'aria-label': `Resume backfill ${backfill.id}`, ...allowed(name), onclick: () => act(backfill, 'resume') }, 'Resume'));
  }
  const facts = h('div', { class: 'row backfill-facts' },
    stateBadge(backfill.state),
    h('span', null, 'over ', h('b', { class: 'mono' }, backfill.parameter)),
    h('span', null, 'started ', whenCell(backfill.created), backfill.actor ? [' by ', h('b', null, backfill.actor)] : null),
    backfill.compute ? h('span', null, 'compute ', h('b', null, backfill.compute)) : null,
    h('span', { class: backfill.reason ? null : 'muted' }, backfill.reason || 'no reason given'));
  const rows = table([
    { label: 'Value', render: (value) => h('span', { class: 'mono' }, value.value) },
    { label: 'State', render: (value) => stateBadge(value.state) },
    { label: 'Update', render: (value) => (value.update_id ? updateLink(name, value.update_id) : h('span', { class: 'muted' }, '—')) },
    { label: 'Rows read', num: true, render: (value) => (value.state === 'pending' ? '—' : fmtNum(value.rows_read)) },
    { label: 'Rows written', num: true, render: (value) => (value.state === 'pending' ? '—' : fmtNum(value.rows)) },
    { label: 'Duration', num: true, render: (value) => (value.duration_ms ? fmtDur(value.duration_ms) : '—') },
    { label: 'Error', wide: true, render: (value) => (value.error ? h('span', { class: 'text-error' }, value.error) : null) },
  ], values, { records: true, compact: true, empty: 'No values.' });
  return card(`Backfill #${backfill.id}`, h('div', null,
    h('div', { class: 'backfill-head' }, facts, backfill.error ? errorBox('Stopped', backfill.error) : null), rows),
  { flush: true, hint: `${completed} of ${plural(values.length, 'value')} completed`, tools: tools.length ? tools : null, class: 'backfill' });
}

// startForm asks for the parameter and its values, as a list or a range,
// and a reason. Dry run shows the plan; Start starts the backfill.
function startForm(name, after) {
  const parameter = h('input', { class: 'input mono', name: 'parameter', placeholder: 'day', autocomplete: 'off' });
  const values = h('input', { class: 'input mono', name: 'values', placeholder: '2026-12-01, 2026-12-02', autocomplete: 'off' });
  const from = h('input', { class: 'input mono', name: 'from', placeholder: '2026-12-01', autocomplete: 'off' });
  const until = h('input', { class: 'input mono', name: 'to', placeholder: '2026-12-07', autocomplete: 'off' });
  const step = h('input', { class: 'input mono', name: 'step', placeholder: '1 day', autocomplete: 'off' });
  const reason = h('input', { class: 'input', name: 'reason', maxlength: 500, placeholder: 'why these values run again' });
  const preview = h('div', { class: 'backfill-plan', 'aria-live': 'polite' });
  const body = (dryRun) => {
    const out = { parameter: parameter.value.trim(), reason: reason.value.trim() };
    const list = values.value.split(',').map((value) => value.trim()).filter(Boolean);
    if (list.length) out.values = list;
    else Object.assign(out, { from: from.value.trim(), to: until.value.trim(), step: step.value.trim() });
    if (dryRun) out.dry_run = true;
    return out;
  };
  const send = async (dryRun) => {
    try {
      const answer = await api.post(path(name), body(dryRun));
      fill(preview, planView(answer.plan || [], dryRun ? 'Dry run: nothing ran.' : ''));
      if (!dryRun) {
        toast(`Backfill #${answer.backfill?.id ?? ''} started`);
        api.invalidate('/api/');
        after();
      }
    } catch (error) {
      fill(preview, error.body?.plan ? planView(error.body.plan, '') : null, errorBox('Refused', error.message));
    }
  };
  const el = card('Start a backfill', h('div', { class: 'stack' },
    h('p', { class: 'muted' }, 'Run the pipeline once for each value of a parameter, one value after the other. Each value reads its own input and leaves the pipeline\'s own place in its sources as it is.'),
    h('div', { class: 'grid g2' }, field('Parameter', parameter), field('Reason', reason)),
    field('Values', values, { help: 'Separate the values with commas, or leave this empty and give a range.' }),
    h('div', { class: 'grid g3' }, field('From', from), field('To', until), field('Step', step, { help: 'Such as 1 or 7d for dates.' })),
    h('div', { class: 'row' },
      h('button', { class: 'btn', type: 'button', ...allowed(name), onclick: () => send(true) }, 'Dry run'),
      h('button', { class: 'btn primary', type: 'button', ...allowed(name), onclick: () => send(false) }, 'Start backfill')),
    preview), { hint: 'a dry run first shows what each value does' });
  return { el };
}

// planView is the plan of each value: the sources it moves, and what each
// table does.
function planView(plan, note) {
  return h('div', { class: 'stack' },
    note ? h('p', { class: 'sub' }, note) : null,
    table([
      { label: 'Value', render: (entry) => h('span', { class: 'mono' }, entry.value) },
      { label: 'Reads', wide: true, render: (entry) => h('div', null, (entry.sources || []).map((source) => h('div', { class: 'sub mono' }, `${source.source}: ${source.reads}`))) },
      { label: 'Tables', render: (entry) => h('div', { class: 'row' }, (entry.changes || []).map((change) => h('span', null, change.table, ' ', decisionBadge({ kind: change.decision, reason: change.reason })))) },
      { label: 'Refused', wide: true, render: (entry) => (entry.refused ? h('span', { class: 'text-error' }, entry.refused) : h('span', { class: 'muted' }, 'no')) },
    ], plan, { records: true, compact: true, empty: 'No values.' }));
}
