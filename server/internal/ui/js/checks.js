// Gates and failures: the pieces the update, updates and table pages share.
// A gate is a table-level check (unique, range, outliers_iqr, reconcile,
// schema_matches, row_count). Each update measures it and grades the result
// against its levels (warn, error, critical); a checks-only run measures it
// again over the stored table.

import { h, fmtNum, fmtAgo, fmtTime, plural } from './util.js';
import { table, codeBlock, errorBox, updateLink, tableLink } from './components.js';

// The badge class and the text of each result. The colors are the status
// colors: a warning reads like a pipeline that waits, an error and a
// critical level like a failure.
const RESULT = {
  passed: ['sem-ok', 'Passed'],
  below: ['sem-ok', 'Below levels'],
  warn: ['sem-warning', 'Warn'],
  error: ['sem-error', 'Error'],
  critical: ['sem-error', 'Critical'],
  unmeasured: ['sem-blocked', 'Not measured'],
};

// gateResult names what a gate's last measure reached.
export function gateResult(gate) {
  if (gate.error) return 'unmeasured';
  if (gate.severity) return gate.severity;
  return gate.passed ? 'passed' : 'below';
}

// resultBadge is the badge of a result name.
export function resultBadge(result) {
  const [cls, text] = RESULT[result] || RESULT.passed;
  return h('span', { class: ['badge', cls], 'data-result': result }, h('span', { class: 'dot' }), text);
}

// checksText says what a check summary holds: "1 error · 3 passed".
export function checksText(summary) {
  if (!summary) return '';
  const parts = [];
  if (summary.critical) parts.push(`${summary.critical} critical`);
  if (summary.error) parts.push(`${summary.error} error`);
  if (summary.warn) parts.push(`${summary.warn} warn`);
  if (summary.unmeasured) parts.push(`${summary.unmeasured} not measured`);
  if (summary.passed) parts.push(`${summary.passed} passed`);
  return parts.join(' · ');
}

// checksBadge is the worst level of a summary, with the counts as its title.
// null when the summary measured no gate.
export function checksBadge(summary) {
  if (!summary) return null;
  const total = (summary.passed || 0) + (summary.warn || 0) + (summary.error || 0) + (summary.critical || 0) + (summary.unmeasured || 0);
  if (!total) return null;
  const badge = resultBadge(summary.unmeasured && !summary.worst ? 'unmeasured' : summary.worst || 'passed');
  badge.title = checksText(summary);
  badge.classList.add('checks-badge');
  return badge;
}

// failingText is "3 of 1,200 rows", or "" for a pass or fail rule.
function failingText(gate) {
  if (gate.error || (gate.units || 0) <= 1) return '';
  return `${fmtNum(gate.failing)} of ${fmtNum(gate.units)}`;
}

// gatesTable lists gates with their rule, levels, result and what failed.
export function gatesTable(gates, o = {}) {
  return table([
    o.withTable ? { label: 'Table', render: (gate) => gate.table } : null,
    { label: 'Gate', render: (gate) => h('div', null, h('div', { class: 'name' }, gate.name), gate.kind ? h('div', { class: 'sub' }, gate.kind.replace(/_/g, ' ')) : null) },
    { label: 'Rule', render: (gate) => h('div', null, h('div', { class: 'mono' }, gate.rule), gate.levels ? h('div', { class: 'sub mono' }, gate.levels.toLowerCase()) : null) },
    { label: 'Result', render: (gate) => resultBadge(gateResult(gate)) },
    { label: 'Failing', num: true, render: (gate) => failingText(gate) || h('span', { class: 'muted' }, '—') },
    { label: 'Action', render: (gate) => (gate.action && gate.severity ? h('span', { class: 'chip' }, gate.action.replace(/_/g, ' ')) : h('span', { class: 'muted' }, gate.blocking === false ? 'non blocking' : '—')) },
    { label: 'Detail', wide: true, render: (gate) => h('span', { class: gate.error ? 'text-error' : 'muted' }, gate.error || [gate.detail, gate.quarantined ? plural(gate.quarantined, 'row') + ' quarantined' : ''].filter(Boolean).join(' · ')) },
  ].filter(Boolean), gates, { compact: true, records: true, empty: o.empty || 'No gates.' });
}

// updateGates collects the gates of an update's flows, each with its table.
export function updateGates(update) {
  return (update.flows || []).flatMap((flow) => (flow.gates || []).map((gate) => ({ ...gate, table: flow.table })));
}

// checkRunsTable lists a table's check runs: when, from which update or a
// checks-only run, and each gate's result.
export function checkRunsTable(pipeline, runs) {
  const names = [...new Set(runs.flatMap((run) => run.gates.map((gate) => gate.name)))];
  return table([
    { label: 'When', render: (run) => h('span', { title: fmtTime(run.time, true) }, fmtAgo(run.time)) },
    { label: 'From', render: (run) => (run.source === 'rerun' ? h('span', { class: 'chip' }, 'checks only') : updateLink(pipeline, run.update_id, 'update #' + run.update_id)) },
    { label: 'Version', num: true, render: (run) => (run.version ? 'v' + run.version : '—') },
    ...names.map((name) => ({ label: name, render: (run) => {
      const gate = run.gates.find((item) => item.name === name);
      if (!gate) return h('span', { class: 'muted' }, '—');
      const badge = resultBadge(gateResult(gate));
      const failing = failingText(gate);
      if (gate.error || failing || gate.detail) badge.title = gate.error || [failing && failing + ' failing', gate.detail].filter(Boolean).join(' · ');
      return badge;
    } })),
  ], runs, { compact: true, empty: 'No check has measured this table yet.' });
}

// failureView shows where an update failed: the place in words, then side
// by side the table's compiled SQL (parameters bound, secrets masked), its
// plan, and the error with the gates of the failed table.
export function failureView(pipeline, failure) {
  const where = [
    failure.table ? h('span', null, 'Table ', tableLink(pipeline, failure.table)) : null,
    failure.operator ? h('span', null, 'operator ', h('b', { class: 'mono' }, failure.operator)) : null,
    failure.epoch ? h('span', null, 'epoch ' + failure.epoch) : null,
    failure.error_kind ? h('span', { class: 'chip' }, failure.error_kind.replace(/_/g, ' ')) : null,
  ].filter(Boolean);
  const column = (title, body) => h('section', { class: 'failure-part' }, h('h3', null, title), body);
  return h('div', { class: 'failure-view' },
    where.length ? h('p', { class: 'failure-where' }, where.flatMap((part, index) => (index ? [' · ', part] : [part]))) : null,
    h('div', { class: 'failure-parts' },
      column('SQL as it ran', failure.sql ? codeBlock(failure.sql) : h('p', { class: 'muted' }, failure.table ? 'No SQL recorded for this table.' : 'The failure names no table.')),
      column('Plan', failure.plan ? codeBlock(markOperator(failure.plan, failure.operator), 'plan') : h('p', { class: 'muted' }, 'No plan recorded.')),
      column('Error', h('div', null, errorBox(failure.error_kind ? `Failed (${failure.error_kind.replace(/_/g, ' ')})` : 'Failed', failure.error),
        failure.gates?.length ? h('div', { class: 'failure-gates' }, gatesTable(failure.gates)) : null))));
}

// markOperator puts a marker after the plan line of the failed operator,
// when its text is in exactly one line.
function markOperator(plan, operator) {
  if (!operator) return plan;
  const lines = plan.split('\n');
  const wanted = operator.toLowerCase();
  const word = wanted.split(' ')[0];
  const rest = wanted.slice(word.length).trim();
  const hits = lines.map((line, index) => [line.toLowerCase(), index]).filter(([line]) => line.includes(word) && (!rest || line.includes(rest)));
  if (hits.length !== 1) return plan;
  lines[hits[0][1]] += '   ◀ failed here';
  return lines.join('\n');
}
