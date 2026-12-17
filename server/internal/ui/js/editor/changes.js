// An explicit comparison with the latest committed checkpoint. Validation
// runs on every edit, but only a click here asks the server to read storage.
import { h, plural } from '../util.js';
import { decisionBadge, icon } from '../components.js';
import { post } from '../api.js';
import { kindOf } from './model.js';

const effects = {
  schema_grew: 'Stored rows stay valid. No rewrite is needed.',
  recompute: 'The engine would read input history and write only the difference.',
  new_data_only: 'Existing rows would keep their old values.',
  breaking: 'This change needs a full refresh.',
  full_refresh: 'The engine would rebuild this table from its sources.',
};

export function createChanges(canvas, open) {
  const button = h('button', { class: 'btn', id: 'ed-check-btn', onclick: check,
    title: 'Compare this draft with the latest committed checkpoint without saving or running it' },
    icon('compare'), 'Check changes');
  const status = h('div', { role: 'status' }, 'Compare this draft with the latest committed checkpoint without saving or running it.');
  const retry = h('button', { class: 'btn sm', onclick: check }, 'Check changes');
  const list = h('ul');
  const el = h('div', { class: 'ed-changes', id: 'ed-changes', tabindex: '-1', role: 'region', 'aria-label': 'Table changes' },
    h('div', { class: 'ed-change-head' }, status, retry), list);
  let request;

  function reset() {
    request?.abort();
    request = null;
    button.disabled = retry.hidden = false;
    list.replaceChildren();
    canvas.setDecisions(new Map());
  }

  function invalidate() {
    if (!request) return;
    reset();
    status.textContent = 'Draft edited. Check again to see the latest changes.';
  }

  async function check() {
    reset();
    request = new AbortController();
    const { signal } = request;
    button.disabled = retry.hidden = true;
    retry.textContent = 'Check again';
    status.textContent = 'Checking against the latest committed checkpoint…';
    open();
    try {
      const result = await post('/api/editor/changes', { document: canvas.state.doc }, { signal });
      if (signal.aborted) return;
      if (!Array.isArray(result.changes)) throw new Error('The server returned no comparison.');
      show(result.changes);
    } catch (error) {
      if (!signal.aborted) status.replaceChildren(h('div', { class: 'error-box' },
        h('b', null, 'Check failed'), error.message));
    } finally {
      if (!signal.aborted) button.disabled = retry.hidden = false;
    }
  }

  function show(changes) {
    const outputs = new Map();
    for (const node of canvas.state.doc.nodes) {
      if (kindOf(node.kind)?.group === 'sink') outputs.set(node.fields.name?.trim(), node.id);
    }
    const decisions = new Map();
    const broken = changes.some(change => change.decision === 'breaking');
    const changed = changes.filter(change => change.decision !== 'unchanged').length;
    const summary = broken ? 'Full refresh required' : !changes.length ? 'No tables to compare'
      : !changed ? 'No table changes' : plural(changed, 'table') + ' would change';
    status.replaceChildren(h('strong', { class: broken ? 'ed-breaking' : '' }, summary),
      h('div', { class: 'muted' }, changes.length && changes.every(change => change.decision === 'new')
        ? 'No committed checkpoint yet. Nothing was saved or run.'
        : 'Compared with the latest committed checkpoint. Nothing was saved or run.'));

    for (const { table, decision, reason } of changes) {
      const output = outputs.get(table);
      if (output) decisions.set(output, decision);
      // A removed table still has a decision, but no step to jump to.
      const name = output ? h('button', { title: 'Show this output on the canvas', onclick: () => {
        canvas.focus(output);
        canvas.root.scrollIntoView({ block: 'nearest' });
      } }, table) : h('span', null, table);
      list.append(h('li', null,
        h('div', { class: 'ed-change-head' }, name, decisionBadge({ kind: decision })),
        reason, output && effects[decision] ? h('div', null, effects[decision]) : null));
    }
    canvas.setDecisions(decisions);
  }

  return { button, el, invalidate, destroy() { request?.abort(); } };
}
