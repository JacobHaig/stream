// An explicit comparison with the latest committed checkpoint. A sample
// never approves a deployment. Only this check can enable Deploy.
import { h, plural } from '../util.js';
import { categoryChip, decisionBadge, icon } from '../components.js';
import { post } from '../api.js';
import { edgeId, kindOf, summary } from './model.js';
import { watchUpdate } from './watch.js';

const effects = {
  schema_grew: 'Stored rows stay valid. No rewrite is needed.',
  keep: 'Stored rows and state stay. Only new data goes in.',
  recompute: 'The engine would read input history and write only the difference.',
  new_data_only: 'Existing rows would keep their old values.',
  breaking: 'This change needs a full refresh.',
  full_refresh: 'The engine would rebuild this table from its sources.',
};

// Saved SQL can differ from the running definition. Keep the file edits
// separate from the engine's comparison with the committed checkpoint.
function draftDiff(saved, draft) {
  const edits = [];
  const name = node => (kindOf(node.kind)?.label || node.kind) + ' · ' + summary(node);
  const before = new Map(saved.nodes.map(node => [node.id, node]));
  const after = new Map(draft.nodes.map(node => [node.id, node]));
  for (const node of saved.nodes) {
    if (!after.has(node.id)) edits.push('Removed ' + name(node));
  }
  for (const node of draft.nodes) {
    const old = before.get(node.id);
    if (!old) {
      edits.push('Added ' + name(node));
      continue;
    }
    for (const field of new Set([...Object.keys(old.fields), ...Object.keys(node.fields)])) {
      if (old.fields[field] !== node.fields[field]) {
        const label = kindOf(node.kind)?.fields.find(spec => spec.name === field)?.label || field;
        edits.push(name(old) + ' · ' + label + ' changed from “' + (old.fields[field] || '') +
          '” to “' + (node.fields[field] || '') + '”');
      }
    }
  }
  function connections(label, nodes, edges, other) {
    const existing = new Set(other.map(edgeId));
    for (const edge of edges) {
      if (existing.has(edgeId(edge))) continue;
      edits.push(label + name(nodes.get(edge.from)) + ' → ' + name(nodes.get(edge.to)) + ' (' + edge.to_port + ')');
    }
  }
  connections('Disconnected ', before, saved.edges, draft.edges);
  connections('Connected ', after, draft.edges, saved.edges);
  if (!edits.length) return null;
  return h('details', { class: 'ed-diff' }, h('summary', null, plural(edits.length, 'edit') + ' since last save'),
    h('ul', null, edits.map(edit => h('li', null, edit))));
}

export function createChanges(canvas, open, deployment) {
  const button = h('button', { class: 'btn', id: 'ed-check-btn', onclick: check,
    'aria-keyshortcuts': 'Control+Enter Meta+Enter',
    title: deployment ? 'Ctrl+Enter · Review changes before deploying' :
      'Ctrl+Enter · Compare this draft with the latest committed checkpoint without saving or running it' },
    icon('compare'), 'Check changes');
  const status = h('div', { role: 'status' }, 'Compare this draft with the latest committed checkpoint without saving or running it.');
  const retry = h('button', { class: 'btn sm', onclick: check }, 'Check changes');
  const deploy = deployment && h('button', { class: 'btn primary', id: 'ed-deploy-btn',
    disabled: true, 'aria-describedby': 'ed-deploy-note', onclick: deployment.deploy }, 'Deploy');
  const note = deployment && h('div', { class: 'muted', id: 'ed-deploy-note' }, 'Check changes before deploying.');
  const review = h('div');
  const update = h('div');
  const list = h('ul');
  const el = h('div', { class: 'ed-changes', id: 'ed-changes', tabindex: '-1', role: 'region', 'aria-label': 'Table changes' },
    h('div', { class: 'ed-change-head' }, status, retry, deploy), note, review, update, list);
  let request;
  let checkedText;
  let writing = false;
  let watch;
  let destroyed = false;

  function reset() {
    watch?.stop();
    watch = null;
    update.replaceChildren();
    clearComparison();
  }

  // Editing clears badges immediately. The update already requested for
  // the previous draft can still be followed until the next comparison.
  function clearComparison() {
    request?.abort();
    request = null;
    checkedText = null;
    if (deploy) {
      deploy.disabled = true;
      note.textContent = '';
    }
    button.disabled = writing;
    retry.hidden = writing;
    review.replaceChildren();
    list.replaceChildren();
    canvas.setDecisions(new Map());
  }

  function invalidate(message) {
    // A change on disk invalidates the review, but an accepted update
    // still belongs to its exact ID until the next explicit comparison.
    if (!request && !message) return;
    clearComparison();
    status.textContent = message || 'Draft edited. Check again to see the latest changes.';
  }

  function checked(text) {
    if (checkedText && text !== checkedText) invalidate('Draft edited. Check changes again.');
    return !!checkedText;
  }

  function busy(value) {
    writing = value;
    button.disabled = retry.hidden = value;
    if (deploy) deploy.disabled = value || !checkedText;
  }

  function prepare() {
    open();
    status.textContent = 'Deploying…';
    note.textContent = '';
  }

  function accepted({ path, pipeline, update_id }) {
    checkedText = null;
    status.textContent = 'Deployed ' + path + '.' +
      (request ? '' : ' Newer edits are unsaved.');
    review.replaceChildren();
    renderTables([], true);
    watch = watchUpdate(pipeline, update_id, latest => {
      if (request) renderTables(latest, true);
    });
    update.replaceChildren(watch.el);
  }

  function failed(error) {
    reset();
    const title = error.status === 409 ? 'Deployment blocked.' : 'Deployment not confirmed.';
    status.replaceChildren(h('div', { class: 'ed-breaking' }, h('strong', null, title), ' ', error.message));
  }

  async function check() {
    if (writing || destroyed) return;
    reset();
    const submitted = JSON.stringify(canvas.state.doc);
    request = new AbortController();
    const { signal } = request;
    button.disabled = retry.hidden = true;
    retry.textContent = 'Check again';
    status.textContent = 'Checking against the latest committed checkpoint…';
    open();
    try {
      const result = await post('/api/editor/changes', { document: canvas.state.doc }, { signal });
      if (signal.aborted) return;
      if (!Array.isArray(result.changes) || result.changes.some(change => !change?.table ||
          !['new', 'unchanged', 'keep', 'schema_grew', 'new_data_only', 'recompute', 'breaking', 'full_refresh'].includes(change.decision))) {
        throw new Error('The server returned an incomplete comparison.');
      }
      if (submitted !== JSON.stringify(canvas.state.doc)) return invalidate();
      show(result.changes, submitted);
    } catch (error) {
      if (!signal.aborted) status.replaceChildren(h('div', { class: 'error-box' },
        h('b', null, 'Check failed'), error.message));
    } finally {
      if (!signal.aborted) button.disabled = retry.hidden = false;
    }
  }

  function renderTables(changes, live = false) {
    list.replaceChildren();
    const outputs = new Map();
    for (const node of canvas.state.doc.nodes) {
      if (kindOf(node.kind)?.group === 'sink') outputs.set(node.fields.name?.trim(), node.id);
    }
    const decisions = new Map();
    for (const { table, decision, reason, category } of changes) {
      const output = outputs.get(table);
      if (output) decisions.set(output, decision);
      // A removed table still has a decision, but no step to jump to.
      const name = output ? h('button', { title: 'Show this output on the canvas', onclick: () => {
        canvas.focus(output);
        canvas.root.scrollIntoView({ block: 'nearest' });
      } }, table) : h('span', null, table);
      list.append(h('li', null,
        h('div', { class: 'ed-change-head' }, name, decisionBadge({ kind: decision }), categoryChip(category)),
        reason, !live && output && effects[decision] ? h('div', null, effects[decision]) : null));
    }
    canvas.setDecisions(decisions);
  }

  function show(changes, submitted) {
    const broken = changes.some(change => change.decision === 'breaking');
    const changed = changes.filter(change => change.decision !== 'unchanged' && change.decision !== 'keep').length;
    const summary = broken ? 'Full refresh required' : !changes.length ? 'No tables to compare'
      : !changed ? 'No table changes' : plural(changed, 'table') + ' would change';
    status.replaceChildren(h('strong', { class: broken ? 'ed-breaking' : '' }, summary),
      h('div', { class: 'muted' }, changes.length && changes.every(change => change.decision === 'new')
        ? 'No committed checkpoint yet. Nothing was saved or run.'
        : 'Compared with the latest committed checkpoint. Nothing was saved or run.'));

    renderTables(changes);
    if (!deployment) return;
    const draft = canvas.state.doc;
    const diff = draftDiff(deployment.saved(), draft);
    if (diff) review.append(diff);
    if (deployment.conflicted()) {
      note.textContent = 'This pipeline changed on disk. Compare edits before deploying.';
      return;
    }
    if (broken || !changes.length) {
      note.textContent = broken ? 'Deploy is blocked. It won’t run a full refresh.' : 'Add an output before deploying.';
      return;
    }
    if (deployment.savedOnce && !deployment.savedOnce()) {
      note.replaceChildren('New pipelines need a saved SQL file. ',
        h('button', { class: 'btn sm', onclick: deployment.saveFirst }, 'Save SQL and review'));
      return;
    }
    note.textContent = `Deploy saves ${draft.pipeline}/${draft.pipeline}.sql, installs the pipeline ` +
      'and requests an update.';
    checkedText = submitted;
    deploy.disabled = false;
  }

  return {
    button, el, invalidate, checked, busy, prepare, accepted, failed,
    destroy() { destroyed = true; request?.abort(); watch?.stop(); },
  };
}
