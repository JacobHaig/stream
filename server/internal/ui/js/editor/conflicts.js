// A step owns its input ports. Changing either side of a join therefore
// counts as editing that join, even when all its fields stay the same.
import { h, plural } from '../util.js';
import { kindOf, summary } from './model.js';

function steps(doc) {
  const entries = new Map(doc.nodes.map(node => [node.id, { node, inputs: [] }]));
  for (const edge of doc.edges) entries.get(edge.to).inputs.push(edge);
  return entries;
}

// Ignore the order in which the server and browser serialized fields and
// connections. Port names and the exact text in each field still matter.
function key(step) {
  if (!step) return null;
  const { node, inputs } = step;
  return JSON.stringify([node.kind, node.position.x, node.position.y, node.comment,
    Object.keys(node.fields).sort().map(name => [name, node.fields[name]]),
    inputs.map(edge => [edge.to_port, edge.from, edge.from_port]).sort()]);
}

export function compareSteps(base, draft, saved) {
  const before = steps(base), mine = steps(draft), theirs = steps(saved);
  // If one side created or removed the entire pipeline there may be
  // no shared step IDs. Never silently combine two unrelated graphs.
  const deleted = base.nodes.length && !saved.nodes.length;
  const created = !base.nodes.length && saved.nodes.length && draft.nodes.length &&
    (mine.size !== theirs.size || [...mine].some(([id, step]) => key(step) !== key(theirs.get(id))));
  if (deleted || created) {
    return {
      changes: [],
      conflicts: [{ id: 'pipeline', mine: { doc: draft }, theirs: { doc: saved } }],
      resolve(choices) { return choices.get('pipeline') === 'mine' ? draft : saved; },
    };
  }
  const conflicts = [];
  const changes = [];
  const merged = new Map(theirs);
  for (const id of new Set([...theirs.keys(), ...mine.keys(), ...before.keys()])) {
    const original = key(before.get(id)), local = key(mine.get(id)), disk = key(theirs.get(id));
    if (local === disk) continue;
    if (local !== original && disk !== original) {
      conflicts.push({ id, mine: mine.get(id), theirs: theirs.get(id) });
      continue;
    }
    const entry = local === original ? theirs.get(id) : mine.get(id);
    merged.set(id, entry);
    changes.push({ id, entry, source: local === original ? 'Saved' : 'Mine' });
  }
  function resolve(choices) {
    const chosen = new Map(merged);
    for (const conflict of conflicts) {
      const side = choices.get(conflict.id);
      if (!side) throw Error('Choose a version for each conflicting step.');
      chosen.set(conflict.id, conflict[side]);
    }
    if (![...chosen].some(([id, entry]) => entry !== theirs.get(id))) return saved;
    const nodes = [], edges = [];
    for (const step of chosen.values()) {
      if (!step) continue;
      nodes.push(step.node);
      edges.push(...step.inputs);
    }
    for (const edge of edges) {
      if (!chosen.get(edge.from)) throw Error('Step ' + edge.to + ' needs deleted input ' + edge.from +
        '. Keep the input or change the connection in your draft before comparing again.');
    }
    return { ...saved, nodes, edges };
  }
  return { changes, conflicts, resolve };
}

// Use the same numbering on both sides, even if a step moved or was deleted.
function stepLabels(...documents) {
  const labels = new Map();
  for (const doc of documents) {
    for (const node of doc.nodes) {
      if (labels.has(node.id)) continue;
      const kind = kindOf(node.kind)?.label || node.kind;
      labels.set(node.id, kind + ' · Step ' + (labels.size + 1));
    }
  }
  return labels;
}

function describe(step, labels, nodes) {
  if (!step) return 'Removed';
  if (step.doc) return [...steps(step.doc).values()].map(entry =>
    labels.get(entry.node.id) + '\n' + describe(entry, labels, nodes)).join('\n\n') || 'File deleted';
  const { node, inputs } = step;
  const kind = kindOf(node.kind);
  const lines = [];
  for (const [field, value] of Object.entries(node.fields)) {
    const label = kind?.fields.find(spec => spec.name === field)?.label || field;
    lines.push(label + ' · ' + (value || '(empty)'));
  }
  if (node.comment) lines.push(node.comment);
  for (const edge of inputs) {
    const input = nodes.get(edge.from);
    const port = kind?.inputs?.find(port => port.name === edge.to_port)?.label || edge.to_port;
    lines.push(port + ' ← ' + labels.get(edge.from) + (input ? ' · ' + summary(input) : '') +
      (edge.from_port === 'rows' ? '' : ' / ' + edge.from_port));
  }
  lines.push('Position · ' + node.position.x + ', ' + node.position.y);
  return lines.join('\n');
}

// Applying only replaces the local draft. The page checks that both
// snapshots are still current and the next write carries the new revision.
export function reviewConflict(host, base, draft, saved, apply) {
  const { conflicts, changes, resolve } = compareSteps(base, draft, saved);
  const labels = stepLabels(base, draft, saved);
  const mine = new Map(draft.nodes.map(node => [node.id, node]));
  const theirs = new Map(saved.nodes.map(node => [node.id, node]));
  const choices = new Map();
  const warning = h('div', { role: 'alert', class: 'ed-breaking' });
  const cancel = h('button', { class: 'btn', onclick: () => dialog.close() }, 'Cancel');
  const submit = h('button', { class: 'btn primary', disabled: conflicts.length > 0, onclick: async () => {
    submit.disabled = true;
    const controls = dialog.querySelectorAll('fieldset, .ed-pick-all');
    for (const control of controls) control.disabled = true;
    try {
      const next = resolve(choices);
      await apply(next, () => dialog.open);
      dialog.close();
    } catch (error) {
      warning.textContent = error.message;
      warning.scrollIntoView({ block: 'nearest' });
      for (const control of controls) control.disabled = false;
      submit.disabled = false;
    }
  } }, 'Apply to draft');
  const dialog = h('dialog', { class: 'modal ed-merge', 'aria-labelledby': 'ed-merge-title' },
    h('h3', { id: 'ed-merge-title' }, 'Compare with saved version'),
    h('p', null, conflicts.length ? 'Choose which version of each conflicting step to keep. Other edits are combined automatically.'
      : changes.length ? 'These edits can be combined without replacing each other.'
        : 'The steps already match. Use the latest file revision.'),
    !saved.nodes.length && h('p', null, 'The saved file is gone. Saving a draft with outputs will create it again.'));
  const options = [];
  function pick(side, input) {
    input.checked = true;
    choices.set(input.name, side);
    submit.disabled = choices.size !== conflicts.length;
  }
  if (conflicts.length > 1) {
    dialog.append(h('div', { class: 'row' }, ['mine', 'theirs'].map(side =>
      h('button', { class: 'btn ed-pick-all', onclick: () => {
        for (const pair of options) pick(side, pair[side]);
      } }, side === 'mine' ? 'Keep all mine' : 'Take all saved'))));
  }
  for (const conflict of conflicts) {
    const pair = {};
    options.push(pair);
    dialog.append(h('fieldset', null, h('legend', null, conflict.mine?.doc ? 'Entire pipeline' : labels.get(conflict.id)),
      ['mine', 'theirs'].map(side => {
        const input = pair[side] = h('input', { type: 'radio', name: conflict.id, value: side,
          onchange: () => pick(side, input) });
        return h('label', null, input, h('span', null,
          h('strong', null, side === 'mine' ? 'Keep mine' : 'Take saved'),
          h('pre', null, describe(conflict[side], labels, side === 'mine' ? mine : theirs))));
      })));
  }
  if (changes.length) dialog.append(h('details', { open: !conflicts.length },
    h('summary', null, plural(changes.length, 'independent edit')),
    changes.map(({ id, entry, source }) => h('div', null,
      h('strong', null, source + ' · ' + labels.get(id)),
      h('pre', null, describe(entry, labels, source === 'Mine' ? mine : theirs))))));
  dialog.append(h('p', null, 'Applying resets undo history. Review the draft before saving or deploying.'),
    warning, h('div', { class: 'row' }, cancel, submit));
  dialog.addEventListener('close', () => dialog.remove(), { once: true });
  host.append(dialog);
  dialog.showModal();
}
