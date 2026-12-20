// Edit one field against a private document. Validation and the inspector
// never see a half-applied canvas change, even on a slow connection.
import { h } from '../util.js';
import * as api from '../api.js';
import { exprInput, icon, segmented, typeTag } from '../components.js';
import { kindOf, nodeById } from './model.js';
import { attachCompletion, columnName, functionsFor } from './completion.js';
import { createPreview } from './preview.js';

export function inputColumns(node, result, feeders) {
  if (node.kind !== 'join') return result?.nodes[node.id]?.input_columns || [];
  return kindOf(node.kind).inputs.flatMap(port =>
    (result?.nodes[feeders[port.name]?.id]?.columns || []).map(column =>
      ({ ...column, side: port.name, alias: sideName(node, port, feeders) })));
}

// sideName is the name a join's condition uses for one input: the name the
// join gives it, or else the name of the table it reads. A step that is not
// a table has no name of its own, so its columns are not qualified. A join
// saved before a side could be left without a name has no such field, and
// named its inputs left_rows and right_rows.
export function sideName(node, port, feeders) {
  const field = port.name + '_alias';
  if (!(field in node.fields)) return port.name + '_rows';
  return node.fields[field].trim() || feeders[port.name]?.table || '';
}

export function expandField({ host, doc, node, spec, feeders, columns, input, guide, onClose }) {
  const draft = structuredClone(doc);
  const step = nodeById(draft, node.id);
  const kind = kindOf(step.kind);
  const preview = createPreview({ document: () => draft, label: () => kind.label + ' preview' });
  const { el: row, input: editor } = exprInput({
    value: input.value, placeholder: spec.placeholder, multiline: true, sigil: 'SQL',
  });
  editor.id = 'ed-expanded-field';
  editor.rows = 7;
  editor.setAttribute('aria-labelledby', 'ed-expanded-title');
  editor.setAttribute('aria-describedby', 'ed-expanded-guide ed-expanded-check ed-expanded-field-hint');
  const completion = attachCompletion(row, editor, spec, columns, { expanded: true });
  const note = row.querySelector('.expr-note');
  note.id = 'ed-expanded-check';
  note.setAttribute('role', 'status');
  const tools = row.querySelector('.ed-insert');
  tools.prepend(...fieldHistory(editor, changed, completion));
  const library = references(step, kind, spec, feeders, columns, completion);
  const title = h('h3', { id: 'ed-expanded-title' }, spec.label);
  const context = step.kind === 'join' ? (step.fields.kind || 'inner') + ' join' : kind.label;
  const dialog = h('dialog', { class: 'modal ed-expanded', 'aria-labelledby': title.id },
    h('header', null, h('div', null, h('span', { class: 'ed-columns-label' }, context), title),
      h('button', { type: 'button', class: 'btn sm', onclick: () => {
        preview.el.scrollIntoView({ block: 'start' });
        preview.el.querySelector('select')?.focus({ preventScroll: true });
      } }, 'Preview ↓')),
    h('div', { class: 'ed-expanded-scroll' },
      h('div', { class: 'ed-workbench' },
        h('div', { class: 'ed-form' },
          h('div', { id: 'ed-expanded-guide' }, guide || spec.help || kind.help,
            step.kind === 'with_column' && step.fields.name ? h('code', null, ' → ' + step.fields.name) : null),
          row),
        library.el),
      preview.el),
    h('footer', null, h('span', null, 'Esc to cancel · Ctrl or ⌘ + Enter to apply'),
      h('button', { class: 'btn', type: 'button', onclick: () => close() }, 'Cancel'),
      h('button', { class: 'btn primary', type: 'button', 'aria-keyshortcuts': 'Control+Enter Meta+Enter',
        onclick: () => close(editor.value) }, 'Apply')));

  let timer, request;
  function close(value) {
    if (!dialog.open) return;
    clearTimeout(timer);
    request?.abort();
    preview.destroy();
    dialog.close();
    dialog.remove();
    onClose(value);
  }

  function changed() {
    step.fields[spec.name] = editor.value;
    preview.edit();
    check(300);
  }

  function check(delay) {
    clearTimeout(timer);
    request?.abort();
    editor.removeAttribute('aria-invalid');
    note.classList.remove('invalid');
    note.textContent = 'Checking…';
    timer = setTimeout(async () => {
      request = new AbortController();
      const { signal } = request;
      try {
        const result = await api.post('/api/editor/validate', { document: draft }, { signal });
        if (signal.aborted) return;
        const incoming = inputColumns(step, result, feeders);
        if (completion.update(incoming)) library.update(incoming);
        const found = result.nodes[step.id];
        const issues = (result.problems || []).filter(issue => issue.node === step.id);
        const issue = issues.find(issue => issue.field === spec.name) || issues[0];
        const type = found?.field_types?.[spec.name];
        if (issue) {
          note.textContent = issue.message;
          note.classList.toggle('invalid', issue.severity === 'error');
          if (issue.field !== spec.name) return;
          editor.setAttribute('aria-invalid', String(issue.severity === 'error'));
          const [start, end] = issue.span || [];
          if (start >= 0 && start < end && end <= editor.value.length) {
            note.append(' ', h('button', { class: 'ed-fix', type: 'button', onclick: () => {
              editor.focus();
              editor.setSelectionRange(start, end);
            } }, 'Select problem'));
          }
          if (issue.suggestion) note.append(' · ' + issue.suggestion);
        } else if (found?.state === 'ok') {
          note.textContent = type ? 'Result · ' + type : 'Checked · ' + (found.columns || []).length + ' columns out';
        } else {
          note.textContent = found?.state === 'blocked' ? 'Check the previous step first.' : 'Waiting for input or required fields.';
        }
      } catch (error) {
        if (!signal.aborted) note.textContent = 'Check failed · ' + error.message;
      }
    }, delay);
  }

  dialog.addEventListener('cancel', event => { event.preventDefault(); close(); });
  dialog.addEventListener('keydown', event => {
    // Completion gets the first Escape. A second Escape discards the draft.
    event.stopPropagation();
    if (event.isComposing) return;
    if (event.key === 'Escape') {
      event.preventDefault();
      close();
    } else if ((event.ctrlKey || event.metaKey) && event.key === 'Enter') {
      event.preventDefault();
      if (!event.repeat) close(editor.value);
    }
  });
  host.append(dialog);
  dialog.showModal();
  editor.focus();
  editor.setSelectionRange(input.selectionStart, input.selectionEnd);
  preview.select(step);
  check(0);
  return { close };
}

// setRangeText (completion, column and function picks) does not enter the
// browser's undo stack. Keep those edits and typing in one local history.
function fieldHistory(editor, changed, completion) {
  const past = [], future = [];
  const undo = h('button', { type: 'button', class: 'btn sm', disabled: true,
    onclick: () => move(past, future) }, icon('undo'), 'Undo');
  const redo = h('button', { type: 'button', class: 'btn sm', disabled: true,
    onclick: () => move(future, past) }, icon('redo'), 'Redo');
  function snapshot() { return { text: editor.value, start: editor.selectionStart, end: editor.selectionEnd }; }
  let current = snapshot();
  function update() {
    current = snapshot();
    undo.disabled = !past.length;
    redo.disabled = !future.length;
    changed();
  }
  function move(from, to) {
    if (!from.length) return;
    completion.close();
    to.push(snapshot());
    const previous = from.pop();
    editor.value = previous.text;
    editor.focus();
    editor.setSelectionRange(previous.start, previous.end);
    update();
  }
  editor.addEventListener('keydown', event => {
    if (event.isComposing || !(event.ctrlKey || event.metaKey)) return;
    const key = event.key.toLowerCase();
    if (key !== 'z' && key !== 'y') return;
    event.preventDefault();
    if (key === 'y' || event.shiftKey) move(future, past); else move(past, future);
  });
  editor.addEventListener('beforeinput', event => {
    if (event.inputType === 'historyUndo' || event.inputType === 'historyRedo') {
      event.preventDefault();
      if (event.inputType === 'historyUndo') move(past, future); else move(future, past);
    } else if (!event.isComposing) current = snapshot();
  });
  function record(event) {
    if (event.isComposing || current.text === editor.value) return;
    past.push(current);
    if (past.length > 100) past.shift();
    future.length = 0;
    update();
  }
  editor.addEventListener('input', record);
  editor.addEventListener('compositionend', record);
  return [undo, redo];
}

// Keep the input names visible even when the expression contains an error.
function references(step, kind, spec, feeders, columns, completion) {
  const functions = functionsFor(spec);
  let group = spec.type === 'aggregates' && functions.length ? 'functions' : 'columns';
  const toggle = functions.length ? segmented([
    { id: 'columns', label: 'Columns' }, { id: 'functions', label: 'Functions' },
  ], group, switchGroup) : null;
  const search = h('input', { type: 'search', class: 'input', autocomplete: 'off', oninput: draw });
  const list = h('div', { class: 'ed-reference-list' });
  const hint = h('div', { role: 'status' });
  const el = h('aside', { class: 'ed-reference', 'aria-label': 'Insert into ' + spec.label }, toggle, search, hint, list);
  function switchGroup(next) {
    group = next;
    for (const button of toggle?.children || []) {
      const selected = button.dataset.option === group;
      button.classList.toggle('on', selected);
      button.setAttribute('aria-pressed', String(selected));
    }
    search.placeholder = 'Find ' + group;
    search.setAttribute('aria-label', search.placeholder);
    search.value = '';
    draw();
  }
  function insert(ok) {
    hint.textContent = ok ? '' : 'Move the caret outside quotes, comments or a different input alias.';
    if (ok && group === 'functions') switchGroup('columns');
  }
  function draw() {
    const query = search.value.trim().toLowerCase();
    const matches = text => text.toLowerCase().includes(query);
    hint.textContent = '';
    list.replaceChildren();
    for (const port of group === 'columns' ? kind.inputs : []) {
      const joined = kind.name === 'join';
      const alias = joined ? sideName(step, port, feeders) : '';
      const feeder = feeders[port.name];
      const entries = columns.filter(column => (!joined || column.side === port.name) && matches(columnName(column)));
      if (!entries.length && query) continue;
      list.append(h('b', null, [alias || (joined ? port.label : 'Columns'), feeder?.label].filter(Boolean).join(' · ')));
      if (!entries.length) list.append(h('span', null, feeder ? 'Waiting for columns…' : 'Connect this input in Step settings.'));
      for (const column of entries) {
        list.append(h('button', { type: 'button', title: columnName(column),
          'aria-label': 'Insert ' + columnName(column) + ', ' + column.type,
          onclick: () => insert(completion.insert(column)) }, h('code', null, column.name), typeTag(column.type)));
      }
    }
    const calls = group === 'functions' ? functions.filter(entry => matches(entry.signature || entry.name)) : [];
    for (const entry of calls) {
      list.append(h('button', { type: 'button', onclick: () => insert(completion.insertFunction(entry)) },
        h('code', null, entry.signature || entry.name), h('span', null, entry.returns),
        entry.doc && h('small', null, entry.doc)));
    }
    if (!list.childElementCount) list.append(h('span', null, 'No matches. Try a shorter name.'));
    list.scrollTop = 0;
  }
  switchGroup(group);
  return { el, update(next) { columns = next; draw(); } };
}
