// The configuration panel. Every control is built from the Go registry,
// so there is no per-kind JavaScript here: a new node kind is a Go change
// and a reload.
//
// An expression field is the one control that is more than a text box. It
// offers the columns that actually reach the step, with their types, and
// the planner's own function list; it says what the expression works out
// to; and it underlines the exact characters an error is about.

import { h, clear } from '../util.js';
import { kindOf, functions } from './model.js';

// typeClass maps a column type to the design system's data-type colour.
function typeClass(type) {
  switch (type) {
    case 'int': case 'float': return 't-number';
    case 'string': return 't-string';
    case 'bool': return 't-bool';
    case 'timestamp': case 'date': return 't-time';
    case 'bytes': return 't-binary';
    default: return 't-null';
  }
}

export function createPanel(host, handlers) {
  let node = null;
  let result = null;
  let problems = [];

  function draw() {
    const typing = whereTheCaretIs();
    clear(host);
    if (!node) {
      host.append(h('div', { class: 'empty-state small' },
        h('h3', null, 'No step picked'),
        h('p', null, 'Drag a step in from the palette on the left, or click one on the canvas.')));
      return;
    }
    const kind = kindOf(node.kind);
    const found = result && result.nodes[node.id];
    host.append(h('div', { class: 'ed-panel-head' },
      h('h2', null, kind.label),
      h('p', null, kind.help)));

    host.append(columnsIn(found));

    const form = h('div', { class: 'ed-form' });
    for (const field of kind.fields) form.append(fieldRow(kind, field, found));
    host.append(form);

    const general = problems.filter((problem) => problem.node === node.id && !problem.field);
    for (const problem of general) {
      host.append(h('p', { class: 'ed-problem ed-' + problem.severity }, problem.message));
    }
    if (found && found.state === 'blocked') {
      host.append(h('p', { class: 'ed-problem ed-info' },
        'Not checked yet: an earlier step has a problem. Fix that one and this one is checked again.'));
    }

    host.append(h('div', { class: 'ed-panel-actions' },
      h('button', { class: 'btn', id: 'ed-preview-btn', onclick: () => handlers.onPreview(node.id) }, 'Show rows'),
      h('button', { class: 'btn danger', id: 'ed-delete-btn', onclick: () => handlers.onDelete(node.id) }, 'Delete step')));

    if (found && found.columns && found.columns.length) {
      host.append(h('details', { class: 'ed-columns-out' },
        h('summary', null, `Columns out (${found.columns.length})`),
        columnList(found.columns)));
    }
    putTheCaretBack(typing);
  }

  // The panel is rebuilt every time the planner answers, which is while
  // the person is still typing. Without these two, each answer would
  // take the caret out of the field and shut the completion list, so the
  // field would fight the person who is using it.
  function whereTheCaretIs() {
    const active = host.ownerDocument.activeElement;
    if (!active || !host.contains(active)) return null;
    const owner = active.closest('[data-field]');
    if (!owner) return null;
    return {
      field: owner.getAttribute('data-field'),
      start: active.selectionStart,
      end: active.selectionEnd,
      text: active.value,
    };
  }

  function putTheCaretBack(typing) {
    if (!typing) return;
    const input = host.querySelector(
      'input[data-field="' + typing.field + '"], select[data-field="' + typing.field + '"]');
    if (!input) return;
    if (typing.text !== undefined && input.value !== typing.text) input.value = typing.text;
    input.focus(); // which reopens the completion list, where it was
    if (input.setSelectionRange && typing.start !== null && typing.start !== undefined) {
      input.setSelectionRange(typing.start, typing.end);
    }
  }

  function columnsIn(found) {
    const columns = (found && found.input_columns) || [];
    const kind = kindOf(node.kind);
    if (!kind.inputs.length) {
      return h('div', { class: 'ed-columns-in' },
        h('p', { class: 'ed-over' }, 'This step reads files, so it has no columns coming in.'));
    }
    if (!columns.length) {
      return h('div', { class: 'ed-columns-in' },
        h('p', { class: 'ed-over' }, 'No columns reach this step yet. Connect it to a step that produces rows.'));
    }
    return h('div', { class: 'ed-columns-in' },
      h('div', { class: 'ed-columns-label' }, `Columns in (${columns.length})`),
      columnList(columns));
  }

  function columnList(columns) {
    return h('div', { class: 'ed-chips' },
      columns.map((column) => h('span', { class: 'chip', title: column.name + ' is ' + column.type },
        h('b', null, column.name), h('span', { class: 'type-tag ' + typeClass(column.type) }, column.type))));
  }

  function fieldRow(kind, field, found) {
    const problem = problems.find((entry) => entry.node === node.id && entry.field === field.name);
    const row = h('div', { class: 'field' + (problem ? ' ed-field-bad' : ''), 'data-field': field.name });
    const inputId = 'ed-f-' + field.name;
    row.append(h('label', { for: inputId }, field.label, field.required ? h('i', { class: 'ed-req' }, '*') : null));

    let input;
    let control;
    if (field.type === 'choice') {
      input = h('select', { class: 'select', id: inputId },
        field.choices.map((choice) => h('option', { value: choice }, choice)));
      input.value = node.fields[field.name] || field.default || field.choices[0];
      control = input;
    } else if (isCode(field)) {
      input = h('input', { type: 'text', id: inputId, placeholder: field.placeholder || '',
        autocomplete: 'off', spellcheck: 'false', 'data-field': field.name });
      input.value = node.fields[field.name] || '';
      control = h('div', { class: 'expr' + (problem ? ' invalid' : ''), 'data-field': field.name },
        h('span', { class: 'expr-sigil' }, sigil(field)), input);
    } else {
      input = h('input', { class: 'input', id: inputId,
        type: field.type === 'number' ? 'number' : 'text',
        placeholder: field.placeholder || '', autocomplete: 'off', spellcheck: 'false',
        'aria-invalid': problem ? 'true' : null, 'data-field': field.name });
      input.value = node.fields[field.name] || '';
      control = input;
    }
    input.addEventListener('input', () => handlers.onField(node.id, field.name, input.value));
    input.addEventListener('change', () => handlers.onField(node.id, field.name, input.value));
    input.addEventListener('keydown', (event) => {
      if (event.key === 'Escape' && row.querySelector('.ed-complete[hidden]') !== null) handlers.onEscape();
    });
    row.append(control);

    if (isCode(field)) attachCompletion(row, input, field, found);

    if (field.help) row.append(h('p', { class: 'help' }, field.help));

    const resultType = found && found.field_types && found.field_types[field.name];
    if (resultType && !problem) row.append(h('p', { class: 'ed-type' }, '\u2192 ' + resultType));

    if (problem) row.append(problemBox(problem, input, field));
    return row;
  }

  // sigil marks what kind of text a field holds, so an expression box
  // never looks like a plain name box.
  function sigil(field) {
    if (field.type === 'expression') return 'fx';
    if (field.type === 'aggregates') return '\u03a3';
    return 'col';
  }

  // problemBox shows the message under the field, with the exact
  // characters it is about underlined beneath the text the user typed.
  // An input cannot underline part of itself, so the panel echoes the
  // text in a monospace line and marks the span there.
  function problemBox(problem, input, field) {
    const text = node.fields[field.name] || '';
    const box = h('div', { class: 'ed-problem ed-' + problem.severity, 'data-field': field.name });
    if (problem.span && problem.span.length === 2 && problem.span[1] > problem.span[0] && problem.span[1] <= text.length) {
      box.append(h('div', { class: 'ed-span' },
        h('span', null, text.slice(0, problem.span[0])),
        h('u', null, text.slice(problem.span[0], problem.span[1])),
        h('span', null, text.slice(problem.span[1]))));
    }
    box.append(h('div', { class: 'ed-problem-text' }, problem.message));
    if (problem.suggestion) {
      box.append(h('button', { class: 'ed-fix', type: 'button', onclick: () => {
        const span = problem.span && problem.span.length === 2 ? problem.span : [0, text.length];
        const fixed = text.slice(0, span[0]) + problem.suggestion + text.slice(span[1]);
        input.value = fixed;
        handlers.onField(node.id, field.name, fixed);
      } }, 'Use ' + problem.suggestion));
    }
    return box;
  }

  // ---- completion ----------------------------------------------------

  function attachCompletion(row, input, field, found) {
    const list = h('div', { class: 'ed-complete', hidden: true });
    row.append(list);
    let items = [];
    let active = 0;

    const columns = () => ((found && found.input_columns) || []);
    const wantAggregates = field.type === 'aggregates';

    function candidates(prefix) {
      const lowered = prefix.toLowerCase();
      const out = [];
      for (const column of columns()) {
        if (column.name.toLowerCase().startsWith(lowered)) {
          out.push({ insert: column.name, label: column.name, detail: column.type, kindLabel: 'column' });
        }
      }
      for (const fn of functions()) {
        if (!wantAggregates && fn.class === 'aggregate') continue;
        if (fn.name.startsWith(lowered)) {
          out.push({ insert: fn.name + '(', label: fn.signature, detail: fn.returns, kindLabel: fn.class, doc: fn.doc });
        }
      }
      return out.slice(0, 12);
    }

    function wordBefore() {
      const upto = input.value.slice(0, input.selectionStart ?? input.value.length);
      const match = upto.match(/[A-Za-z_][A-Za-z0-9_]*$/);
      return match ? match[0] : '';
    }

    function render() {
      clear(list);
      if (!items.length) { list.hidden = true; return; }
      items.forEach((item, index) => {
        list.append(h('div', {
          class: 'ed-complete-item' + (index === active ? ' ed-active' : ''),
          'data-insert': item.insert,
          onpointerdown: (event) => { event.preventDefault(); accept(index); },
        },
          h('b', null, item.label),
          h('i', null, item.detail || ''),
          h('em', null, item.kindLabel)));
      });
      list.hidden = false;
    }

    function accept(index) {
      const item = items[index];
      if (!item) return;
      const caret = input.selectionStart ?? input.value.length;
      const word = wordBefore();
      const next = input.value.slice(0, caret - word.length) + item.insert + input.value.slice(caret);
      input.value = next;
      const at = caret - word.length + item.insert.length;
      input.setSelectionRange(at, at);
      items = [];
      list.hidden = true;
      handlers.onField(node.id, field.name, next);
      input.focus();
    }

    function refresh() {
      const word = wordBefore();
      items = word ? candidates(word) : [];
      active = 0;
      render();
    }

    input.addEventListener('input', refresh);
    input.addEventListener('focus', refresh);
    input.addEventListener('blur', () => { setTimeout(() => { list.hidden = true; }, 120); });
    input.addEventListener('keydown', (event) => {
      if (list.hidden) {
        if (event.key === ' ' && event.ctrlKey) { event.preventDefault(); refresh(); }
        return;
      }
      if (event.key === 'ArrowDown') { event.preventDefault(); active = (active + 1) % items.length; render(); }
      else if (event.key === 'ArrowUp') { event.preventDefault(); active = (active - 1 + items.length) % items.length; render(); }
      else if (event.key === 'Enter' || event.key === 'Tab') { event.preventDefault(); accept(active); }
      else if (event.key === 'Escape') { event.preventDefault(); items = []; list.hidden = true; }
    });
  }

  return {
    show(nextNode, nextResult) {
      node = nextNode;
      result = nextResult;
      problems = (nextResult && nextResult.problems) || [];
      draw();
    },
    focusFirstField() {
      const first = host.querySelector('.field input, .field select');
      if (first) { first.focus(); if (first.select) first.select(); }
    },
    node: () => node,
  };
}

function isCode(field) {
  return field.type === 'expression' || field.type === 'columns' || field.type === 'aggregates';
}
