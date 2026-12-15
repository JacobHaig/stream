// The configuration panel. Every control is built from the Go registry,
// so there is no per-kind JavaScript here: a new node kind is a Go change
// and a reload.
//
// An expression field is the one control that is more than a text box. It
// offers the columns that actually reach the step, with their types, and
// the planner's own function list; it says what the expression works out
// to; and it underlines the exact characters an error is about.

import { h, clear } from '../util.js';
import { field as fieldRowOf, exprInput, emptyState, typeTag } from '../components.js';
import { kindOf, functions } from './model.js';

export function createPanel(host, handlers) {
  let node = null;
  let result = null;
  let problems = [];

  function draw() {
    const typing = whereTheCaretIs();
    clear(host);
    if (!node) {
      host.append(emptyState('No step picked',
        'Drag a step in from the palette on the left, or click one on the canvas.'));
      return;
    }
    const kind = kindOf(node.kind);
    const found = result && result.nodes[node.id];
    host.append(h('div', { class: 'ed-panel-head' },
      h('h2', null, kind.label),
      h('p', null, kind.help)));

    host.append(columnsIn(found));

    const form = h('div', { class: 'ed-form' });
    for (const spec of kind.fields) form.append(fieldRow(spec, found));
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
    // The caret goes back before the focus, not after: focusing reopens
    // the completion list, and the list offers what is in front of the
    // caret. Focus first and it would read a caret at position zero and
    // offer nothing.
    if (input.setSelectionRange && typing.start !== null && typing.start !== undefined) {
      input.setSelectionRange(typing.start, typing.end);
    }
    input.focus();
  }

  function columnsIn(found) {
    const columns = (found && found.input_columns) || [];
    const kind = kindOf(node.kind);
    if (!kind.inputs.length) {
      return h('div', { class: 'ed-columns-in' },
        h('p', { class: 'ed-over' }, 'This step reads files, so it has no columns coming in.'));
    }
    if (kind.inputs.length > 1) return inputsOf(kind, columns);
    if (!columns.length) {
      return h('div', { class: 'ed-columns-in' },
        h('p', { class: 'ed-over' }, 'No columns reach this step yet. Connect it to a step that produces rows.'));
    }
    return h('div', { class: 'ed-columns-in' },
      h('div', { class: 'ed-columns-label' }, `Columns in (${columns.length})`),
      columnList(columns));
  }

  // inputsOf lists each input of a step that takes several, with the step
  // wired to it, or with the port's own hint while nothing is.
  function inputsOf(kind, columns) {
    const wiredTo = handlers.wiredTo(node.id);
    return h('div', { class: 'ed-columns-in ed-inputs' },
      h('div', { class: 'ed-columns-label' }, 'Inputs'),
      kind.inputs.map((port) => {
        const feeder = wiredTo[port.name];
        return h('div', { class: 'ed-input' + (feeder ? '' : ' ed-input-open'), 'data-port': port.name },
          h('b', null, port.label),
          feeder
            ? h('span', null, feeder)
            : h('span', { class: 'ed-input-hint' }, port.hint || 'Nothing is connected here yet.'));
      }),
      columns.length ? h('div', { class: 'ed-columns-label' }, `Columns in (${columns.length})`) : null,
      columns.length ? columnList(columns) : null);
  }

  function columnList(columns) {
    return h('div', { class: 'ed-chips' },
      columns.map((column) => h('span', { class: 'chip', title: column.name + ' is ' + column.type },
        h('b', null, column.name), typeTag(column.type))));
  }

  // fieldRow builds one control from the registry's description of it.
  // Everything visual comes from the design system: field() for a plain
  // control, exprInput() for a monospace expression with a sigil and a
  // note that says what it works out to, or what is wrong with it.
  function fieldRow(spec, found) {
    const problem = problems.find((entry) => entry.node === node.id && entry.field === spec.name);
    const resultType = found && found.field_types && found.field_types[spec.name];
    const note = resultType ? '\u2192 ' + resultType : (spec.help || '');
    const label = spec.label + (spec.required ? ' *' : '');

    let row;
    let input;
    if (isCode(spec)) {
      const built = exprInput({
        label, sigil: sigil(spec), value: node.fields[spec.name] || '',
        placeholder: spec.placeholder || '', help: note,
        error: problem ? problem.message : null,
      });
      row = built.el;
      input = built.input;
    } else if (spec.type === 'choice') {
      input = h('select', { class: 'select' },
        spec.choices.map((choice) => h('option', { value: choice }, choice)));
      input.value = node.fields[spec.name] || spec.default || spec.choices[0];
      row = fieldRowOf(label, input, { help: spec.help, error: problem && problem.message });
    } else {
      input = h('input', {
        class: 'input', type: spec.type === 'number' ? 'number' : 'text',
        placeholder: spec.placeholder || '', autocomplete: 'off', spellcheck: 'false',
        'aria-invalid': problem ? 'true' : null,
      });
      input.value = node.fields[spec.name] || '';
      row = fieldRowOf(label, input, { help: spec.help, error: problem && problem.message });
    }
    // The caret is put back after a redraw by looking the field up by
    // name, and the walkthrough drives the panel the same way.
    row.setAttribute('data-field', spec.name);
    input.setAttribute('data-field', spec.name);

    input.addEventListener('input', () => handlers.onField(node.id, spec.name, input.value));
    input.addEventListener('change', () => handlers.onField(node.id, spec.name, input.value));
    input.addEventListener('keydown', (event) => {
      if (event.key === 'Escape' && row.querySelector('.ed-complete[hidden]') !== null) handlers.onEscape();
    });

    if (isCode(spec)) attachCompletion(row, input, spec, found);
    if (problem) row.append(problemBox(problem, input, spec));
    return row;
  }

  // sigil marks what kind of text a field holds, so an expression box
  // never looks like a plain name box.
  function sigil(spec) {
    if (spec.type === 'expression') return 'fx';
    if (spec.type === 'aggregates') return '\u03a3';
    return 'col';
  }

  // problemBox points at the exact characters the complaint is about.
  // The complaint itself is already under the field, written there by
  // the design system's field and exprInput; an input cannot underline
  // part of itself, so the panel echoes the text in a monospace line and
  // marks the span there, with the planner's own fix beside it.
  function problemBox(problem, input, spec) {
    const text = node.fields[spec.name] || '';
    const marked = problem.span && problem.span.length === 2 &&
      problem.span[1] > problem.span[0] && problem.span[1] <= text.length;
    if (!marked && !problem.suggestion) return h('span', { hidden: true });
    const box = h('div', { class: 'ed-problem ed-' + problem.severity, 'data-field': spec.name });
    if (marked) {
      box.append(h('div', { class: 'ed-span' },
        h('span', null, text.slice(0, problem.span[0])),
        h('u', null, text.slice(problem.span[0], problem.span[1])),
        h('span', null, text.slice(problem.span[1]))));
    }
    if (problem.suggestion) {
      box.append(h('button', { class: 'ed-fix', type: 'button', onclick: () => {
        const span = marked ? problem.span : [0, text.length];
        const fixed = text.slice(0, span[0]) + problem.suggestion + text.slice(span[1]);
        input.value = fixed;
        handlers.onField(node.id, spec.name, fixed);
      } }, 'Use ' + problem.suggestion));
    }
    return box;
  }

  // ---- completion ----------------------------------------------------

  function attachCompletion(row, input, spec, found) {
    const list = h('div', { class: 'ed-complete', hidden: true });
    row.append(list);
    let items = [];
    let active = 0;

    const columns = () => ((found && found.input_columns) || []);
    const wantAggregates = spec.type === 'aggregates';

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
      // Under the box being typed in, not under everything below it: a
      // field can carry a note and a complaint, and a list that hangs
      // beneath those is nowhere near the caret it belongs to.
      const box = input.closest('.expr') || input;
      list.style.top = (box.offsetTop + box.offsetHeight + 2) + 'px';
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
      handlers.onField(node.id, spec.name, next);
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

function isCode(spec) {
  return spec.type === 'expression' || spec.type === 'columns' || spec.type === 'aggregates';
}
